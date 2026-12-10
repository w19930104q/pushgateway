// Copyright 2026 The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package v1

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/common/route"

	"github.com/prometheus/pushgateway/storage"
)

const maxCleanupRetentionDays = 36500 // About 100 years; keeps the duration within int64 nanoseconds.

type groupResponse struct {
	Key                string            `json:"key"`
	KeyBase64          string            `json:"key_base64"`
	Labels             map[string]string `json:"labels"`
	MetricCount        int               `json:"metric_count"`
	LastPushTime       time.Time         `json:"last_push_time"`
	AgeSeconds         float64           `json:"age_seconds"`
	LastPushSuccessful bool              `json:"last_push_successful"`
}

type deleteGroupRequest struct {
	Labels map[string]string `json:"labels"`
}

type cleanupGroupsRequest struct {
	OlderThanDays *float64 `json:"older_than_days"`
	Days          *float64 `json:"days"`
}

type cleanupGroupsResponse struct {
	OlderThanDays    float64         `json:"older_than_days"`
	RetentionSeconds float64         `json:"retention_seconds"`
	Cutoff           time.Time       `json:"cutoff"`
	ScannedGroups    int             `json:"scanned_groups"`
	DeletedGroups    int             `json:"deleted_groups"`
	Groups           []groupResponse `json:"groups"`
}

func (api *API) groups(w http.ResponseWriter, _ *http.Request) {
	now := time.Now()
	summaries := api.MetricStore.ListGroups()
	groups := make([]groupResponse, 0, len(summaries))
	for _, summary := range summaries {
		groups = append(groups, newGroupResponse(summary, now))
	}
	api.respond(w, groups)
}

func (api *API) deleteGroup(w http.ResponseWriter, r *http.Request) {
	request := deleteGroupRequest{}
	if err := decodeJSONBody(r, &request); err != nil {
		api.respondError(w, apiError{typ: errorBadData, err: err}, nil)
		return
	}
	if len(request.Labels) == 0 {
		// Also support simple query-string calls such as
		// DELETE /api/v1/groups?job=batch&instance=worker-1.
		request.Labels = map[string]string{}
		for name, values := range r.URL.Query() {
			if len(values) > 0 {
				request.Labels[name] = values[len(values)-1]
			}
		}
	}
	if request.Labels["job"] == "" {
		api.respondError(w, apiError{
			typ: errorBadData,
			err: errors.New("job label is required"),
		}, nil)
		return
	}

	deleted, err := api.MetricStore.DeleteGroup(request.Labels)
	if err != nil {
		api.respondError(w, apiError{typ: errorInternal, err: err}, nil)
		return
	}
	if !deleted {
		api.respondError(w, apiError{
			typ: errorNotFound,
			err: errors.New("group not found"),
		}, nil)
		return
	}

	api.respond(w, map[string]any{
		"deleted": true,
		"labels":  request.Labels,
	})
}

func (api *API) deleteGroupByKey(w http.ResponseWriter, r *http.Request) {
	encodedKey := route.Param(r.Context(), "key")
	key, err := decodeGroupKey(encodedKey)
	if err != nil {
		api.respondError(w, apiError{typ: errorBadData, err: err}, nil)
		return
	}

	deleted, err := api.MetricStore.DeleteGroupByKey(key)
	if err != nil {
		api.respondError(w, apiError{typ: errorInternal, err: err}, nil)
		return
	}
	if !deleted {
		api.respondError(w, apiError{
			typ: errorNotFound,
			err: errors.New("group not found"),
		}, nil)
		return
	}

	api.respond(w, map[string]any{
		"deleted":    true,
		"key_base64": encodedKey,
	})
}

func (api *API) cleanupGroups(w http.ResponseWriter, r *http.Request) {
	request := cleanupGroupsRequest{}
	if err := decodeJSONBody(r, &request); err != nil {
		api.respondError(w, apiError{typ: errorBadData, err: err}, nil)
		return
	}

	days, err := cleanupDaysFromRequest(r, request.OlderThanDays, request.Days)
	if err != nil {
		api.respondError(w, apiError{typ: errorBadData, err: err}, nil)
		return
	}
	retention := time.Duration(days * float64(24*time.Hour))
	now := time.Now()
	result, err := api.MetricStore.CleanupStaleGroups(retention, now)
	if err != nil {
		api.respondError(w, apiError{typ: errorInternal, err: err}, nil)
		return
	}

	deletedGroups := make([]groupResponse, 0, len(result.DeletedGroups))
	for _, summary := range result.DeletedGroups {
		deletedGroups = append(deletedGroups, newGroupResponse(summary, now))
	}
	api.respond(w, cleanupGroupsResponse{
		OlderThanDays:    days,
		RetentionSeconds: retention.Seconds(),
		Cutoff:           result.Cutoff,
		ScannedGroups:    result.ScannedGroups,
		DeletedGroups:    result.DeletedCount,
		Groups:           deletedGroups,
	})
}

func newGroupResponse(summary storage.GroupSummary, now time.Time) groupResponse {
	return groupResponse{
		Key:                summary.Key,
		KeyBase64:          base64.RawURLEncoding.EncodeToString([]byte(summary.Key)),
		Labels:             summary.Labels,
		MetricCount:        summary.MetricCount,
		LastPushTime:       summary.LastPushTime,
		AgeSeconds:         now.Sub(summary.LastPushTime).Seconds(),
		LastPushSuccessful: summary.LastPushSuccessful,
	}
}

func cleanupDaysFromRequest(r *http.Request, bodyOlderThanDays, bodyDays *float64) (float64, error) {
	rawDays := r.URL.Query().Get("older_than_days")
	if rawDays == "" {
		rawDays = r.URL.Query().Get("days")
	}
	if rawDays != "" {
		days, err := strconv.ParseFloat(strings.TrimSpace(rawDays), 64)
		if err != nil {
			return 0, err
		}
		return validateCleanupDays(days)
	}
	if bodyOlderThanDays != nil {
		return validateCleanupDays(*bodyOlderThanDays)
	}
	if bodyDays != nil {
		return validateCleanupDays(*bodyDays)
	}
	return 0, errors.New("older_than_days is required")
}

func validateCleanupDays(days float64) (float64, error) {
	if math.IsNaN(days) || math.IsInf(days, 0) || days <= 0 {
		return 0, errors.New("older_than_days must be a positive number")
	}
	if days > maxCleanupRetentionDays {
		return 0, errors.New("older_than_days is too large")
	}
	return days, nil
}

func decodeJSONBody(r *http.Request, destination any) error {
	if r.Body == nil {
		return nil
	}
	decoder := json.NewDecoder(r.Body)
	if err := decoder.Decode(destination); err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
	return nil
}

func decodeGroupKey(encoded string) (string, error) {
	encoded = strings.TrimRight(encoded, "=")
	if decoded, err := base64.RawURLEncoding.DecodeString(encoded); err == nil {
		return string(decoded), nil
	}
	if decoded, err := base64.URLEncoding.DecodeString(encoded + strings.Repeat("=", (4-len(encoded)%4)%4)); err == nil {
		return string(decoded), nil
	}
	return "", errors.New("invalid base64url group key")
}
