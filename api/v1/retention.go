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
	"fmt"
	"io"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/common/route"

	"github.com/prometheus/pushgateway/handler"
	"github.com/prometheus/pushgateway/storage"
)

// retentionManager is the optional storage capability implemented by
// *storage.DiskMetricStore. Keeping it optional leaves the existing
// MetricStore interface and test doubles unchanged.
type retentionManager interface {
	SetRetentionPolicy(storage.RetentionPolicy) error
	DeleteRetentionPolicy(string) bool
	GetRetentionPolicy(string) (storage.RetentionPolicy, bool)
	ListRetentionPolicies() []storage.RetentionPolicy
	DefaultRetention() time.Duration
	RetentionInfoForGroup(string, storage.MetricGroup) storage.RetentionInfo
}

type retentionRequest struct {
	GroupingKey          string            `json:"grouping_key"`
	GroupingKeyBase64    string            `json:"grouping_key_base64"`
	GroupKey             string            `json:"group_key"`
	Key                  string            `json:"key"`
	Labels               map[string]string `json:"labels"`
	Retention            string            `json:"retention"`
	TTL                  string            `json:"ttl"`
	Expiration           string            `json:"expiration"`
	RetentionSeconds     *float64          `json:"retention_seconds"`
	TTLSeconds           *float64          `json:"ttl_seconds"`
	ExpiresInSeconds     *float64          `json:"expires_in_seconds"`
	RetentionNanoseconds *int64            `json:"retention_nanoseconds"`
	TTLNanoseconds       *int64            `json:"ttl_nanoseconds"`
	Forever              *bool             `json:"forever"`
	Permanent            *bool             `json:"permanent"`
	NeverExpire          *bool             `json:"never_expire"`
}

type retentionPolicyJSON struct {
	GroupingKeyBase64    string            `json:"grouping_key_base64"`
	GroupingKeyEncoding  string            `json:"grouping_key_encoding"`
	Labels               map[string]string `json:"labels,omitempty"`
	Retention            string            `json:"retention"`
	RetentionNanoseconds int64             `json:"retention_nanoseconds"`
	UpdatedAt            time.Time         `json:"updated_at"`
}

type retentionListJSON struct {
	DefaultRetention            string                `json:"default_retention"`
	DefaultRetentionNanoseconds int64                 `json:"default_retention_nanoseconds"`
	Policies                    []retentionPolicyJSON `json:"policies"`
}

type retentionInfoJSON struct {
	Configured           bool       `json:"configured"`
	Retention            string     `json:"retention"`
	RetentionNanoseconds int64      `json:"retention_nanoseconds"`
	LastActivity         time.Time  `json:"last_activity"`
	ExpiresAt            *time.Time `json:"expires_at,omitempty"`
}

func (api *API) registerRetentionRoutes(
	r *route.Router,
	wrap func(string, http.HandlerFunc) http.HandlerFunc,
) {
	r.Get("/retention", wrap("api/v1/retention/list", api.retentionList))
	r.Put("/retention", wrap("api/v1/retention/upsert", api.retentionUpsert))
	r.Post("/retention", wrap("api/v1/retention/upsert", api.retentionUpsert))
	r.Del("/retention", wrap("api/v1/retention/delete", api.retentionDelete))

	for _, base64Encoded := range []bool{false, true} {
		routeSuffix := ""
		handlerName := "api/v1/retention/group"
		if base64Encoded {
			routeSuffix = handler.Base64Suffix
			handlerName += "/base64"
		}

		groupPath := "/retention/job" + routeSuffix + "/:job/*labels"
		r.Get(groupPath, wrap(handlerName, api.retentionGroupHandler(base64Encoded)))
		r.Put(groupPath, wrap(handlerName, api.retentionGroupHandler(base64Encoded)))
		r.Post(groupPath, wrap(handlerName, api.retentionGroupHandler(base64Encoded)))
		r.Del(groupPath, wrap(handlerName, api.retentionGroupHandler(base64Encoded)))

		jobPath := "/retention/job" + routeSuffix + "/:job"
		r.Get(jobPath, wrap(handlerName, api.retentionGroupHandler(base64Encoded)))
		r.Put(jobPath, wrap(handlerName, api.retentionGroupHandler(base64Encoded)))
		r.Post(jobPath, wrap(handlerName, api.retentionGroupHandler(base64Encoded)))
		r.Del(jobPath, wrap(handlerName, api.retentionGroupHandler(base64Encoded)))
	}
}

func (api *API) retentionManager() (retentionManager, bool) {
	manager, ok := api.MetricStore.(retentionManager)
	return manager, ok
}

func (api *API) retentionList(w http.ResponseWriter, _ *http.Request) {
	manager, ok := api.retentionManager()
	if !ok {
		api.respondError(w, apiError{typ: errorInternal, err: fmt.Errorf("storage does not support retention policies")}, nil)
		return
	}

	policies := manager.ListRetentionPolicies()
	result := retentionListJSON{
		DefaultRetention:            manager.DefaultRetention().String(),
		DefaultRetentionNanoseconds: int64(manager.DefaultRetention()),
		Policies:                    make([]retentionPolicyJSON, 0, len(policies)),
	}
	for _, policy := range policies {
		result.Policies = append(result.Policies, newRetentionPolicyJSON(policy))
	}
	api.respond(w, result)
}

func (api *API) retentionUpsert(w http.ResponseWriter, r *http.Request) {
	manager, ok := api.retentionManager()
	if !ok {
		api.respondError(w, apiError{typ: errorInternal, err: fmt.Errorf("storage does not support retention policies")}, nil)
		return
	}

	request, err := decodeRetentionRequest(r)
	if err != nil {
		api.respondError(w, apiError{typ: errorBadData, err: err}, nil)
		return
	}
	key, labels, err := resolveRetentionTarget(request, nil)
	if err != nil {
		api.respondError(w, apiError{typ: errorBadData, err: err}, nil)
		return
	}
	ttl, err := resolveRetentionTTL(request)
	if err != nil {
		api.respondError(w, apiError{typ: errorBadData, err: err}, nil)
		return
	}

	policy := storage.RetentionPolicy{Key: key, Labels: labels, TTL: ttl}
	if err := manager.SetRetentionPolicy(policy); err != nil {
		api.respondError(w, apiError{typ: errorInternal, err: err}, nil)
		return
	}
	saved, _ := manager.GetRetentionPolicy(key)
	api.respond(w, newRetentionPolicyJSON(saved))
}

func (api *API) retentionDelete(w http.ResponseWriter, r *http.Request) {
	manager, ok := api.retentionManager()
	if !ok {
		api.respondError(w, apiError{typ: errorInternal, err: fmt.Errorf("storage does not support retention policies")}, nil)
		return
	}

	request, err := decodeRetentionRequest(r)
	if err != nil {
		api.respondError(w, apiError{typ: errorBadData, err: err}, nil)
		return
	}
	key, _, err := resolveRetentionTarget(request, nil)
	if err != nil {
		api.respondError(w, apiError{typ: errorBadData, err: err}, nil)
		return
	}
	deleted := manager.DeleteRetentionPolicy(key)
	api.respond(w, map[string]any{
		"grouping_key_base64":   encodeGroupingKey(key),
		"grouping_key_encoding": groupingKeyEncodingBase64URL,
		"deleted":               deleted,
	})
}

func (api *API) retentionGroupHandler(base64Encoded bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		manager, ok := api.retentionManager()
		if !ok {
			api.respondError(w, apiError{typ: errorInternal, err: fmt.Errorf("storage does not support retention policies")}, nil)
			return
		}

		job := route.Param(r.Context(), "job")
		if base64Encoded {
			decoded, err := handler.DecodeBase64(job)
			if err != nil {
				api.respondError(w, apiError{
					typ: errorBadData,
					err: fmt.Errorf("invalid base64 encoding in job name %q: %w", job, err),
				}, nil)
				return
			}
			job = decoded
		}

		labels, err := handler.SplitLabels(route.Param(r.Context(), "labels"))
		if err != nil {
			api.respondError(w, apiError{typ: errorBadData, err: err}, nil)
			return
		}
		if job == "" {
			api.respondError(w, apiError{typ: errorBadData, err: fmt.Errorf("job name is required")}, nil)
			return
		}
		labels["job"] = job
		key := storage.GroupingKeyFor(labels)

		switch r.Method {
		case http.MethodPut, http.MethodPost:
			request, err := decodeRetentionRequest(r)
			if err != nil {
				api.respondError(w, apiError{typ: errorBadData, err: err}, nil)
				return
			}
			// Path labels identify the target and take precedence over body labels.
			request.Labels = labels
			request.GroupingKey = key

			ttl, err := resolveRetentionTTL(request)
			if err != nil {
				api.respondError(w, apiError{typ: errorBadData, err: err}, nil)
				return
			}
			if err := manager.SetRetentionPolicy(storage.RetentionPolicy{
				Key:    key,
				Labels: labels,
				TTL:    ttl,
			}); err != nil {
				api.respondError(w, apiError{typ: errorInternal, err: err}, nil)
				return
			}
			saved, _ := manager.GetRetentionPolicy(key)
			api.respond(w, newRetentionPolicyJSON(saved))
		case http.MethodGet:
			policy, found := manager.GetRetentionPolicy(key)
			if !found {
				api.respondError(w, apiError{
					typ: errorNotFound,
					err: fmt.Errorf("no retention policy configured for grouping key %q", key),
				}, nil)
				return
			}
			api.respond(w, newRetentionPolicyJSON(policy))
		case http.MethodDelete:
			deleted := manager.DeleteRetentionPolicy(key)
			api.respond(w, map[string]any{
				"grouping_key_base64":   encodeGroupingKey(key),
				"grouping_key_encoding": groupingKeyEncodingBase64URL,
				"deleted":               deleted,
			})
		default:
			w.Header().Set("Allow", "GET, PUT, POST, DELETE")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}
}

func decodeRetentionRequest(r *http.Request) (retentionRequest, error) {
	request := retentionRequest{}
	if r.Body != nil {
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			return request, err
		}
		if len(strings.TrimSpace(string(body))) > 0 {
			if err := json.Unmarshal(body, &request); err != nil {
				return request, fmt.Errorf("invalid JSON request body: %w", err)
			}
		}
	}

	query := r.URL.Query()
	if value := firstQueryValue(query, "grouping_key", "group_key", "key"); value != "" {
		request.GroupingKey = value
	}
	if value := query.Get("grouping_key_base64"); value != "" {
		request.GroupingKeyBase64 = value
	}
	if value := firstQueryValue(query, "retention", "ttl", "expiration", "retention_duration"); value != "" {
		request.Retention = value
	}
	if value := query.Get("retention_seconds"); value != "" {
		if seconds, err := strconv.ParseFloat(value, 64); err == nil {
			request.RetentionSeconds = &seconds
		}
	}
	if value := query.Get("ttl_seconds"); value != "" {
		if seconds, err := strconv.ParseFloat(value, 64); err == nil {
			request.TTLSeconds = &seconds
		}
	}
	if value := query.Get("retention_nanoseconds"); value != "" {
		if nanos, err := strconv.ParseInt(value, 10, 64); err == nil {
			request.RetentionNanoseconds = &nanos
		}
	}
	if value := query.Get("ttl_nanoseconds"); value != "" {
		if nanos, err := strconv.ParseInt(value, 10, 64); err == nil {
			request.TTLNanoseconds = &nanos
		}
	}
	if value := query.Get("forever"); value != "" {
		if forever, err := strconv.ParseBool(value); err == nil {
			request.Forever = &forever
		}
	}
	return request, nil
}

func firstQueryValue(query map[string][]string, names ...string) string {
	for _, name := range names {
		if values := query[name]; len(values) > 0 && values[0] != "" {
			return values[0]
		}
	}
	return ""
}

func resolveRetentionTarget(request retentionRequest, pathLabels map[string]string) (string, map[string]string, error) {
	var key string
	if strings.TrimSpace(request.GroupingKeyBase64) != "" {
		decoded, err := decodeGroupingKey(request.GroupingKeyBase64)
		if err != nil {
			return "", nil, fmt.Errorf("invalid grouping_key_base64: %w", err)
		}
		key = decoded
	} else {
		key = strings.TrimSpace(firstNonEmpty(
			request.GroupingKey,
			request.GroupKey,
			request.Key,
		))
	}
	labels := request.Labels
	if pathLabels != nil {
		if labels == nil {
			labels = map[string]string{}
		}
		maps.Copy(labels, pathLabels)
	}
	if key == "" && len(labels) > 0 {
		key = storage.GroupingKeyFor(labels)
	}
	if key == "" {
		return "", nil, fmt.Errorf("grouping_key or labels are required")
	}
	return key, labels, nil
}

func resolveRetentionTTL(request retentionRequest) (time.Duration, error) {
	for _, forever := range []*bool{request.Forever, request.Permanent, request.NeverExpire} {
		if forever != nil && *forever {
			return 0, nil
		}
	}

	if request.RetentionNanoseconds != nil {
		if *request.RetentionNanoseconds < 0 {
			return 0, fmt.Errorf("retention must not be negative")
		}
		return time.Duration(*request.RetentionNanoseconds), nil
	}
	if request.TTLNanoseconds != nil {
		if *request.TTLNanoseconds < 0 {
			return 0, fmt.Errorf("retention must not be negative")
		}
		return time.Duration(*request.TTLNanoseconds), nil
	}
	if request.RetentionSeconds != nil {
		if *request.RetentionSeconds < 0 {
			return 0, fmt.Errorf("retention must not be negative")
		}
		return time.Duration(*request.RetentionSeconds * float64(time.Second)), nil
	}
	if request.TTLSeconds != nil {
		if *request.TTLSeconds < 0 {
			return 0, fmt.Errorf("retention must not be negative")
		}
		return time.Duration(*request.TTLSeconds * float64(time.Second)), nil
	}
	if request.ExpiresInSeconds != nil {
		if *request.ExpiresInSeconds < 0 {
			return 0, fmt.Errorf("retention must not be negative")
		}
		return time.Duration(*request.ExpiresInSeconds * float64(time.Second)), nil
	}

	raw := strings.TrimSpace(firstNonEmpty(request.Retention, request.TTL, request.Expiration))
	if raw == "" {
		return 0, fmt.Errorf("retention duration is required (for example \"30s\", \"5m\", or 30 for seconds)")
	}
	ttl, err := parseRetentionDuration(raw)
	if err != nil {
		return 0, err
	}
	if ttl < 0 {
		return 0, fmt.Errorf("retention must not be negative")
	}
	return ttl, nil
}

func parseRetentionDuration(raw string) (time.Duration, error) {
	return storage.ParseRetentionDuration(raw)
}

func newRetentionPolicyJSON(policy storage.RetentionPolicy) retentionPolicyJSON {
	return retentionPolicyJSON{
		GroupingKeyBase64:    encodeGroupingKey(policy.Key),
		GroupingKeyEncoding:  groupingKeyEncodingBase64URL,
		Labels:               policy.Labels,
		Retention:            policy.TTL.String(),
		RetentionNanoseconds: int64(policy.TTL),
		UpdatedAt:            policy.UpdatedAt,
	}
}

const groupingKeyEncodingBase64URL = "base64url"

func encodeGroupingKey(key string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(key))
}

func decodeGroupingKey(encoded string) (string, error) {
	encodings := []*base64.Encoding{
		base64.RawURLEncoding,
		base64.URLEncoding,
		base64.RawStdEncoding,
		base64.StdEncoding,
	}
	var lastErr error
	for _, encoding := range encodings {
		decoded, err := encoding.DecodeString(strings.TrimSpace(encoded))
		if err == nil {
			return string(decoded), nil
		}
		lastErr = err
	}
	return "", lastErr
}

func newRetentionInfoJSON(info storage.RetentionInfo) retentionInfoJSON {
	result := retentionInfoJSON{
		Configured:           info.Configured,
		Retention:            info.TTL.String(),
		RetentionNanoseconds: int64(info.TTL),
		LastActivity:         info.LastActivity,
	}
	if !info.ExpiresAt.IsZero() {
		expiresAt := info.ExpiresAt
		result.ExpiresAt = &expiresAt
	}
	return result
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}
