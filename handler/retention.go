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

package handler

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/prometheus/pushgateway/storage"
)

type groupRetentionSetter interface {
	SetGroupRetention(labels map[string]string, ttl time.Duration) error
}

// applyPushRetention optionally records a per-group retention policy supplied
// with a push request. The dedicated retention API remains the primary
// configuration path; this query parameter lets a pusher declare the TTL
// together with its first data.
func applyPushRetention(
	w http.ResponseWriter,
	r *http.Request,
	ms storage.MetricStore,
	labels map[string]string,
	logger *slog.Logger,
) bool {
	raw := r.URL.Query().Get("retention")
	if raw == "" {
		raw = r.URL.Query().Get("ttl")
	}
	if raw == "" {
		return true
	}

	ttl, err := storage.ParseRetentionDuration(raw)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return false
	}
	setter, ok := ms.(groupRetentionSetter)
	if !ok {
		http.Error(w, "storage does not support group retention settings", http.StatusNotImplemented)
		return false
	}
	if err := setter.SetGroupRetention(labels, ttl); err != nil {
		logger.Error("failed to set group retention", "err", err, "grouping_labels", labels)
		http.Error(w, "failed to persist group retention", http.StatusInternalServerError)
		return false
	}
	return true
}
