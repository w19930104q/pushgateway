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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/pushgateway/storage"
)

func TestCodexPushWithRetentionQuerySetsPolicy(t *testing.T) {
	dms := storage.NewDiskMetricStore("", time.Hour, nil, logger,
		storage.WithRetentionSweepInterval(time.Hour),
		storage.WithRetentionSweeperDisabled(),
	)
	t.Cleanup(func() { _ = dms.Shutdown() })

	req := httptest.NewRequest(http.MethodPut,
		"/metrics/job/retention-job?retention=1s",
		strings.NewReader("retention_query_metric 1\n"))
	req = req.WithContext(ctxWithParams(map[string]string{"job": "retention-job"}, req))
	w := httptest.NewRecorder()

	Push(dms, true, true, false, logger)(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("push status = %d, body: %s", w.Code, w.Body.String())
	}
	key := storage.GroupingKeyFor(map[string]string{"job": "retention-job"})
	policy, ok := dms.GetRetentionPolicy(key)
	if !ok {
		t.Fatal("retention policy from push query was not stored")
	}
	if policy.TTL != time.Second {
		t.Fatalf("policy TTL = %s, want 1s", policy.TTL)
	}
}

func TestCodexPushWithInvalidRetentionQuery(t *testing.T) {
	dms := storage.NewDiskMetricStore("", time.Hour, nil, logger,
		storage.WithRetentionSweepInterval(time.Hour),
		storage.WithRetentionSweeperDisabled(),
	)
	t.Cleanup(func() { _ = dms.Shutdown() })

	req := httptest.NewRequest(http.MethodPut,
		"/metrics/job/retention-job?retention=not-a-duration",
		strings.NewReader("retention_query_metric 1\n"))
	req = req.WithContext(ctxWithParams(map[string]string{"job": "retention-job"}, req))
	w := httptest.NewRecorder()

	Push(dms, true, true, false, logger)(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("invalid retention status = %d, want 400; body: %s", w.Code, w.Body.String())
	}
}
