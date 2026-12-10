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
	"strconv"
	"strings"
	"testing"

	dto "github.com/prometheus/client_model/go"

	"github.com/prometheus/pushgateway/auth"
	"github.com/prometheus/pushgateway/storage"
)

type authBenchmarkStore struct{}

func (*authBenchmarkStore) SubmitWriteRequest(storage.WriteRequest) {}
func (*authBenchmarkStore) GetMetricFamilies() []*dto.MetricFamily {
	return nil
}

func (*authBenchmarkStore) GetMetricFamiliesMap() storage.GroupingKeyToMetricGroup {
	return nil
}
func (*authBenchmarkStore) Shutdown() error { return nil }
func (*authBenchmarkStore) Healthy() error  { return nil }
func (*authBenchmarkStore) Ready() error    { return nil }

func newPushBenchmarkHandler(b *testing.B, withAuthorization bool) func(http.ResponseWriter, *http.Request) {
	b.Helper()
	if !withAuthorization {
		return Push(&authBenchmarkStore{}, false, false, false, logger)
	}

	manager := auth.NewManager(auth.Config{AdminID: "admin", AdminToken: "admin-token"})
	if _, err := manager.CreateAccount(auth.CreateAccountRequest{ID: "pusher", Token: "pusher-token"}); err != nil {
		b.Fatal(err)
	}
	for i := 0; i < 10_000; i++ {
		distinctKey := storage.GroupingKeyFor(map[string]string{
			"job":      "bench",
			"instance": "inst",
			"index":    strconv.Itoa(i),
		})
		if _, err := manager.AddGroupOwner(distinctKey, "pusher"); err != nil {
			b.Fatal(err)
		}
	}
	requestGroupKey := storage.GroupingKeyFor(map[string]string{"job": "bench", "instance": "inst"})
	if _, err := manager.AddGroupOwner(requestGroupKey, "pusher"); err != nil {
		b.Fatal(err)
	}
	return Push(&authBenchmarkStore{}, false, false, false, logger, manager)
}

func runPushBenchmark(b *testing.B, h func(http.ResponseWriter, *http.Request), withAuthorization bool) {
	b.Helper()
	params := map[string]string{"job": "bench", "labels": "/instance/inst"}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(
			http.MethodPost,
			"http://example.org/metrics/job/bench/labels/instance/inst",
			strings.NewReader("bench_metric 1\n"),
		)
		req = req.WithContext(ctxWithParams(params, req))
		if withAuthorization {
			req.Header.Set("Authorization", "Bearer pusher-token")
		}
		w := httptest.NewRecorder()
		h(w, req)
		if w.Code != http.StatusAccepted {
			b.Fatalf("unexpected status %d: %s", w.Code, w.Body.String())
		}
	}
}

func BenchmarkPushWithoutGroupAuthorization(b *testing.B) {
	h := newPushBenchmarkHandler(b, false)
	runPushBenchmark(b, h, false)
}

func BenchmarkPushWithGroupAuthorization10000Groups(b *testing.B) {
	h := newPushBenchmarkHandler(b, true)
	runPushBenchmark(b, h, true)
}
