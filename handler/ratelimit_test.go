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
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func newTestPushRateLimiter(t testing.TB, config PushRateLimitConfig) (*PushRateLimiter, *prometheus.Registry, *time.Time) {
	now := time.Unix(1_700_000_000, 0)
	registerer := prometheus.NewRegistry()
	limiter, err := NewPushRateLimiter(config, registerer)
	if err != nil {
		t.Fatal(err)
	}
	limiter.now = func() time.Time { return now }
	limiter.lastCleanup = now.Unix()
	return limiter, registerer, &now
}

func TestPushRateLimiterAllowsConfiguredQuotaAndRejectsExcess(t *testing.T) {
	limiter, registry, now := newTestPushRateLimiter(t, PushRateLimitConfig{
		DefaultLimit: 2,
		ClientLimits: map[string]int{"192.0.2.10": 1},
	})

	firstClient := newRateLimitRequest("192.0.2.10:1234", "", "")
	secondClient := newRateLimitRequest("192.0.2.20:1234", "", "")

	if !limiter.Allow(firstClient) {
		t.Fatal("first request from overridden client should be allowed")
	}
	if limiter.Allow(firstClient) {
		t.Fatal("second request from overridden client should be rejected")
	}

	if !limiter.Allow(secondClient) {
		t.Fatal("first request from default-limit client should be allowed")
	}
	if !limiter.Allow(secondClient) {
		t.Fatal("second request from default-limit client should be allowed")
	}
	if limiter.Allow(secondClient) {
		t.Fatal("third request from default-limit client should be rejected")
	}

	*now = now.Add(time.Second)
	if !limiter.Allow(firstClient) {
		t.Fatal("request should be allowed after the one-second window resets")
	}

	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}

	if got := gatherMetricValue(t, families, "pushgateway_push_rate_limit_requests_total", map[string]string{
		"client": "192.0.2.10",
		"result": "rejected",
	}); got != 1 {
		t.Fatalf("expected one rejected request, got %v", got)
	}
	if got := gatherMetricValue(t, families, "pushgateway_push_rate_limit_current_requests", map[string]string{
		"client": "192.0.2.20",
	}); got != 0 {
		t.Fatalf("expected previous-window current requests to reset to zero, got %v", got)
	}
	if got := gatherMetricValue(t, families, "pushgateway_push_rate_limit_max_requests_per_second", map[string]string{
		"client": "192.0.2.20",
	}); got != 2 {
		t.Fatalf("expected configured limit 2, got %v", got)
	}
	if got := gatherMetricValue(t, families, "pushgateway_push_rate_limit_active_clients", nil); got != 2 {
		t.Fatalf("expected two active clients, got %v", got)
	}
}

func TestPushRateLimiterUsesConfiguredClientHeader(t *testing.T) {
	limiter, _, _ := newTestPushRateLimiter(t, PushRateLimitConfig{
		DefaultLimit: 1,
		ClientHeader: "X-Client-ID",
	})

	first := newRateLimitRequest("192.0.2.1:1234", "X-Client-ID", "tenant-a")
	second := newRateLimitRequest("192.0.2.2:1234", "X-Client-ID", "tenant-a")
	third := newRateLimitRequest("192.0.2.3:1234", "X-Client-ID", "tenant-b")
	fourth := newRateLimitRequest("192.0.2.4:1234", "", "")

	if !limiter.Allow(first) {
		t.Fatal("first request for tenant-a should be allowed")
	}
	if limiter.Allow(second) {
		t.Fatal("second request for tenant-a should be rejected")
	}
	if !limiter.Allow(third) {
		t.Fatal("request for tenant-b should have an independent quota")
	}
	if !limiter.Allow(fourth) {
		t.Fatal("request without client header should fall back to peer IP")
	}
}

func TestPushRateLimiterUsesFirstForwardedClient(t *testing.T) {
	limiter, _, _ := newTestPushRateLimiter(t, PushRateLimitConfig{
		DefaultLimit: 1,
		ClientHeader: "X-Forwarded-For",
	})

	request := newRateLimitRequest("10.0.0.1:1234", "X-Forwarded-For", "203.0.113.10, 198.51.100.5")
	if got := limiter.clientID(request); got != "203.0.113.10" {
		t.Fatalf("expected first forwarded IP as client ID, got %q", got)
	}
}

func TestPushRateLimiterClientIDFromPeerAddress(t *testing.T) {
	limiter, _, _ := newTestPushRateLimiter(t, PushRateLimitConfig{DefaultLimit: 1})

	testCases := map[string]string{
		"192.0.2.10:1234":    "192.0.2.10",
		"[2001:db8::1]:1234": "2001:db8::1",
		"[2001:db8::1]":      "2001:db8::1",
	}

	for remoteAddr, expectedClient := range testCases {
		request := newRateLimitRequest(remoteAddr, "", "")
		if got := limiter.clientID(request); got != expectedClient {
			t.Errorf("for remote address %q expected client %q, got %q", remoteAddr, expectedClient, got)
		}
	}
}

func TestPushRateLimiterRemovesIdleClients(t *testing.T) {
	limiter, registry, now := newTestPushRateLimiter(t, PushRateLimitConfig{DefaultLimit: 1})
	request := newRateLimitRequest("192.0.2.10:1234", "", "")

	if !limiter.Allow(request) {
		t.Fatal("request should be allowed")
	}
	*now = now.Add(time.Duration(rateLimitCleanupIntervalSeconds+rateLimitIdleTTLSeconds) * time.Second)
	limiter.cleanup(now.Unix())

	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if got := gatherMetricValue(t, families, "pushgateway_push_rate_limit_active_clients", nil); got != 0 {
		t.Fatalf("expected idle client to be removed, got active client count %v", got)
	}
}

func TestPushRejectsRateLimitedRequestBeforeReadingBody(t *testing.T) {
	limiter, _, _ := newTestPushRateLimiter(t, PushRateLimitConfig{DefaultLimit: 1})
	store := &MockMetricStore{}
	pushHandler := Push(store, false, false, false, logger, limiter)

	request := httptest.NewRequest(http.MethodPost, "/metrics/job/test", bytes.NewBufferString("metric 1\n"))
	request.RemoteAddr = "192.0.2.10:1234"
	request = request.WithContext(ctxWithParams(map[string]string{"job": "test"}, request))

	firstResponse := httptest.NewRecorder()
	pushHandler(firstResponse, request)
	if firstResponse.Code != http.StatusAccepted {
		t.Fatalf("expected first request to be accepted, got %d", firstResponse.Code)
	}

	secondResponse := httptest.NewRecorder()
	pushHandler(secondResponse, request)
	if secondResponse.Code != http.StatusTooManyRequests {
		t.Fatalf("expected status %d, got %d", http.StatusTooManyRequests, secondResponse.Code)
	}
	if got := secondResponse.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("expected Retry-After header 1, got %q", got)
	}
	if !strings.Contains(secondResponse.Body.String(), "push rate limit exceeded") {
		t.Fatalf("expected explicit rate limit error, got %q", secondResponse.Body.String())
	}
	if len(store.writeRequests) != 1 {
		t.Fatalf("expected only one request to reach storage, got %d", len(store.writeRequests))
	}
}

func TestParseClientRateLimits(t *testing.T) {
	limits, err := ParseClientRateLimits([]string{"192.0.2.1=10", "tenant-a = 20"})
	if err != nil {
		t.Fatal(err)
	}
	if limits["192.0.2.1"] != 10 || limits["tenant-a"] != 20 {
		t.Fatalf("unexpected parsed limits: %#v", limits)
	}

	invalidValues := []string{
		"missing-limit",
		"client=zero",
		"client=0",
		"=10",
		"client=10=20",
	}
	for _, value := range invalidValues {
		if _, err := ParseClientRateLimits([]string{value}); err == nil {
			t.Fatalf("expected %q to be rejected", value)
		}
	}
	if _, err := ParseClientRateLimits([]string{"client=1", "client=2"}); err == nil {
		t.Fatal("expected duplicate client override to be rejected")
	}
}

func TestNewPushRateLimiterRejectsInvalidConfig(t *testing.T) {
	if _, err := NewPushRateLimiter(PushRateLimitConfig{DefaultLimit: 0}, prometheus.NewRegistry()); err == nil {
		t.Fatal("expected zero default limit to be rejected")
	}
	if _, err := NewPushRateLimiter(PushRateLimitConfig{
		DefaultLimit: 1,
		ClientLimits: map[string]int{"client": 0},
	}, prometheus.NewRegistry()); err == nil {
		t.Fatal("expected invalid client override to be rejected")
	}
}

func BenchmarkPushRateLimiterAllow(b *testing.B) {
	limiter, _, now := newTestPushRateLimiter(b, PushRateLimitConfig{DefaultLimit: 1_000_000})
	request := newRateLimitRequest("192.0.2.10:1234", "", "")

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			limiter.Allow(request)
		}
	})

	_ = now
}

func newRateLimitRequest(remoteAddr, headerName, headerValue string) *http.Request {
	request := httptest.NewRequest(http.MethodPost, "/metrics/job/test", nil)
	request.RemoteAddr = remoteAddr
	if headerName != "" {
		request.Header.Set(headerName, headerValue)
	}
	return request
}

func gatherMetricValue(t *testing.T, families []*dto.MetricFamily, metricName string, labels map[string]string) float64 {
	t.Helper()

	for _, family := range families {
		if family.GetName() != metricName {
			continue
		}
		for _, metric := range family.GetMetric() {
			if !metricLabelsMatch(metric, labels) {
				continue
			}
			if metric.GetCounter() != nil {
				return metric.GetCounter().GetValue()
			}
			if metric.GetGauge() != nil {
				return metric.GetGauge().GetValue()
			}
		}
	}

	t.Fatalf("metric %q with labels %#v not found", metricName, labels)
	return 0
}

func metricLabelsMatch(metric *dto.Metric, expected map[string]string) bool {
	if len(metric.GetLabel()) != len(expected) {
		return false
	}
	for _, label := range metric.GetLabel() {
		if expected[label.GetName()] != label.GetValue() {
			return false
		}
	}
	return true
}
