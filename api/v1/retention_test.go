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
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/common/route"

	"github.com/prometheus/pushgateway/storage"
)

func codexNewRetentionAPITest(t *testing.T) (*API, *route.Router, *storage.DiskMetricStore) {
	t.Helper()
	dms := storage.NewDiskMetricStore("", time.Hour, nil, logger,
		storage.WithRetentionSweepInterval(time.Hour),
		storage.WithRetentionSweeperDisabled(),
	)
	t.Cleanup(func() { _ = dms.Shutdown() })
	api := New(logger, dms, testFlags, testBuildInfo)
	r := route.New()
	api.Register(r)
	return api, r, dms
}

func codexServeRetentionRequest(t *testing.T, r *route.Router, method, target string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var reader *bytes.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(raw)
	} else {
		reader = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, target, reader)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func codexDecodeRetentionEnvelope(t *testing.T, w *httptest.ResponseRecorder) response {
	t.Helper()
	var envelope response
	if err := json.Unmarshal(w.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode response %q: %v", w.Body.String(), err)
	}
	return envelope
}

func codexDecodeRetentionPolicyData(t *testing.T, envelope response) retentionPolicyJSON {
	t.Helper()
	raw, err := json.Marshal(envelope.Data)
	if err != nil {
		t.Fatal(err)
	}
	var policy retentionPolicyJSON
	if err := json.Unmarshal(raw, &policy); err != nil {
		t.Fatalf("decode policy %s: %v", raw, err)
	}
	return policy
}

func TestCodexRetentionGroupRouteLifecycle(t *testing.T) {
	_, r, dms := codexNewRetentionAPITest(t)
	labels := map[string]string{"job": "api-job", "instance": "api-instance"}
	key := storage.GroupingKeyFor(labels)

	w := codexServeRetentionRequest(t, r, http.MethodPut,
		"/retention/job/api-job/instance/api-instance?retention=10s", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("PUT status = %d, body: %s", w.Code, w.Body.String())
	}
	envelope := codexDecodeRetentionEnvelope(t, w)
	if envelope.Status != statusSuccess {
		t.Fatalf("unexpected envelope: %+v", envelope)
	}
	policy := codexDecodeRetentionPolicyData(t, envelope)
	decodedKey, err := decodeGroupingKey(policy.GroupingKeyBase64)
	if err != nil {
		t.Fatal(err)
	}
	if decodedKey != key || policy.GroupingKeyEncoding != groupingKeyEncodingBase64URL ||
		policy.Retention != "10s" || policy.RetentionNanoseconds != int64(10*time.Second) {
		t.Fatalf("unexpected policy response: %+v", policy)
	}

	saved, ok := dms.GetRetentionPolicy(key)
	if !ok || saved.TTL != 10*time.Second {
		t.Fatalf("storage policy not saved: %+v ok=%v", saved, ok)
	}

	w = codexServeRetentionRequest(t, r, http.MethodGet,
		"/retention/job/api-job/instance/api-instance", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("GET status = %d, body: %s", w.Code, w.Body.String())
	}
	policy = codexDecodeRetentionPolicyData(t, codexDecodeRetentionEnvelope(t, w))
	if policy.Retention != "10s" {
		t.Fatalf("GET returned %+v", policy)
	}

	w = codexServeRetentionRequest(t, r, http.MethodGet, "/retention", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("list status = %d, body: %s", w.Code, w.Body.String())
	}
	var list retentionListJSON
	listEnvelope := codexDecodeRetentionEnvelope(t, w)
	listRaw, _ := json.Marshal(listEnvelope.Data)
	if err := json.Unmarshal(listRaw, &list); err != nil {
		t.Fatal(err)
	}
	listedKey, err := decodeGroupingKey(list.Policies[0].GroupingKeyBase64)
	if err != nil {
		t.Fatal(err)
	}
	if list.DefaultRetention != "0s" || len(list.Policies) != 1 || listedKey != key {
		t.Fatalf("unexpected list: %+v", list)
	}

	w = codexServeRetentionRequest(t, r, http.MethodDelete,
		"/retention/job/api-job/instance/api-instance", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("DELETE status = %d, body: %s", w.Code, w.Body.String())
	}
	if _, ok := dms.GetRetentionPolicy(key); ok {
		t.Fatal("policy still exists after DELETE")
	}

	w = codexServeRetentionRequest(t, r, http.MethodGet,
		"/retention/job/api-job/instance/api-instance", nil)
	if w.Code != http.StatusNotFound {
		t.Fatalf("missing GET status = %d, want 404; body: %s", w.Code, w.Body.String())
	}
	errorEnvelope := codexDecodeRetentionEnvelope(t, w)
	if errorEnvelope.ErrorType != errorNotFound {
		t.Fatalf("error type = %q, want %q", errorEnvelope.ErrorType, errorNotFound)
	}
}

func TestCodexRetentionCollectionAcceptsLabelsAndFlexibleDurations(t *testing.T) {
	_, r, dms := codexNewRetentionAPITest(t)
	labels := map[string]string{"job": "json-job", "zone": "a"}
	key := storage.GroupingKeyFor(labels)

	w := codexServeRetentionRequest(t, r, http.MethodPut, "/retention", map[string]any{
		"labels":  labels,
		"ttl":     "5m",
		"forever": false,
	})
	if w.Code != http.StatusOK {
		t.Fatalf("label JSON PUT status = %d, body: %s", w.Code, w.Body.String())
	}
	saved, ok := dms.GetRetentionPolicy(key)
	if !ok || saved.TTL != 5*time.Minute {
		t.Fatalf("policy = %+v ok=%v", saved, ok)
	}

	w = codexServeRetentionRequest(t, r, http.MethodPut, "/retention", map[string]any{
		"grouping_key":      "custom-group-key",
		"retention_seconds": 30,
	})
	if w.Code != http.StatusOK {
		t.Fatalf("key JSON PUT status = %d, body: %s", w.Code, w.Body.String())
	}
	saved, ok = dms.GetRetentionPolicy("custom-group-key")
	if !ok || saved.TTL != 30*time.Second {
		t.Fatalf("custom key policy = %+v ok=%v", saved, ok)
	}

	w = codexServeRetentionRequest(t, r, http.MethodPut, "/retention", map[string]any{
		"grouping_key": "forever-key",
		"forever":      true,
	})
	if w.Code != http.StatusOK {
		t.Fatalf("forever PUT status = %d, body: %s", w.Code, w.Body.String())
	}
	saved, ok = dms.GetRetentionPolicy("forever-key")
	if !ok || saved.TTL != 0 {
		t.Fatalf("forever policy = %+v ok=%v", saved, ok)
	}

	w = codexServeRetentionRequest(t, r, http.MethodPut, "/retention", map[string]any{
		"grouping_key": "bad-duration",
		"retention":    "not-a-duration",
	})
	if w.Code != http.StatusBadRequest {
		t.Fatalf("invalid duration status = %d, want 400; body: %s", w.Code, w.Body.String())
	}
	errorEnvelope := codexDecodeRetentionEnvelope(t, w)
	if errorEnvelope.ErrorType != errorBadData {
		t.Fatalf("error type = %q, want %q", errorEnvelope.ErrorType, errorBadData)
	}

	w = codexServeRetentionRequest(t, r, http.MethodDelete, "/retention", map[string]any{
		"grouping_key": "custom-group-key",
	})
	if w.Code != http.StatusOK {
		t.Fatalf("collection DELETE status = %d, body: %s", w.Code, w.Body.String())
	}
	if _, ok := dms.GetRetentionPolicy("custom-group-key"); ok {
		t.Fatal("collection DELETE did not remove policy")
	}
}

func TestCodexRetentionBase64GroupRoute(t *testing.T) {
	_, r, dms := codexNewRetentionAPITest(t)
	job := "job with spaces"
	encodedJob := base64.RawURLEncoding.EncodeToString([]byte(job))
	target := "/retention/job@base64/" + encodedJob + "?retention=2h"

	w := codexServeRetentionRequest(t, r, http.MethodPut, target, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("base64 PUT status = %d, body: %s", w.Code, w.Body.String())
	}
	key := storage.GroupingKeyFor(map[string]string{"job": job})
	policy, ok := dms.GetRetentionPolicy(key)
	if !ok || policy.TTL != 2*time.Hour || policy.Labels["job"] != job {
		t.Fatalf("base64 policy = %+v ok=%v", policy, ok)
	}
}
