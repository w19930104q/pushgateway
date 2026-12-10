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
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/route"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/pushgateway/storage"
	"github.com/prometheus/pushgateway/testutil"
)

func pushTestGroupForGroupsAPI(t *testing.T, dms *storage.DiskMetricStore, labels map[string]string, lastPush time.Time, metricName string) {
	t.Helper()
	mf := &dto.MetricFamily{
		Name: proto.String(metricName),
		Type: dto.MetricType_GAUGE.Enum(),
		Metric: []*dto.Metric{{
			Gauge: &dto.Gauge{Value: proto.Float64(1)},
		}},
	}
	done := make(chan error, 1)
	dms.SubmitWriteRequest(storage.WriteRequest{
		Labels:         labels,
		Timestamp:      lastPush,
		MetricFamilies: testutil.MetricFamiliesMap(mf),
		Done:           done,
	})
	if err := <-done; err != nil {
		t.Fatalf("push group %v failed: %v", labels, err)
	}
}

func decodeEnvelope[T any](t *testing.T, body io.Reader) T {
	t.Helper()
	var envelope struct {
		Status status `json:"status"`
		Data   T      `json:"data"`
		Error  string `json:"error"`
	}
	if err := json.NewDecoder(body).Decode(&envelope); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if envelope.Status != statusSuccess {
		t.Fatalf("unexpected API status %q: %s", envelope.Status, envelope.Error)
	}
	return envelope.Data
}

func TestGroupsAPIRoutesAndCleanup(t *testing.T) {
	dms := storage.NewDiskMetricStore("", time.Hour, nil, logger)
	defer func() {
		if err := dms.Shutdown(); err != nil {
			t.Fatal(err)
		}
	}()

	api := New(logger, dms, testFlags, testBuildInfo)
	router := route.New()
	api.Register(router)
	server := httptest.NewServer(router)
	defer server.Close()

	oldTime := time.Now().Add(-60 * 24 * time.Hour)
	recentTime := time.Now().Add(-time.Hour)
	oldLabels := map[string]string{"job": "old-job", "instance": "old-instance"}
	recentLabels := map[string]string{"job": "recent-job"}
	pushTestGroupForGroupsAPI(t, dms, oldLabels, oldTime, "old_metric")
	pushTestGroupForGroupsAPI(t, dms, recentLabels, recentTime, "recent_metric")

	resp, err := http.Get(server.URL + "/groups")
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /groups status = %d", resp.StatusCode)
	}
	groups := decodeEnvelope[[]groupResponse](t, resp.Body)
	resp.Body.Close()
	if len(groups) != 2 {
		t.Fatalf("expected 2 groups, got %d: %+v", len(groups), groups)
	}

	var oldGroup *groupResponse
	for i := range groups {
		if groups[i].Labels["job"] == "old-job" {
			oldGroup = &groups[i]
		}
	}
	if oldGroup == nil {
		t.Fatalf("old group missing from %+v", groups)
	}
	if oldGroup.MetricCount != 3 {
		t.Errorf("expected one pushed family plus push timestamp families (3), got %d", oldGroup.MetricCount)
	}
	if !oldGroup.LastPushTime.Before(time.Now().Add(-30 * 24 * time.Hour)) {
		t.Errorf("old group last push %v is not older than 30 days", oldGroup.LastPushTime)
	}
	if oldGroup.KeyBase64 == "" {
		t.Error("expected base64 grouping key")
	}

	cleanupBody := bytes.NewBufferString(`{"older_than_days":30}`)
	resp, err = http.Post(server.URL+"/groups/cleanup", "application/json", cleanupBody)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		t.Fatalf("cleanup status = %d, body: %s", resp.StatusCode, body)
	}
	cleanupResult := decodeEnvelope[cleanupGroupsResponse](t, resp.Body)
	resp.Body.Close()
	if cleanupResult.ScannedGroups != 2 || cleanupResult.DeletedGroups != 1 {
		t.Fatalf("unexpected cleanup result: %+v", cleanupResult)
	}
	if len(cleanupResult.Groups) != 1 || cleanupResult.Groups[0].Labels["job"] != "old-job" {
		t.Fatalf("cleanup did not return deleted old group: %+v", cleanupResult.Groups)
	}

	resp, err = http.Get(server.URL + "/groups")
	if err != nil {
		t.Fatal(err)
	}
	groups = decodeEnvelope[[]groupResponse](t, resp.Body)
	resp.Body.Close()
	if len(groups) != 1 || groups[0].Labels["job"] != "recent-job" {
		t.Fatalf("expected only recent group after cleanup, got %+v", groups)
	}

	deleteBody := bytes.NewBufferString(`{"labels":{"job":"recent-job"}}`)
	req, err := http.NewRequest(http.MethodDelete, server.URL+"/groups", deleteBody)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		t.Fatalf("DELETE /groups status = %d, body: %s", resp.StatusCode, body)
	}
	deleted := decodeEnvelope[map[string]any](t, resp.Body)
	resp.Body.Close()
	if deleted["deleted"] != true {
		t.Fatalf("expected deleted=true, got %+v", deleted)
	}

	resp, err = http.Get(server.URL + "/groups")
	if err != nil {
		t.Fatal(err)
	}
	groups = decodeEnvelope[[]groupResponse](t, resp.Body)
	resp.Body.Close()
	if len(groups) != 0 {
		t.Fatalf("expected no groups after delete, got %+v", groups)
	}

	resp, err = http.Post(
		server.URL+"/groups/cleanup",
		"application/json",
		bytes.NewBufferString(`{"older_than_days":0}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid retention status = %d, want 400", resp.StatusCode)
	}
	resp.Body.Close()

	req, _ = http.NewRequest(http.MethodDelete, server.URL+"/groups", bytes.NewBufferString(`{"labels":{"job":"missing"}}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing group delete status = %d, want 404", resp.StatusCode)
	}
	resp.Body.Close()
}

func TestGroupsCleanupQueryParameter(t *testing.T) {
	dms := storage.NewDiskMetricStore("", time.Hour, nil, logger)
	defer func() { _ = dms.Shutdown() }()
	api := New(logger, dms, testFlags, testBuildInfo)
	router := route.New()
	api.Register(router)
	server := httptest.NewServer(router)
	defer server.Close()

	pushTestGroupForGroupsAPI(t, dms, map[string]string{"job": "old"}, time.Now().Add(-10*24*time.Hour), "m")

	resp, err := http.Post(server.URL+"/groups/cleanup?days=7", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("query cleanup status = %d, body: %s", resp.StatusCode, body)
	}
	result := decodeEnvelope[cleanupGroupsResponse](t, resp.Body)
	if result.DeletedGroups != 1 || result.OlderThanDays != 7 {
		t.Fatalf("unexpected query cleanup result: %+v", result)
	}
	resp.Body.Close()

	pushTestGroupForGroupsAPI(t, dms, map[string]string{"job": "key-delete"}, time.Now(), "key_metric")
	resp, err = http.Get(server.URL + "/groups")
	if err != nil {
		t.Fatal(err)
	}
	groups := decodeEnvelope[[]groupResponse](t, resp.Body)
	resp.Body.Close()
	var keyBase64 string
	for _, group := range groups {
		if group.Labels["job"] == "key-delete" {
			keyBase64 = group.KeyBase64
		}
	}
	if keyBase64 == "" {
		t.Fatalf("key-delete group not found: %+v", groups)
	}

	req, err := http.NewRequest(http.MethodDelete, server.URL+"/groups/"+keyBase64, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		t.Fatalf("delete by key status = %d, body: %s", resp.StatusCode, body)
	}
	resp.Body.Close()

	resp, err = http.Get(server.URL + "/groups")
	if err != nil {
		t.Fatal(err)
	}
	groups = decodeEnvelope[[]groupResponse](t, resp.Body)
	resp.Body.Close()
	if len(groups) != 0 {
		t.Fatalf("expected key-delete group removed, got %+v", groups)
	}

	req, err = http.NewRequest(http.MethodDelete, server.URL+"/groups/invalid!key", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid key status = %d, want 400", resp.StatusCode)
	}
	resp.Body.Close()
}
