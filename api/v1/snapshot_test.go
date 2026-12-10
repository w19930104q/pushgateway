// Copyright The Prometheus Authors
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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/route"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/pushgateway/storage"
)

func newSnapshotAPITestStore(t *testing.T) *storage.DiskMetricStore {
	t.Helper()
	dms := storage.NewDiskMetricStore("", time.Hour, nil, logger)
	t.Cleanup(func() { _ = dms.Shutdown() })

	labels := map[string]string{"job": "api-audit-job", "instance": "api-instance"}
	family := &dto.MetricFamily{
		Name: new("api_snapshot_gauge"),
		Help: new("A metric for snapshot API tests."),
		Type: dto.MetricType_GAUGE.Enum(),
		Metric: []*dto.Metric{{
			Label: []*dto.LabelPair{
				{Name: new("job"), Value: new(labels["job"])},
				{Name: new("instance"), Value: new(labels["instance"])},
			},
			Gauge: &dto.Gauge{Value: proto.Float64(9)},
		}},
	}
	done := make(chan error, 1)
	dms.SubmitWriteRequest(storage.WriteRequest{
		Labels:         labels,
		Timestamp:      time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC),
		MetricFamilies: map[string]*dto.MetricFamily{family.GetName(): family},
		Done:           done,
	})
	if err := <-done; err != nil {
		t.Fatalf("failed to seed snapshot store: %v", err)
	}
	return dms
}

func TestSnapshotAPIExportImport(t *testing.T) {
	dms := newSnapshotAPITestStore(t)
	api := New(logger, dms, testFlags, testBuildInfo)
	if api.snapshots == nil {
		t.Fatal("disk metric store should implement snapshot API")
	}

	router := route.New()
	api.Register(router)

	exportReq := httptest.NewRequest(http.MethodGet, "/snapshot/export", nil)
	exportW := httptest.NewRecorder()
	router.ServeHTTP(exportW, exportReq)

	if exportW.Code != http.StatusOK {
		t.Fatalf("export status = %d, body: %s", exportW.Code, exportW.Body.String())
	}
	if contentType := exportW.Header().Get("Content-Type"); !strings.HasPrefix(contentType, "application/x-ndjson") {
		t.Fatalf("unexpected Content-Type %q", contentType)
	}
	if disposition := exportW.Header().Get("Content-Disposition"); !strings.Contains(disposition, `attachment; filename="pushgateway-snapshot-`) || !strings.HasSuffix(disposition, `.jsonl"`) {
		t.Fatalf("unexpected Content-Disposition %q", disposition)
	}
	exportBody := exportW.Body.Bytes()
	if !bytes.Contains(exportBody, []byte(`"type":"pushgateway-snapshot-header"`)) {
		t.Fatalf("export missing header record:\n%s", exportBody)
	}
	if !bytes.Contains(exportBody, []byte(`"api_snapshot_gauge"`)) || !bytes.Contains(exportBody, []byte("api-audit-job")) {
		t.Fatalf("export missing seeded group/family:\n%s", exportBody)
	}

	// Add one malformed physical line after the valid snapshot.
	importBody := append(append([]byte{}, exportBody...), []byte("this-line-is-malformed\n")...)
	importReq := httptest.NewRequest(http.MethodPost, "/snapshot/import", bytes.NewReader(importBody))
	importW := httptest.NewRecorder()
	router.ServeHTTP(importW, importReq)

	if importW.Code != http.StatusOK {
		t.Fatalf("import status = %d, body: %s", importW.Code, importW.Body.String())
	}
	var apiResponse response
	if err := json.Unmarshal(importW.Body.Bytes(), &apiResponse); err != nil {
		t.Fatalf("invalid JSON response: %v\nbody: %s", err, importW.Body.String())
	}
	if apiResponse.Status != statusSuccess {
		t.Fatalf("import API status = %q, error: %s", apiResponse.Status, apiResponse.Error)
	}
	data, err := json.Marshal(apiResponse.Data)
	if err != nil {
		t.Fatal(err)
	}
	var report storage.SnapshotImportReport
	if err := json.Unmarshal(data, &report); err != nil {
		t.Fatalf("cannot decode import report %s: %v", data, err)
	}
	if report.ImportedGroups != 1 || report.ImportedFamilies != 3 {
		t.Fatalf("unexpected import report: %+v", report)
	}
	if report.SkippedLines != 1 || len(report.Errors) != 1 {
		t.Fatalf("expected one skipped line, got %+v", report)
	}
	if report.Errors[0].Line != bytes.Count(exportBody, []byte{'\n'})+1 {
		t.Fatalf("malformed line reported at %d, expected %d", report.Errors[0].Line, bytes.Count(exportBody, []byte{'\n'})+1)
	}

	// The valid snapshot was imported back into the same store and the
	// seeded gauge remains available with its sanitized group labels.
	groups := dms.GetMetricFamiliesMap()
	if len(groups) != 1 {
		t.Fatalf("expected one group after reimport, got %d", len(groups))
	}
}

func TestSnapshotAPIImportInvalidMode(t *testing.T) {
	dms := newSnapshotAPITestStore(t)
	api := New(logger, dms, testFlags, testBuildInfo)

	req := httptest.NewRequest(http.MethodPost, "/snapshot/import?mode=invalid", strings.NewReader(""))
	w := httptest.NewRecorder()
	api.snapshotImport(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("wanted 400 for invalid mode, got %d: %s", w.Code, w.Body.String())
	}
}
