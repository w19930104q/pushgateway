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

package storage

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"
)

func newSnapshotTestStore(t *testing.T) *DiskMetricStore {
	t.Helper()
	dms := NewDiskMetricStore("", time.Hour, nil, logger)
	t.Cleanup(func() { _ = dms.Shutdown() })
	return dms
}

func snapshotGaugeFamily(name string, value float64, labels ...*dto.LabelPair) *dto.MetricFamily {
	return &dto.MetricFamily{
		Name: new(name),
		Help: new("Snapshot test metric " + name),
		Type: dto.MetricType_GAUGE.Enum(),
		Metric: []*dto.Metric{{
			Label: labels,
			Gauge: &dto.Gauge{
				Value: new(value),
			},
		}},
	}
}

func addSnapshotTestGroup(
	t testing.TB,
	dms *DiskMetricStore,
	labels map[string]string,
	timestamp time.Time,
	families map[string]*dto.MetricFamily,
) string {
	t.Helper()
	groupLabels := maps.Clone(labels)
	group := MetricGroup{
		Labels:  groupLabels,
		Metrics: make(NameToTimestampedMetricFamilyMap, len(families)),
	}
	for name, family := range families {
		sanitizeLabels(family, groupLabels)
		group.Metrics[name] = TimestampedMetricFamily{
			Timestamp:            timestamp,
			GobbableMetricFamily: (*GobbableMetricFamily)(family),
		}
	}

	key := groupingKeyFor(groupLabels)
	dms.lock.Lock()
	dms.metricGroups[key] = group
	dms.lock.Unlock()
	return key
}

func assertSnapshotGroupsEqual(t *testing.T, want, got GroupingKeyToMetricGroup) {
	t.Helper()
	if len(want) != len(got) {
		t.Fatalf("wanted %d groups, got %d", len(want), len(got))
	}
	for key, wantedGroup := range want {
		gotGroup, ok := got[key]
		if !ok {
			t.Fatalf("missing group %q", key)
		}
		if !maps.Equal(wantedGroup.Labels, gotGroup.Labels) {
			t.Fatalf("group %q labels mismatch: want %v, got %v", key, wantedGroup.Labels, gotGroup.Labels)
		}
		if len(wantedGroup.Metrics) != len(gotGroup.Metrics) {
			t.Fatalf("group %q has %d families, want %d", key, len(gotGroup.Metrics), len(wantedGroup.Metrics))
		}
		for name, wantedFamily := range wantedGroup.Metrics {
			gotFamily, ok := gotGroup.Metrics[name]
			if !ok {
				t.Fatalf("missing family %q in group %q", name, key)
			}
			if !wantedFamily.Timestamp.Equal(gotFamily.Timestamp) {
				t.Fatalf("family %q timestamp mismatch: want %v, got %v", name, wantedFamily.Timestamp, gotFamily.Timestamp)
			}
			if !proto.Equal(wantedFamily.GetMetricFamily(), gotFamily.GetMetricFamily()) {
				t.Fatalf("family %q proto mismatch:\nwant: %v\ngot:  %v", name, wantedFamily.GetMetricFamily(), gotFamily.GetMetricFamily())
			}
		}
	}
}

func TestSnapshotExportImportRoundTrip(t *testing.T) {
	source := newSnapshotTestStore(t)
	ts := time.Date(2026, 12, 11, 1, 2, 3, 456789000, time.FixedZone("CST", 8*60*60))

	labels1 := map[string]string{
		"job":      "audit job",
		"instance": `inst'a"n\ce`,
		"region":   "亚洲",
	}
	labels2 := map[string]string{
		"job":      "second-job",
		"instance": "second-instance",
	}

	counter := &dto.MetricFamily{
		Name: new("requests_total"),
		Help: new("Total requests."),
		Type: dto.MetricType_COUNTER.Enum(),
		Metric: []*dto.Metric{{
			Label: []*dto.LabelPair{{
				Name:  new("path"),
				Value: new(`/api/"v1"\snapshot`),
			}},
			Counter: &dto.Counter{Value: proto.Float64(123456789012345678)},
		}},
	}
	summary := &dto.MetricFamily{
		Name: new("request_duration_seconds"),
		Help: new("Request duration."),
		Type: dto.MetricType_SUMMARY.Enum(),
		Metric: []*dto.Metric{{
			Summary: &dto.Summary{
				SampleCount: proto.Uint64(42),
				SampleSum:   new(12.5),
				Quantile: []*dto.Quantile{{
					Quantile: new(0.99),
					Value:    new(1.25),
				}},
			},
		}},
	}
	classicHistogram := &dto.MetricFamily{
		Name: new("classic_histogram_seconds"),
		Type: dto.MetricType_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{
			Histogram: &dto.Histogram{
				SampleCount: proto.Uint64(20),
				SampleSum:   new(99.23),
				Bucket: []*dto.Bucket{
					{UpperBound: proto.Float64(1), CumulativeCount: proto.Uint64(3)},
					{UpperBound: proto.Float64(10), CumulativeCount: proto.Uint64(17)},
				},
			},
		}},
	}
	nativeHistogram := proto.Clone(mfHist).(*dto.MetricFamily)

	key1 := addSnapshotTestGroup(t, source, labels1, ts, map[string]*dto.MetricFamily{
		counter.GetName():          counter,
		summary.GetName():          summary,
		classicHistogram.GetName(): classicHistogram,
		nativeHistogram.GetName():  nativeHistogram,
		pushMetricName:             newPushTimestampGauge(labels1, ts),
		pushFailedMetricName:       newPushFailedTimestampGauge(labels1, time.Time{}),
	})
	key2 := addSnapshotTestGroup(t, source, labels2, ts.Add(time.Second), map[string]*dto.MetricFamily{
		"simple_gauge": snapshotGaugeFamily("simple_gauge", 42),
	})

	var exported bytes.Buffer
	if err := source.ExportSnapshot(&exported); err != nil {
		t.Fatalf("ExportSnapshot failed: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(exported.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected one header and two group lines, got %d lines", len(lines))
	}
	var header snapshotHeaderWire
	if err := json.Unmarshal([]byte(lines[0]), &header); err != nil {
		t.Fatalf("invalid header line: %v", err)
	}
	if header.Format != SnapshotFormat || header.Version != SnapshotVersion || header.GroupCount != 2 {
		t.Fatalf("unexpected header: %+v", header)
	}

	restored := newSnapshotTestStore(t)
	report, err := restored.ImportSnapshot(bytes.NewReader(exported.Bytes()), SnapshotImportOptions{})
	if err != nil {
		t.Fatalf("ImportSnapshot failed: %v", err)
	}
	if report.ImportedGroups != 2 || report.ImportedFamilies != 7 || report.SkippedLines != 0 {
		t.Fatalf("unexpected import report: %+v", report)
	}

	assertSnapshotGroupsEqual(t, source.GetMetricFamiliesMap(), restored.GetMetricFamiliesMap())
	if _, ok := restored.GetMetricFamiliesMap()[key1]; !ok {
		t.Fatalf("restored store missing key %q", key1)
	}
	if _, ok := restored.GetMetricFamiliesMap()[key2]; !ok {
		t.Fatalf("restored store missing key %q", key2)
	}

	// File-based export and import must work through the same text format.
	snapshotPath := filepath.Join(t.TempDir(), "audit-snapshot.jsonl")
	if err := source.ExportSnapshotFile(snapshotPath); err != nil {
		t.Fatalf("ExportSnapshotFile failed: %v", err)
	}
	fileInfo, err := os.Stat(snapshotPath)
	if err != nil {
		t.Fatal(err)
	}
	if fileInfo.Size() == 0 {
		t.Fatal("snapshot file is empty")
	}
	fileRestored := newSnapshotTestStore(t)
	fileReport, err := fileRestored.ImportSnapshotFile(snapshotPath, SnapshotImportOptions{})
	if err != nil {
		t.Fatalf("ImportSnapshotFile failed: %v", err)
	}
	if fileReport.ImportedGroups != 2 {
		t.Fatalf("expected two groups from file, got %+v", fileReport)
	}
	assertSnapshotGroupsEqual(t, source.GetMetricFamiliesMap(), fileRestored.GetMetricFamiliesMap())
}

func TestSnapshotImportSkipsMalformedLinesAndReportsLineNumbers(t *testing.T) {
	source := newSnapshotTestStore(t)
	labels := map[string]string{"job": "valid-job", "instance": "valid-instance"}
	addSnapshotTestGroup(t, source, labels, time.Now(), map[string]*dto.MetricFamily{
		"valid_gauge": snapshotGaugeFamily("valid_gauge", 7),
	})

	var validSnapshot bytes.Buffer
	if err := source.ExportSnapshot(&validSnapshot); err != nil {
		t.Fatal(err)
	}
	validLines := strings.Split(strings.TrimSpace(validSnapshot.String()), "\n")

	input := strings.Join([]string{
		validLines[0],
		"this is not JSON",
		`{"type":"pushgateway-snapshot-group","format":"pushgateway-snapshot","version":1,"labels":{},"families":{}}`,
		`{"type":"pushgateway-snapshot-group","format":"pushgateway-snapshot","version":1,"labels":{"job":"bad-family"},"families":{"broken":{"timestamp":"2026-01-01T00:00:00Z","family":{}}}}`,
		validLines[1],
		`{"type":"pushgateway-snapshot-unknown","version":1}`,
		"",
	}, "\n") + "\n"

	target := newSnapshotTestStore(t)
	report, err := target.ImportSnapshot(strings.NewReader(input), SnapshotImportOptions{})
	if err != nil {
		t.Fatalf("ImportSnapshot must tolerate bad rows, got error: %v", err)
	}

	if report.LinesRead != 7 || report.RecordsRead != 6 {
		t.Fatalf("unexpected line counts: %+v", report)
	}
	if report.ImportedGroups != 1 || report.ImportedFamilies != 1 {
		t.Fatalf("expected one valid group/family, got report %+v", report)
	}
	if report.SkippedLines != 4 || len(report.Errors) != 4 {
		t.Fatalf("expected four skipped lines, got report %+v", report)
	}
	wantLines := []int{2, 3, 4, 6}
	for i, wantLine := range wantLines {
		if report.Errors[i].Line != wantLine {
			t.Fatalf("error %d: wanted line %d, got line %d (%s)", i, wantLine, report.Errors[i].Line, report.Errors[i].Error)
		}
		if report.Errors[i].Error == "" {
			t.Fatalf("error at line %d has empty message", wantLine)
		}
	}

	groups := target.GetMetricFamiliesMap()
	if len(groups) != 1 {
		t.Fatalf("expected only the valid group to be imported, got %d groups: %v", len(groups), groups)
	}
	key := groupingKeyFor(labels)
	value := groups[key].Metrics["valid_gauge"].GetMetricFamily().GetMetric()[0].GetGauge().GetValue()
	if value != 7 {
		t.Fatalf("valid metric value = %v, want 7", value)
	}
}

func TestSnapshotImportMergeAndReplace(t *testing.T) {
	snapshotSource := newSnapshotTestStore(t)
	snapshotLabels := map[string]string{"job": "snapshot-job"}
	addSnapshotTestGroup(t, snapshotSource, snapshotLabels, time.Now(), map[string]*dto.MetricFamily{
		"snapshot_gauge": snapshotGaugeFamily("snapshot_gauge", 1),
	})
	var snapshot bytes.Buffer
	if err := snapshotSource.ExportSnapshot(&snapshot); err != nil {
		t.Fatal(err)
	}

	target := newSnapshotTestStore(t)
	oldLabels := map[string]string{"job": "old-job"}
	addSnapshotTestGroup(t, target, oldLabels, time.Now(), map[string]*dto.MetricFamily{
		"old_gauge": snapshotGaugeFamily("old_gauge", 2),
	})

	mergeReport, err := target.ImportSnapshot(bytes.NewReader(snapshot.Bytes()), SnapshotImportOptions{Mode: SnapshotImportMerge})
	if err != nil {
		t.Fatalf("merge import failed: %v", err)
	}
	if mergeReport.ImportedGroups != 1 || mergeReport.ReplacedStore {
		t.Fatalf("unexpected merge report: %+v", mergeReport)
	}
	groups := target.GetMetricFamiliesMap()
	if len(groups) != 2 {
		t.Fatalf("merge should preserve unrelated group, got %d groups", len(groups))
	}

	replaceReport, err := target.ImportSnapshot(bytes.NewReader(snapshot.Bytes()), SnapshotImportOptions{Mode: SnapshotImportReplace})
	if err != nil {
		t.Fatalf("replace import failed: %v", err)
	}
	if !replaceReport.ReplacedStore || replaceReport.ImportedGroups != 1 {
		t.Fatalf("unexpected replace report: %+v", replaceReport)
	}
	groups = target.GetMetricFamiliesMap()
	if len(groups) != 1 {
		t.Fatalf("replace should remove unrelated group, got %d groups", len(groups))
	}
	if _, ok := groups[groupingKeyFor(snapshotLabels)]; !ok {
		t.Fatal("snapshot group missing after replace import")
	}
	if _, ok := groups[groupingKeyFor(oldLabels)]; ok {
		t.Fatal("old group survived replace import")
	}

	if _, err := target.ImportSnapshot(strings.NewReader(""), SnapshotImportOptions{Mode: SnapshotImportMode("bogus")}); err == nil {
		t.Fatal("expected unsupported mode error")
	}
}

type blockingSnapshotWriter struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
	data    []byte
}

func (w *blockingSnapshotWriter) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.started) })
	<-w.release
	w.data = append(w.data, p...)
	return len(p), nil
}

func TestSnapshotExportDoesNotIncludePushesDuringExport(t *testing.T) {
	dms := newSnapshotTestStore(t)
	labels := map[string]string{"job": "consistency-job", "instance": "consistency-instance"}
	key := addSnapshotTestGroup(t, dms, labels, time.Now(), map[string]*dto.MetricFamily{
		"consistency_gauge": snapshotGaugeFamily("consistency_gauge", 1),
	})

	writer := &blockingSnapshotWriter{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	exportErr := make(chan error, 1)
	go func() { exportErr <- dms.ExportSnapshot(writer) }()

	select {
	case <-writer.started:
	case <-time.After(5 * time.Second):
		t.Fatal("export did not reach streaming write")
	}

	updateDone := make(chan error, 1)
	dms.SubmitWriteRequest(WriteRequest{
		Labels:    labels,
		Timestamp: time.Now(),
		MetricFamilies: map[string]*dto.MetricFamily{
			"consistency_gauge": snapshotGaugeFamily("consistency_gauge", 2),
		},
		Done: updateDone,
	})

	// Wait until the write loop has dequeued the request. It then blocks on
	// the store write lock while the export still holds its read lock.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && len(dms.writeQueue) > 0 {
		time.Sleep(time.Millisecond)
	}
	select {
	case err := <-updateDone:
		t.Fatalf("update completed before export released the lock: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(writer.release)
	select {
	case err := <-exportErr:
		if err != nil {
			t.Fatalf("export failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("export did not finish after releasing writer")
	}

	select {
	case err := <-updateDone:
		if err != nil {
			t.Fatalf("concurrent update failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("concurrent update did not complete after export")
	}

	snapshotStore := newSnapshotTestStore(t)
	report, err := snapshotStore.ImportSnapshot(bytes.NewReader(writer.data), SnapshotImportOptions{})
	if err != nil || report.ImportedGroups != 1 {
		t.Fatalf("could not read blocking export: err=%v report=%+v", err, report)
	}
	snapshotValue := snapshotStore.GetMetricFamiliesMap()[key].
		Metrics["consistency_gauge"].GetMetricFamily().GetMetric()[0].GetGauge().GetValue()
	if snapshotValue != 1 {
		t.Fatalf("snapshot contained concurrent update value %v, want 1", snapshotValue)
	}

	currentValue := dms.GetMetricFamiliesMap()[key].
		Metrics["consistency_gauge"].GetMetricFamily().GetMetric()[0].GetGauge().GetValue()
	if currentValue != 2 {
		t.Fatalf("store after export/update value = %v, want 2", currentValue)
	}
}

func TestSnapshotExportTenThousandGroupsWithinTimeBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping scale test in short mode")
	}

	dms := NewDiskMetricStore("", time.Hour, nil, logger)
	t.Cleanup(func() { _ = dms.Shutdown() })

	const groupCount = 10000
	for i := range groupCount {
		labels := map[string]string{
			"job":      fmt.Sprintf("job-%05d", i),
			"instance": fmt.Sprintf("instance-%05d", i),
		}
		family := snapshotGaugeFamily("scale_gauge", float64(i))
		addSnapshotTestGroup(t, dms, labels, time.Now(), map[string]*dto.MetricFamily{
			family.GetName(): family,
			pushMetricName:   newPushTimestampGauge(labels, time.Now()),
		})
	}

	snapshotPath := filepath.Join(t.TempDir(), "ten-thousand-groups.jsonl")
	start := time.Now()
	if err := dms.ExportSnapshotFile(snapshotPath); err != nil {
		t.Fatalf("export failed: %v", err)
	}
	elapsed := time.Since(start)
	t.Logf("exported %d groups in %s", groupCount, elapsed)
	if elapsed > 10*time.Second {
		t.Fatalf("export took %s, required <= 10s", elapsed)
	}

	info, err := os.Stat(snapshotPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("snapshot file size: %.2f MiB", float64(info.Size())/(1024*1024))

	target := NewDiskMetricStore("", time.Hour, nil, logger)
	t.Cleanup(func() { _ = target.Shutdown() })
	importStart := time.Now()
	report, err := target.ImportSnapshotFile(snapshotPath, SnapshotImportOptions{})
	importElapsed := time.Since(importStart)
	if err != nil {
		t.Fatalf("import failed: %v", err)
	}
	t.Logf("imported %d groups/%d families in %s, errors=%d", report.ImportedGroups, report.ImportedFamilies, importElapsed, report.SkippedLines)
	if report.ImportedGroups != groupCount || report.SkippedLines != 0 {
		t.Fatalf("unexpected scale import report: %+v", report)
	}
}

func BenchmarkSnapshotExportTenThousandGroups(b *testing.B) {
	dms := NewDiskMetricStore("", time.Hour, nil, logger)
	defer func() { _ = dms.Shutdown() }()

	const groupCount = 10000
	for i := range groupCount {
		labels := map[string]string{
			"job":      fmt.Sprintf("job-%05d", i),
			"instance": fmt.Sprintf("instance-%05d", i),
		}
		addSnapshotTestGroup(b, dms, labels, time.Now(), map[string]*dto.MetricFamily{
			"scale_gauge": snapshotGaugeFamily("scale_gauge", float64(i)),
		})
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := dms.ExportSnapshot(io.Discard); err != nil {
			b.Fatal(err)
		}
	}
}

func TestSnapshotExportMemoryFootprint(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping memory measurement in short mode")
	}

	dms := NewDiskMetricStore("", time.Hour, nil, logger)
	t.Cleanup(func() { _ = dms.Shutdown() })
	for i := range 10000 {
		labels := map[string]string{"job": fmt.Sprintf("job-%05d", i), "instance": fmt.Sprintf("instance-%05d", i)}
		addSnapshotTestGroup(t, dms, labels, time.Now(), map[string]*dto.MetricFamily{
			"scale_gauge": snapshotGaugeFamily("scale_gauge", float64(i)),
		})
	}

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	var output bytes.Buffer
	if err := dms.ExportSnapshot(&output); err != nil {
		t.Fatal(err)
	}

	runtime.GC()
	runtime.ReadMemStats(&after)
	peakHeap := after.HeapAlloc // GC after export makes this lower than peak; logged alongside Sys.
	t.Logf("export bytes=%d heap_alloc_after_gc=%d MiB sys=%d MiB", output.Len(), peakHeap/(1024*1024), after.Sys/(1024*1024))
	if after.Sys > 128<<20 {
		t.Fatalf("runtime Sys is %d MiB, exceeds 128 MiB budget", after.Sys/(1024*1024))
	}
}
