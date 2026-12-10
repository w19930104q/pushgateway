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

package storage

import (
	"fmt"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/pushgateway/testutil"
)

func testGroup(labels map[string]string, lastPush time.Time, metricNames ...string) MetricGroup {
	metrics := NameToTimestampedMetricFamilyMap{}
	for _, name := range metricNames {
		metrics[name] = TimestampedMetricFamily{Timestamp: lastPush}
	}
	return MetricGroup{Labels: labels, Metrics: metrics}
}

func TestListGroupsAndDeleteGroup(t *testing.T) {
	now := time.Now()
	oldTime := now.Add(-48 * time.Hour)
	recentTime := now.Add(-time.Hour)

	oldLabels := map[string]string{"job": "old-job", "instance": "old-instance"}
	recentLabels := map[string]string{"job": "recent-job"}
	dms := &DiskMetricStore{metricGroups: GroupingKeyToMetricGroup{
		groupingKeyFor(oldLabels):    testGroup(oldLabels, oldTime, "old_metric", "another_old_metric"),
		groupingKeyFor(recentLabels): testGroup(recentLabels, recentTime, "recent_metric"),
	}}

	groups := dms.ListGroups()
	if len(groups) != 2 {
		t.Fatalf("expected 2 groups, got %d", len(groups))
	}
	if groups[0].Labels["job"] != "old-job" {
		t.Fatalf("expected oldest group first, got %q", groups[0].Labels["job"])
	}
	if groups[0].MetricCount != 2 {
		t.Errorf("expected 2 metric families, got %d", groups[0].MetricCount)
	}
	if !groups[0].LastPushTime.Equal(oldTime) {
		t.Errorf("expected last push %v, got %v", oldTime, groups[0].LastPushTime)
	}
	if groups[1].Labels["job"] != "recent-job" || groups[1].MetricCount != 1 {
		t.Errorf("unexpected recent summary: %+v", groups[1])
	}

	deleted, err := dms.DeleteGroup(map[string]string{"job": "missing"})
	if err != nil {
		t.Fatal(err)
	}
	if deleted {
		t.Fatal("deleting a missing group reported success")
	}

	deleted, err = dms.DeleteGroup(oldLabels)
	if err != nil {
		t.Fatal(err)
	}
	if !deleted {
		t.Fatal("existing group was not deleted")
	}
	if _, exists := dms.metricGroups[groupingKeyFor(oldLabels)]; exists {
		t.Fatal("deleted group still present in store")
	}
	if len(dms.ListGroups()) != 1 {
		t.Fatal("expected only the recent group to remain")
	}
}

func TestCleanupStaleGroupsBoundary(t *testing.T) {
	now := time.Now()
	exactBoundary := map[string]string{"job": "exact"}
	justOverBoundary := map[string]string{"job": "over"}
	fresh := map[string]string{"job": "fresh"}

	dms := &DiskMetricStore{metricGroups: GroupingKeyToMetricGroup{
		groupingKeyFor(exactBoundary):    testGroup(exactBoundary, now.Add(-24*time.Hour), "m"),
		groupingKeyFor(justOverBoundary): testGroup(justOverBoundary, now.Add(-24*time.Hour-time.Second), "m"),
		groupingKeyFor(fresh):            testGroup(fresh, now.Add(-time.Minute), "m"),
	}}

	result, err := dms.CleanupStaleGroups(24*time.Hour, now)
	if err != nil {
		t.Fatal(err)
	}
	if result.ScannedGroups != 3 {
		t.Errorf("expected 3 scanned groups, got %d", result.ScannedGroups)
	}
	if result.DeletedCount != 1 || result.DeletedGroups[0].Labels["job"] != "over" {
		t.Fatalf("expected only the group strictly older than 24h to be deleted, got %+v", result.DeletedGroups)
	}
	if _, exists := dms.metricGroups[groupingKeyFor(exactBoundary)]; !exists {
		t.Error("group exactly at the retention boundary should be retained")
	}
	if _, exists := dms.metricGroups[groupingKeyFor(fresh)]; !exists {
		t.Error("fresh group should be retained")
	}

	if _, err := dms.CleanupStaleGroups(0, now); err == nil {
		t.Fatal("expected error for non-positive retention")
	}
}

func TestCleanupStaleGroups1000WithinFiveSeconds(t *testing.T) {
	dms := &DiskMetricStore{metricGroups: make(GroupingKeyToMetricGroup, 1000)}
	base := time.Now().Add(-30 * 24 * time.Hour)
	for i := range 1000 {
		labels := map[string]string{
			"job":      fmt.Sprintf("stale-job-%04d", i),
			"instance": fmt.Sprintf("stale-instance-%04d", i),
		}
		lastPush := base.Add(time.Duration(i) * time.Minute)
		dms.metricGroups[groupingKeyFor(labels)] = testGroup(labels, lastPush, "stale_metric")
	}

	start := time.Now()
	result, err := dms.CleanupStaleGroups(7*24*time.Hour, time.Now())
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if result.ScannedGroups != 1000 {
		t.Errorf("expected 1000 scanned groups, got %d", result.ScannedGroups)
	}
	if result.DeletedCount != 1000 {
		t.Errorf("expected 1000 deleted groups, got %d", result.DeletedCount)
	}
	if len(dms.metricGroups) != 0 {
		t.Errorf("expected empty store, got %d groups", len(dms.metricGroups))
	}
	if elapsed > 5*time.Second {
		t.Fatalf("cleanup of 1000 groups took %v, exceeding 5s", elapsed)
	}
	t.Logf("cleaned 1000 groups in %s", elapsed)
}

func TestCleanupStaleGroupsDoesNotBlockPushes(t *testing.T) {
	dms := NewDiskMetricStore("", time.Hour, nil, logger)
	defer func() {
		if err := dms.Shutdown(); err != nil {
			t.Fatal(err)
		}
	}()

	const staleGroups = 1000
	dms.lock.Lock()
	for i := range staleGroups {
		labels := map[string]string{"job": fmt.Sprintf("stale-%04d", i)}
		dms.metricGroups[groupingKeyFor(labels)] = testGroup(labels, time.Now().Add(-30*24*time.Hour), "stale_metric")
	}
	dms.lock.Unlock()

	cleanupDone := make(chan CleanupGroupsResult, 1)
	cleanupErr := make(chan error, 1)
	cleanupStart := time.Now()
	go func() {
		result, err := dms.CleanupStaleGroups(7*24*time.Hour, time.Now())
		if err != nil {
			cleanupErr <- err
			return
		}
		cleanupDone <- result
	}()

	const pushes = 100
	var wg sync.WaitGroup
	pushErrors := make(chan error, pushes)
	metric := &dto.MetricFamily{
		Name: new("concurrent_metric"),
		Type: dto.MetricType_UNTYPED.Enum(),
		Metric: []*dto.Metric{{
			Untyped: &dto.Untyped{Value: proto.Float64(1)},
		}},
	}
	for i := range pushes {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			done := make(chan error, 1)
			dms.SubmitWriteRequest(WriteRequest{
				Labels:         map[string]string{"job": fmt.Sprintf("fresh-push-%03d", i)},
				Timestamp:      time.Now(),
				MetricFamilies: testutil.MetricFamiliesMap(metric),
				Done:           done,
			})
			if err := <-done; err != nil {
				pushErrors <- err
			}
		}(i)
	}
	wg.Wait()
	close(pushErrors)
	for err := range pushErrors {
		if err != nil {
			t.Fatalf("concurrent push failed: %v", err)
		}
	}

	select {
	case err := <-cleanupErr:
		t.Fatal(err)
	case result := <-cleanupDone:
		if result.DeletedCount != staleGroups {
			t.Errorf("expected %d deleted stale groups, got %d", staleGroups, result.DeletedCount)
		}
		if elapsed := time.Since(cleanupStart); elapsed > 5*time.Second {
			t.Fatalf("concurrent cleanup took %v", elapsed)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cleanup did not finish within 5s while pushes were running")
	}

	groups := dms.ListGroups()
	if len(groups) != pushes {
		t.Fatalf("expected %d freshly pushed groups, got %d", pushes, len(groups))
	}
}
