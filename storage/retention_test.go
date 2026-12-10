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
	"encoding/gob"
	"fmt"
	"os"
	"path"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"
)

func codexNewRetentionTestStore(t *testing.T, persistenceFile string, options ...DiskMetricStoreOption) *DiskMetricStore {
	t.Helper()
	allOptions := append([]DiskMetricStoreOption{
		WithRetentionSweepInterval(time.Hour),
		WithRetentionSweeperDisabled(),
	}, options...)
	dms := NewDiskMetricStore(persistenceFile, time.Hour, nil, logger, allOptions...)
	t.Cleanup(func() {
		_ = dms.Shutdown()
	})
	return dms
}

func codexPushRetentionTestGroup(t *testing.T, dms *DiskMetricStore, labels map[string]string, at time.Time) {
	t.Helper()
	mf := &dto.MetricFamily{
		Name: new("retention_test_metric"),
		Type: dto.MetricType_GAUGE.Enum(),
		Metric: []*dto.Metric{{
			Gauge: &dto.Gauge{Value: proto.Float64(1)},
		}},
	}
	done := make(chan error, 1)
	dms.SubmitWriteRequest(WriteRequest{
		Labels:         labels,
		Timestamp:      at,
		MetricFamilies: map[string]*dto.MetricFamily{"retention_test_metric": mf},
		Done:           done,
	})
	for err := range done {
		if err != nil {
			t.Fatalf("unexpected push error: %v", err)
		}
	}
}

func codexDeleteRetentionTestGroup(t *testing.T, dms *DiskMetricStore, labels map[string]string) {
	t.Helper()
	done := make(chan error, 1)
	dms.SubmitWriteRequest(WriteRequest{Labels: labels, Done: done})
	for err := range done {
		if err != nil {
			t.Fatalf("unexpected delete error: %v", err)
		}
	}
}

func TestCodexGroupRetentionOverridesDefaultAndSurvivesGroupRemoval(t *testing.T) {
	dms := codexNewRetentionTestStore(t, "", WithDefaultRetention(time.Minute))
	base := time.Now()

	shortLabels := map[string]string{"job": "short", "instance": "one"}
	longLabels := map[string]string{"job": "long", "instance": "one"}
	defaultLabels := map[string]string{"job": "default", "instance": "one"}
	foreverLabels := map[string]string{"job": "forever", "instance": "one"}

	shortKey := GroupingKeyFor(shortLabels)
	longKey := GroupingKeyFor(longLabels)
	defaultKey := GroupingKeyFor(defaultLabels)
	foreverKey := GroupingKeyFor(foreverLabels)

	codexPushRetentionTestGroup(t, dms, shortLabels, base)
	codexPushRetentionTestGroup(t, dms, longLabels, base)
	codexPushRetentionTestGroup(t, dms, defaultLabels, base)
	codexPushRetentionTestGroup(t, dms, foreverLabels, base)

	if err := dms.SetGroupRetention(shortLabels, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := dms.SetGroupRetention(longLabels, time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := dms.SetGroupRetention(foreverLabels, 0); err != nil {
		t.Fatal(err)
	}

	expired := dms.ExpireGroups(base.Add(200 * time.Millisecond))
	if len(expired) != 1 || expired[0] != shortKey {
		t.Fatalf("expected only %q to expire, got %v", shortKey, expired)
	}
	if _, ok := dms.metricGroups[shortKey]; ok {
		t.Fatal("short group was not removed")
	}

	policy, ok := dms.GetRetentionPolicy(shortKey)
	if !ok {
		t.Fatal("retention policy was removed together with the expired group")
	}
	if policy.TTL != 50*time.Millisecond {
		t.Fatalf("unexpected short TTL: %s", policy.TTL)
	}

	for key, shouldExist := range map[string]bool{
		longKey:    true,
		defaultKey: true,
		foreverKey: true,
		shortKey:   false,
	} {
		if _, exists := dms.metricGroups[key]; exists != shouldExist {
			t.Fatalf("group %q existence = %v, want %v", key, exists, shouldExist)
		}
	}

	// An explicit zero TTL overrides a positive global default. At two
	// minutes the one-minute default group expires, while the one-hour and
	// forever groups remain.
	if ttl := dms.EffectiveRetention(foreverKey); ttl != 0 {
		t.Fatalf("forever group effective TTL = %s, want 0", ttl)
	}
	expired = dms.ExpireGroups(base.Add(2 * time.Minute))
	if len(expired) != 1 || expired[0] != defaultKey {
		t.Fatalf("expected default group %q to expire, got %v", defaultKey, expired)
	}
	if _, ok := dms.metricGroups[defaultKey]; ok {
		t.Fatal("default-retention group was not removed")
	}
	if _, ok := dms.metricGroups[foreverKey]; !ok {
		t.Fatal("explicitly forever group was removed")
	}
	if _, ok := dms.metricGroups[longKey]; !ok {
		t.Fatal("one-hour group was removed before its deadline")
	}

	// A manual DELETE removes data but keeps the configuration.
	codexDeleteRetentionTestGroup(t, dms, longLabels)
	if _, ok := dms.metricGroups[longKey]; ok {
		t.Fatal("long group was not deleted")
	}
	if _, ok := dms.GetRetentionPolicy(longKey); !ok {
		t.Fatal("retention policy was removed by explicit DELETE")
	}

	// Repushing the same grouping key restores the group with its policy.
	repushAt := base.Add(time.Second)
	codexPushRetentionTestGroup(t, dms, shortLabels, repushAt)
	group, ok := dms.metricGroups[shortKey]
	if !ok {
		t.Fatal("repushed short group was not restored")
	}
	info := dms.RetentionInfoForGroup(shortKey, group)
	if !info.Configured || info.TTL != 50*time.Millisecond {
		t.Fatalf("restored group did not recover policy: %+v", info)
	}
	if got, want := info.ExpiresAt, repushAt.Add(50*time.Millisecond); !got.Equal(want) {
		t.Fatalf("expires at = %v, want %v", got, want)
	}

	expired = dms.ExpireGroups(repushAt.Add(100 * time.Millisecond))
	if len(expired) != 1 || expired[0] != shortKey {
		t.Fatalf("expected repushed short group to expire again, got %v", expired)
	}
	if _, ok := dms.GetRetentionPolicy(shortKey); !ok {
		t.Fatal("policy did not survive the second expiration")
	}
}

func TestCodexRetentionPoliciesPersistAcrossRestart(t *testing.T) {
	tempDir := t.TempDir()
	persistenceFile := path.Join(tempDir, "metrics.gob")
	labels := map[string]string{"job": "persistent", "instance": "one"}
	key := GroupingKeyFor(labels)

	first := NewDiskMetricStore(persistenceFile, time.Hour, nil, logger,
		WithRetentionSweepInterval(time.Hour),
	)
	codexPushRetentionTestGroup(t, first, labels, time.Now())
	if err := first.SetGroupRetention(labels, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	codexDeleteRetentionTestGroup(t, first, labels)
	if err := first.Shutdown(); err != nil {
		t.Fatal(err)
	}

	second := NewDiskMetricStore(persistenceFile, time.Hour, nil, logger,
		WithRetentionSweepInterval(time.Hour),
	)
	t.Cleanup(func() { _ = second.Shutdown() })

	policy, ok := second.GetRetentionPolicy(key)
	if !ok {
		t.Fatal("retention policy was not restored from persistence")
	}
	if policy.TTL != 2*time.Second {
		t.Fatalf("restored TTL = %s, want 2s", policy.TTL)
	}
	if _, ok := second.metricGroups[key]; ok {
		t.Fatal("deleted group should remain absent after restart")
	}

	codexPushRetentionTestGroup(t, second, labels, time.Now())
	group := second.metricGroups[key]
	info := second.RetentionInfoForGroup(key, group)
	if info.TTL != 2*time.Second || !info.Configured {
		t.Fatalf("repushed group did not use persisted policy: %+v", info)
	}
	if group.LastPush.IsZero() {
		t.Fatal("restored/repushed group lacks last-push timestamp")
	}
}

func TestCodexRestoreLegacyMetricGroupFile(t *testing.T) {
	persistenceFile := path.Join(t.TempDir(), "legacy.gob")
	labels := map[string]string{"job": "legacy", "instance": "one"}
	key := GroupingKeyFor(labels)
	lastPush := time.Unix(1700000000, 0).UTC()
	pushMF := newPushTimestampGauge(labels, lastPush)
	legacy := GroupingKeyToMetricGroup{
		key: {
			Labels: labels,
			Metrics: NameToTimestampedMetricFamilyMap{
				pushMetricName: {
					Timestamp:            lastPush,
					GobbableMetricFamily: (*GobbableMetricFamily)(pushMF),
				},
			},
		},
	}
	f, err := os.Create(persistenceFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := gob.NewEncoder(f).Encode(legacy); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	dms := codexNewRetentionTestStore(t, persistenceFile)
	group, ok := dms.metricGroups[key]
	if !ok {
		t.Fatal("legacy metric groups were not restored")
	}
	if !group.LastPush.Equal(lastPush) {
		t.Fatalf("migrated LastPush = %v, want %v", group.LastPush, lastPush)
	}
}

func TestCodexExpireGroups100kWithinOneSecond(t *testing.T) {
	dms := codexNewRetentionTestStore(t, "", WithDefaultRetention(time.Second))
	const groupCount = 100_000
	now := time.Now()

	dms.lock.Lock()
	for i := range groupCount {
		labels := map[string]string{
			"job":      fmt.Sprintf("job-%06d", i),
			"instance": fmt.Sprintf("instance-%06d", i),
		}
		key := GroupingKeyFor(labels)
		dms.metricGroups[key] = MetricGroup{
			Labels:   labels,
			LastPush: now.Add(-time.Hour),
			Metrics:  NameToTimestampedMetricFamilyMap{},
		}
	}
	dms.lock.Unlock()

	start := time.Now()
	expired := dms.ExpireGroups(now)
	elapsed := time.Since(start)
	if len(expired) != groupCount {
		t.Fatalf("expired %d groups, want %d", len(expired), groupCount)
	}
	if elapsed > time.Second {
		t.Fatalf("expiration check for %d groups took %s, exceeds 1s limit", groupCount, elapsed)
	}
	t.Logf("expired %d groups in %s", groupCount, elapsed)
}

func BenchmarkCodexExpireGroups100k(b *testing.B) {
	dms := NewDiskMetricStore("", time.Hour, nil, logger,
		WithDefaultRetention(time.Hour),
		WithRetentionSweepInterval(time.Hour),
	)
	b.Cleanup(func() { _ = dms.Shutdown() })

	const groupCount = 100_000
	now := time.Now()
	dms.lock.Lock()
	for i := range groupCount {
		labels := map[string]string{"job": fmt.Sprintf("job-%06d", i)}
		key := GroupingKeyFor(labels)
		dms.metricGroups[key] = MetricGroup{
			Labels:   labels,
			LastPush: now,
			Metrics:  NameToTimestampedMetricFamilyMap{},
		}
	}
	dms.lock.Unlock()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if expired := dms.ExpireGroups(now); len(expired) != 0 {
			b.Fatalf("unexpected expiration: %d groups", len(expired))
		}
	}
}
