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
	"errors"
	"sort"
	"time"
)

var errInvalidRetention = errors.New("retention period must be greater than zero")

// ListGroups implements the MetricStore interface.
func (dms *DiskMetricStore) ListGroups() []GroupSummary {
	dms.lock.RLock()
	defer dms.lock.RUnlock()

	groups := make([]GroupSummary, 0, len(dms.metricGroups))
	for key, group := range dms.metricGroups {
		groups = append(groups, newGroupSummary(key, group))
	}
	sort.Slice(groups, func(i, j int) bool {
		if groups[i].LastPushTime.Equal(groups[j].LastPushTime) {
			return groups[i].Key < groups[j].Key
		}
		return groups[i].LastPushTime.Before(groups[j].LastPushTime)
	})
	return groups
}

// DeleteGroup implements the MetricStore interface. The deletion is applied
// directly to the current state so that subsequent scrapes no longer include
// the group's metrics.
func (dms *DiskMetricStore) DeleteGroup(labels map[string]string) (bool, error) {
	if len(labels) == 0 {
		return false, errors.New("group labels are required")
	}
	return dms.DeleteGroupByKey(groupingKeyFor(labels))
}

// DeleteGroupByKey implements the MetricStore interface.
func (dms *DiskMetricStore) DeleteGroupByKey(key string) (bool, error) {
	if key == "" {
		return false, errors.New("group key is required")
	}
	dms.lock.Lock()
	_, exists := dms.metricGroups[key]
	if exists {
		delete(dms.metricGroups, key)
	}
	dms.lock.Unlock()

	if exists {
		dms.requestPersistence()
	}
	return exists, nil
}

// CleanupStaleGroups implements the MetricStore interface. It performs the
// scan and deletion in one locked critical section, so a 1000-group cleanup
// does not issue one storage operation or HTTP request per group.
func (dms *DiskMetricStore) CleanupStaleGroups(olderThan time.Duration, now time.Time) (CleanupGroupsResult, error) {
	if olderThan <= 0 {
		return CleanupGroupsResult{}, errInvalidRetention
	}
	if now.IsZero() {
		now = time.Now()
	}
	cutoff := now.Add(-olderThan)

	dms.lock.Lock()
	result := CleanupGroupsResult{
		Cutoff:        cutoff,
		ScannedGroups: len(dms.metricGroups),
		DeletedGroups: make([]GroupSummary, 0),
	}
	for key, group := range dms.metricGroups {
		lastPush := lastGroupUpdateTime(group)
		if !lastPush.Before(cutoff) {
			continue
		}
		result.DeletedGroups = append(result.DeletedGroups, newGroupSummary(key, group))
		delete(dms.metricGroups, key)
	}
	dms.lock.Unlock()

	result.DeletedCount = len(result.DeletedGroups)
	sort.Slice(result.DeletedGroups, func(i, j int) bool {
		if result.DeletedGroups[i].LastPushTime.Equal(result.DeletedGroups[j].LastPushTime) {
			return result.DeletedGroups[i].Key < result.DeletedGroups[j].Key
		}
		return result.DeletedGroups[i].LastPushTime.Before(result.DeletedGroups[j].LastPushTime)
	})
	if result.DeletedCount > 0 {
		dms.requestPersistence()
	}
	return result, nil
}

func newGroupSummary(key string, group MetricGroup) GroupSummary {
	labels := make(map[string]string, len(group.Labels))
	for name, value := range group.Labels {
		labels[name] = value
	}
	return GroupSummary{
		Key:                key,
		Labels:             labels,
		MetricCount:        len(group.Metrics),
		LastPushTime:       lastGroupUpdateTime(group),
		LastPushSuccessful: group.LastPushSuccess(),
	}
}

// lastGroupUpdateTime returns the newest request timestamp recorded for any
// metric family in the group. Every successful push updates all families
// included in that request and the group's push timestamp; untouched families
// retain their older timestamps.
func lastGroupUpdateTime(group MetricGroup) time.Time {
	var last time.Time
	for _, metric := range group.Metrics {
		if metric.Timestamp.After(last) {
			last = metric.Timestamp
		}
	}
	return last
}

// requestPersistence schedules the usual debounced persistence after a
// management mutation performed outside the write-request loop. A full
// shutdown still persists the final state synchronously.
func (dms *DiskMetricStore) requestPersistence() {
	if dms.persistenceFile == "" || dms.persistNotify == nil {
		return
	}
	select {
	case dms.persistNotify <- struct{}{}:
	default:
	}
}
