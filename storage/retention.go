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
	"context"
	"fmt"
	"maps"
	"sort"
	"strconv"
	"time"
)

const persistenceFormatVersion = 2

// GroupingKeyFor returns the stable internal key for a grouping label map.
func GroupingKeyFor(labels map[string]string) string {
	return groupingKeyFor(labels)
}

// ParseRetentionDuration parses a Go duration. A bare number is interpreted
// as seconds, which makes simple query parameters such as retention=30
// unambiguous in this context.
func ParseRetentionDuration(raw string) (time.Duration, error) {
	if duration, err := time.ParseDuration(raw); err == nil {
		return duration, nil
	}
	if seconds, err := strconv.ParseFloat(raw, 64); err == nil {
		return time.Duration(seconds * float64(time.Second)), nil
	}
	return 0, fmt.Errorf("invalid retention duration %q: use a Go duration such as 10s or 1h, or a number of seconds", raw)
}

// RetentionPolicy is the durable retention configuration for one grouping
// key. A positive TTL expires a group after that much time without push
// activity. A zero TTL explicitly keeps the group forever, even when the
// store-wide default retention is positive.
type RetentionPolicy struct {
	Key       string            `json:"key"`
	Labels    map[string]string `json:"labels,omitempty"`
	TTL       time.Duration     `json:"ttl"`
	UpdatedAt time.Time         `json:"updated_at"`
}

// RetentionInfo describes the effective retention and deadline for a group.
type RetentionInfo struct {
	Key          string            `json:"key"`
	Labels       map[string]string `json:"labels,omitempty"`
	Configured   bool              `json:"configured"`
	TTL          time.Duration     `json:"ttl"`
	LastActivity time.Time         `json:"last_activity"`
	ExpiresAt    time.Time         `json:"expires_at"`
}

// persistedStoreState is the on-disk format version 2. The decoder also
// accepts the original format, which was just GroupingKeyToMetricGroup.
type persistedStoreState struct {
	FormatVersion     int
	MetricGroups      GroupingKeyToMetricGroup
	RetentionPolicies map[string]RetentionPolicy
}

// DiskMetricStoreOption configures a DiskMetricStore.
type DiskMetricStoreOption func(*DiskMetricStore)

// WithDefaultRetention sets the store-wide retention used by groups without
// an explicit RetentionPolicy. A non-positive duration disables default
// expiration and preserves the historical Pushgateway behavior.
func WithDefaultRetention(retention time.Duration) DiskMetricStoreOption {
	return func(dms *DiskMetricStore) {
		dms.defaultRetention = retention
	}
}

// WithRetentionSweepInterval sets how often expired groups are removed. The
// default is one second. Expiration can also be checked directly with
// ExpireGroups.
func WithRetentionSweepInterval(interval time.Duration) DiskMetricStoreOption {
	return func(dms *DiskMetricStore) {
		dms.retentionSweepInterval = interval
	}
}

// WithRetentionSweeperDisabled prevents the background sweep from starting.
// Tests and embedders that call ExpireGroups explicitly can use this to avoid
// background timing changes.
func WithRetentionSweeperDisabled() DiskMetricStoreOption {
	return func(dms *DiskMetricStore) {
		dms.retentionSweeperEnabled = false
	}
}

// SetRetentionPolicy stores or replaces the retention policy for a grouping
// key. If Policy.Key is empty, it is derived from Policy.Labels. The policy
// remains in place after the metric group itself has been deleted or expired.
func (dms *DiskMetricStore) SetRetentionPolicy(policy RetentionPolicy) error {
	if policy.Key == "" {
		policy.Key = groupingKeyFor(policy.Labels)
	}
	if policy.Key == "" {
		return fmt.Errorf("a grouping key or grouping labels are required")
	}
	if policy.TTL < 0 {
		return fmt.Errorf("retention TTL must not be negative: %s", policy.TTL)
	}
	if policy.UpdatedAt.IsZero() {
		policy.UpdatedAt = time.Now()
	}

	dms.lock.Lock()
	if policy.Labels == nil {
		if group, ok := dms.metricGroups[policy.Key]; ok {
			policy.Labels = group.Labels
		}
	}
	dms.retentionPolicies[policy.Key] = policy
	dms.lock.Unlock()

	// Configuration changes are rare and should survive a restart even when
	// the throttled metric persistence timer has not fired yet.
	return dms.persist()
}

// SetGroupRetention sets a per-group retention duration from grouping labels.
func (dms *DiskMetricStore) SetGroupRetention(labels map[string]string, ttl time.Duration) error {
	return dms.SetRetentionPolicy(RetentionPolicy{
		Key:    groupingKeyFor(labels),
		Labels: labels,
		TTL:    ttl,
	})
}

// SetGroupRetentionByKey sets a per-group retention duration using the
// internal grouping-key encoding.
func (dms *DiskMetricStore) SetGroupRetentionByKey(key string, ttl time.Duration) error {
	return dms.SetRetentionPolicy(RetentionPolicy{Key: key, TTL: ttl})
}

// DeleteRetentionPolicy removes the explicit override for a grouping key.
// The group then uses the store-wide default retention. It does not delete
// the metric group.
func (dms *DiskMetricStore) DeleteRetentionPolicy(key string) bool {
	dms.lock.Lock()
	_, existed := dms.retentionPolicies[key]
	delete(dms.retentionPolicies, key)
	dms.lock.Unlock()

	if existed {
		_ = dms.persist()
	}
	return existed
}

// GetRetentionPolicy returns a copy of the explicit policy for key.
func (dms *DiskMetricStore) GetRetentionPolicy(key string) (RetentionPolicy, bool) {
	dms.lock.RLock()
	defer dms.lock.RUnlock()
	policy, ok := dms.retentionPolicies[key]
	if !ok {
		return RetentionPolicy{}, false
	}
	if policy.Labels != nil {
		policy.Labels = cloneStringMap(policy.Labels)
	}
	return policy, true
}

// ListRetentionPolicies returns all explicit policies sorted by grouping key.
func (dms *DiskMetricStore) ListRetentionPolicies() []RetentionPolicy {
	dms.lock.RLock()
	defer dms.lock.RUnlock()

	result := make([]RetentionPolicy, 0, len(dms.retentionPolicies))
	for _, policy := range dms.retentionPolicies {
		if policy.Labels != nil {
			policy.Labels = cloneStringMap(policy.Labels)
		}
		result = append(result, policy)
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Key < result[j].Key
	})
	return result
}

// DefaultRetention returns the store-wide default retention. A non-positive
// value means groups are retained indefinitely unless an explicit policy
// says otherwise.
func (dms *DiskMetricStore) DefaultRetention() time.Duration {
	dms.lock.RLock()
	defer dms.lock.RUnlock()
	return dms.defaultRetention
}

// EffectiveRetention returns the retention that applies to key. An explicit
// policy always wins, including a zero TTL that means "forever".
func (dms *DiskMetricStore) EffectiveRetention(key string) time.Duration {
	dms.lock.RLock()
	defer dms.lock.RUnlock()
	return dms.effectiveRetentionLocked(key)
}

func (dms *DiskMetricStore) effectiveRetentionLocked(key string) time.Duration {
	if policy, ok := dms.retentionPolicies[key]; ok {
		return policy.TTL
	}
	return dms.defaultRetention
}

// RetentionInfoForGroup returns the effective retention and expiration
// deadline for an existing group. ExpiresAt is zero when the group never
// expires or its last activity time is unavailable.
func (dms *DiskMetricStore) RetentionInfoForGroup(key string, group MetricGroup) RetentionInfo {
	dms.lock.RLock()
	policy, configured := dms.retentionPolicies[key]
	ttl := dms.effectiveRetentionLocked(key)
	dms.lock.RUnlock()

	info := RetentionInfo{
		Key:          key,
		Configured:   configured,
		TTL:          ttl,
		LastActivity: groupLastActivity(group),
		Labels:       cloneStringMap(group.Labels),
	}
	if policy.Labels != nil {
		info.Labels = cloneStringMap(policy.Labels)
	}
	if ttl > 0 && !info.LastActivity.IsZero() {
		info.ExpiresAt = info.LastActivity.Add(ttl)
	}
	return info
}

// ExpireGroups removes all groups whose last push activity is at or after
// their effective retention deadline. It returns the removed grouping keys.
// The scan is over groups rather than individual metrics; protobuf payloads
// are not decoded or copied.
func (dms *DiskMetricStore) ExpireGroups(now time.Time) []string {
	if now.IsZero() {
		now = time.Now()
	}

	candidates := make([]string, 0)
	dms.lock.RLock()
	for key, group := range dms.metricGroups {
		ttl := dms.effectiveRetentionLocked(key)
		if ttl <= 0 {
			continue
		}
		lastActivity := groupLastActivity(group)
		if lastActivity.IsZero() {
			continue
		}
		if !now.Before(lastActivity.Add(ttl)) {
			candidates = append(candidates, key)
		}
	}
	dms.lock.RUnlock()

	if len(candidates) == 0 {
		return nil
	}

	expired := make([]string, 0, len(candidates))
	dms.lock.Lock()
	for _, key := range candidates {
		group, ok := dms.metricGroups[key]
		if !ok {
			continue
		}
		ttl := dms.effectiveRetentionLocked(key)
		if ttl <= 0 {
			continue
		}
		lastActivity := groupLastActivity(group)
		if lastActivity.IsZero() || now.Before(lastActivity.Add(ttl)) {
			continue
		}
		delete(dms.metricGroups, key)
		expired = append(expired, key)
	}
	dms.lock.Unlock()

	if len(expired) > 0 {
		if dms.logger != nil {
			dms.logger.Info("expired metric groups", "count", len(expired))
		}
		dms.notifyPersistenceChanged()
	}
	return expired
}

func (dms *DiskMetricStore) runRetentionSweeper(ctx context.Context) {
	defer dms.retentionWg.Done()

	// Remove groups whose deadlines passed while the process was stopped.
	dms.ExpireGroups(time.Now())

	ticker := time.NewTicker(dms.retentionSweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			dms.ExpireGroups(time.Now())
		}
	}
}

func (dms *DiskMetricStore) notifyPersistenceChanged() {
	if dms.persistenceFile == "" || dms.persistChanged == nil {
		return
	}
	select {
	case dms.persistChanged <- struct{}{}:
	default:
	}
}

func (dms *DiskMetricStore) migrateGroupLastPush() {
	for key, group := range dms.metricGroups {
		if !group.LastPush.IsZero() {
			continue
		}
		if lastActivity := groupLastActivity(group); !lastActivity.IsZero() {
			group.LastPush = lastActivity
			dms.metricGroups[key] = group
		}
	}
}

func groupLastActivity(group MetricGroup) time.Time {
	latest := group.LastPush
	for _, metricName := range []string{pushMetricName, pushFailedMetricName} {
		timestamped, ok := group.Metrics[metricName]
		if !ok {
			continue
		}
		if timestamped.Timestamp.After(latest) {
			latest = timestamped.Timestamp
		}
		if !latest.IsZero() {
			continue
		}
		family := timestamped.GetMetricFamily()
		if family == nil || len(family.GetMetric()) == 0 {
			continue
		}
		gauge := family.GetMetric()[0].GetGauge()
		if gauge == nil || gauge.GetValue() <= 0 {
			continue
		}
		value := gauge.GetValue()
		seconds := int64(value)
		nanos := int64((value - float64(seconds)) * float64(time.Second))
		latest = time.Unix(seconds, nanos)
	}
	return latest
}

func cloneStringMap(input map[string]string) map[string]string {
	return maps.Clone(input)
}
