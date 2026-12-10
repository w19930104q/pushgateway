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

package auth

import (
	"fmt"
	"testing"
)

const benchmarkGroupCount = 10_000

func newBenchmarkManager(b *testing.B) (*Manager, Credential, string) {
	b.Helper()
	m := NewManager(Config{AdminID: "admin", AdminToken: "admin-token"})
	if _, err := m.CreateAccount(CreateAccountRequest{ID: "pusher", Token: "pusher-token"}); err != nil {
		b.Fatal(err)
	}
	for i := 0; i < benchmarkGroupCount; i++ {
		groupKey := fmt.Sprintf("instance\x00inst-%05d\x00job\x00bench-%05d", i, i)
		if _, err := m.AddGroupOwner(groupKey, "pusher"); err != nil {
			b.Fatal(err)
		}
	}
	groupKey := fmt.Sprintf("instance\x00inst-%05d\x00job\x00bench-%05d", benchmarkGroupCount-1, benchmarkGroupCount-1)
	return m, Credential{AccountID: "pusher", Token: "pusher-token", Scheme: "basic"}, groupKey
}

// BenchmarkAuthorizeGroup10000Groups measures the complete credential and
// group authorization path against a 10,000-group state.
func BenchmarkAuthorizeGroup10000Groups(b *testing.B) {
	m, credential, groupKey := newBenchmarkManager(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := m.AuthorizeGroup(credential, groupKey); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkDirectGroupLookup10000Groups is the map-only baseline used to see
// the fixed-cost authorization work on top of group lookup.
func BenchmarkDirectGroupLookup10000Groups(b *testing.B) {
	m, _, groupKey := newBenchmarkManager(b)
	m.mu.RLock()
	grants := m.grants
	m.mu.RUnlock()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := grants[groupKey]["pusher"]; !ok {
			b.Fatal("missing benchmark grant")
		}
	}
}
