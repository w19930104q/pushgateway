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

package main

import "testing"

func TestRedactSensitiveFlags(t *testing.T) {
	flags := map[string]string{
		"auth.admin-token":   "super-secret-token",
		"auth.admin-account": "admin",
		"web.listen-address": ":9091",
	}

	redactSensitiveFlags(flags)

	if got := flags["auth.admin-token"]; got != "***redacted***" {
		t.Fatalf("sensitive flag = %q, want redacted value", got)
	}
	if got := flags["auth.admin-account"]; got != "admin" {
		t.Fatalf("non-secret account flag changed to %q", got)
	}
	if got := flags["web.listen-address"]; got != ":9091" {
		t.Fatalf("listen address flag changed to %q", got)
	}
}
