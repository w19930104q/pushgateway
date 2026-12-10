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

package handler

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/common/route"

	"github.com/prometheus/pushgateway/auth"
	"github.com/prometheus/pushgateway/storage"
)

func authTestManager(t *testing.T) *auth.Manager {
	t.Helper()
	m := auth.NewManager(auth.Config{AdminID: "admin", AdminToken: "admin-secret"})
	if _, err := m.CreateAccount(auth.CreateAccountRequest{ID: "alice", Token: "alice-secret"}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.AddGroupOwner(storage.GroupingKeyFor(map[string]string{
		"job":      "demo",
		"instance": "alice",
	}), "alice"); err != nil {
		t.Fatal(err)
	}
	return m
}

func authorizedPushRequest(t *testing.T, authorization string, body string) *http.Request {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "http://example.org/metrics/job/demo/labels/instance/alice", strings.NewReader(body))
	req.Header.Set("Content-Type", "text/plain")
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	return req.WithContext(ctxWithParams(map[string]string{
		"job":    "demo",
		"labels": "/instance/alice",
	}, req))
}

func TestPushGroupAuthorization(t *testing.T) {
	groupKey := storage.GroupingKeyFor(map[string]string{"job": "demo", "instance": "alice"})

	t.Run("missing credential rejected and logged", func(t *testing.T) {
		mms := &MockMetricStore{}
		var logs bytes.Buffer
		testLogger := slog.New(slog.NewTextHandler(&logs, nil))
		h := Push(mms, false, false, false, testLogger, authTestManager(t))

		w := httptest.NewRecorder()
		h(w, authorizedPushRequest(t, "", "metric 1\n"))

		if w.Code != http.StatusUnauthorized {
			t.Fatalf("status: want %d, got %d, body=%s", http.StatusUnauthorized, w.Code, w.Body.String())
		}
		if len(mms.writeRequests) != 0 {
			t.Fatalf("push reached storage after rejection: %+v", mms.writeRequests)
		}
		logOutput := logs.String()
		if !strings.Contains(logOutput, auth.ReasonMissingCredential) {
			t.Fatalf("logs do not record rejection reason: %s", logOutput)
		}
	})

	t.Run("invalid credential rejected and token not logged", func(t *testing.T) {
		mms := &MockMetricStore{}
		var logs bytes.Buffer
		testLogger := slog.New(slog.NewTextHandler(&logs, nil))
		h := Push(mms, false, false, false, testLogger, authTestManager(t))

		secret := "super-secret-token-value"
		w := httptest.NewRecorder()
		h(w, authorizedPushRequest(t, "Bearer "+secret, "metric 1\n"))

		if w.Code != http.StatusUnauthorized {
			t.Fatalf("status: want %d, got %d, body=%s", http.StatusUnauthorized, w.Code, w.Body.String())
		}
		if len(mms.writeRequests) != 0 {
			t.Fatalf("invalid push reached storage: %+v", mms.writeRequests)
		}
		logOutput := logs.String()
		if !strings.Contains(logOutput, auth.ReasonInvalidCredential) {
			t.Fatalf("logs do not record invalid credential: %s", logOutput)
		}
		if strings.Contains(logOutput, secret) {
			t.Fatal("credential material was written to logs")
		}
	})

	t.Run("valid account without group grant rejected", func(t *testing.T) {
		mms := &MockMetricStore{}
		m := auth.NewManager(auth.Config{AdminID: "admin", AdminToken: "admin-secret"})
		if _, err := m.CreateAccount(auth.CreateAccountRequest{ID: "bob", Token: "bob-secret"}); err != nil {
			t.Fatal(err)
		}
		h := Push(mms, false, false, false, logger, m)

		w := httptest.NewRecorder()
		h(w, authorizedPushRequest(t, "Bearer bob-secret", "metric 1\n"))

		if w.Code != http.StatusForbidden {
			t.Fatalf("status: want %d, got %d, body=%s", http.StatusForbidden, w.Code, w.Body.String())
		}
		if len(mms.writeRequests) != 0 {
			t.Fatalf("unauthorized group push reached storage: %+v", mms.writeRequests)
		}
	})

	t.Run("authorized bearer push accepted", func(t *testing.T) {
		mms := &MockMetricStore{}
		h := Push(mms, false, false, false, logger, authTestManager(t))

		w := httptest.NewRecorder()
		h(w, authorizedPushRequest(t, "Bearer alice-secret", "metric_one 1\n"))

		if w.Code != http.StatusAccepted {
			t.Fatalf("status: want %d, got %d, body=%s", http.StatusAccepted, w.Code, w.Body.String())
		}
		if len(mms.writeRequests) != 1 {
			t.Fatalf("want one write request, got %d", len(mms.writeRequests))
		}
		req := mms.writeRequests[0]
		if req.Labels["job"] != "demo" || req.Labels["instance"] != "alice" {
			t.Fatalf("unexpected labels: %+v", req.Labels)
		}
		if storage.GroupingKeyFor(req.Labels) != groupKey {
			t.Fatalf("request key %q does not match granted key %q", storage.GroupingKeyFor(req.Labels), groupKey)
		}
		if req.MetricFamilies["metric_one"] == nil {
			t.Fatal("pushed metric family was not submitted")
		}
	})

	t.Run("authorized basic auth push accepted", func(t *testing.T) {
		mms := &MockMetricStore{}
		h := Push(mms, false, false, false, logger, authTestManager(t))
		basic := "Basic " + base64.StdEncoding.EncodeToString([]byte("alice:alice-secret"))

		w := httptest.NewRecorder()
		h(w, authorizedPushRequest(t, basic, "metric_one 2\n"))

		if w.Code != http.StatusAccepted {
			t.Fatalf("status: want %d, got %d, body=%s", http.StatusAccepted, w.Code, w.Body.String())
		}
		if len(mms.writeRequests) != 1 {
			t.Fatalf("want one write request, got %d", len(mms.writeRequests))
		}
	})
}

func TestDeleteGroupAuthorization(t *testing.T) {
	mms := &MockMetricStore{}
	h := Delete(mms, false, logger, authTestManager(t))
	req := httptest.NewRequest(http.MethodDelete, "http://example.org/metrics/job/demo/labels/instance/alice", nil)
	req = req.WithContext(ctxWithParams(map[string]string{
		"job":    "demo",
		"labels": "/instance/alice",
	}, req))

	w := httptest.NewRecorder()
	h(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous delete: want %d, got %d", http.StatusUnauthorized, w.Code)
	}
	if len(mms.writeRequests) != 0 {
		t.Fatalf("anonymous delete reached storage: %+v", mms.writeRequests)
	}

	req.Header.Set("Authorization", "Bearer alice-secret")
	w = httptest.NewRecorder()
	h(w, req)
	if w.Code != http.StatusAccepted {
		t.Fatalf("authorized delete: want %d, got %d, body=%s", http.StatusAccepted, w.Code, w.Body.String())
	}
	if len(mms.writeRequests) != 1 {
		t.Fatalf("want one delete request, got %d", len(mms.writeRequests))
	}
	if mms.writeRequests[0].MetricFamilies != nil {
		t.Fatal("delete request must not contain metric families")
	}
}

func TestAuthAdminAPI(t *testing.T) {
	authorizer := auth.NewManager(auth.Config{AdminID: "admin", AdminToken: "admin-secret"})
	api := NewAuthAdminAPI(authorizer, logger)
	r := route.New()
	api.Register(r)

	serve := func(method, target, token, body string) *httptest.ResponseRecorder {
		t.Helper()
		var reader *strings.Reader
		if body != "" {
			reader = strings.NewReader(body)
		} else {
			reader = strings.NewReader("")
		}
		req := httptest.NewRequest(method, target, reader)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		return w
	}

	w := serve(http.MethodGet, "/admin/accounts", "", "")
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("admin list without credential: want %d, got %d", http.StatusUnauthorized, w.Code)
	}

	w = serve(http.MethodGet, "/admin/accounts", "admin-secret", "")
	if w.Code != http.StatusOK {
		t.Fatalf("admin list: want 200, got %d body=%s", w.Code, w.Body.String())
	}
	var accountsResponse struct {
		Accounts []auth.Account `json:"accounts"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &accountsResponse); err != nil {
		t.Fatal(err)
	}
	if len(accountsResponse.Accounts) != 1 || accountsResponse.Accounts[0].ID != "admin" || !accountsResponse.Accounts[0].Admin {
		t.Fatalf("unexpected accounts: %+v", accountsResponse.Accounts)
	}

	w = serve(http.MethodPost, "/admin/accounts", "admin-secret", `{"id":"alice","token":"alice-secret"}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("create account: want 201, got %d body=%s", w.Code, w.Body.String())
	}
	var created auth.CreateAccountResult
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.ID != "alice" || created.Token != "" {
		t.Fatalf("unexpected create response: %+v", created)
	}

	w = serve(http.MethodPost, "/admin/accounts", "admin-secret", `{"id":"bob"}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("create generated-token account: want 201, got %d body=%s", w.Code, w.Body.String())
	}
	var bob auth.CreateAccountResult
	if err := json.Unmarshal(w.Body.Bytes(), &bob); err != nil {
		t.Fatal(err)
	}
	if bob.Token == "" {
		t.Fatal("generated token was not returned")
	}

	w = serve(http.MethodGet, "/admin/accounts", "alice-secret", "")
	if w.Code != http.StatusForbidden {
		t.Fatalf("non-admin account management: want 403, got %d", w.Code)
	}

	w = serve(http.MethodPut, "/admin/group-owners", "admin-secret", `{"group_key":"g1","account_id":"alice"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("add grant: want 200, got %d body=%s", w.Code, w.Body.String())
	}

	w = serve(http.MethodGet, "/admin/group-owners", "admin-secret", "")
	if w.Code != http.StatusOK {
		t.Fatalf("list grants: want 200, got %d body=%s", w.Code, w.Body.String())
	}
	var grantsResponse struct {
		Groups []auth.GroupOwners `json:"groups"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &grantsResponse); err != nil {
		t.Fatal(err)
	}
	if len(grantsResponse.Groups) != 1 || grantsResponse.Groups[0].GroupKey != "g1" ||
		len(grantsResponse.Groups[0].Owners) != 1 || grantsResponse.Groups[0].Owners[0] != "alice" {
		t.Fatalf("unexpected grants: %+v", grantsResponse.Groups)
	}

	w = serve(http.MethodDelete, "/admin/group-owners", "admin-secret", `{"group_key":"g1","account_id":"alice"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("remove grant: want 200, got %d body=%s", w.Code, w.Body.String())
	}
	var removal struct {
		Removed bool `json:"removed"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &removal); err != nil {
		t.Fatal(err)
	}
	if !removal.Removed {
		t.Fatal("grant removal was not reported")
	}

	w = serve(http.MethodDelete, "/admin/accounts/alice", "admin-secret", "")
	if w.Code != http.StatusNoContent {
		t.Fatalf("delete account: want 204, got %d body=%s", w.Code, w.Body.String())
	}

	w = serve(http.MethodGet, "/admin/accounts", "admin-secret", "")
	if w.Code != http.StatusOK {
		t.Fatalf("admin list after deletion: want 200, got %d", w.Code)
	}
	if strings.Contains(w.Body.String(), `"id":"alice"`) {
		t.Fatalf("deleted account still listed: %s", w.Body.String())
	}
}

func TestAuthAdminConcurrentUpdatesAreOrderedByRevision(t *testing.T) {
	authorizer := auth.NewManager(auth.Config{AdminID: "admin", AdminToken: "admin-secret"})
	if _, err := authorizer.CreateAccount(auth.CreateAccountRequest{ID: "alice", Token: "alice-secret"}); err != nil {
		t.Fatal(err)
	}

	api := NewAuthAdminAPI(authorizer, logger)
	r := route.New()
	api.Register(r)

	const requestCount = 2
	var wg sync.WaitGroup
	statuses := make([]int, requestCount)
	accounts := make([]auth.Account, requestCount)
	start := make(chan struct{})

	for i, admin := range []bool{true, false} {
		wg.Add(1)
		go func(i int, admin bool) {
			defer wg.Done()
			<-start

			body := fmt.Sprintf(`{"admin":%t}`, admin)
			req := httptest.NewRequest(http.MethodPut, "/admin/accounts/alice", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer admin-secret")
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)
			statuses[i] = w.Code
			if w.Code == http.StatusOK {
				if err := json.Unmarshal(w.Body.Bytes(), &accounts[i]); err != nil {
					t.Errorf("decode update response: %v", err)
				}
			}
		}(i, admin)
	}

	close(start)
	wg.Wait()

	for i, status := range statuses {
		if status != http.StatusOK {
			t.Fatalf("concurrent update %d returned %d", i, status)
		}
	}
	if accounts[0].Revision == accounts[1].Revision {
		t.Fatalf("concurrent updates returned same revision %d", accounts[0].Revision)
	}

	final, ok := authorizer.GetAccount("alice")
	if !ok {
		t.Fatal("account missing after concurrent updates")
	}
	latest := accounts[0]
	for _, account := range accounts[1:] {
		if account.Revision > latest.Revision {
			latest = account
		}
	}
	if final.Revision != latest.Revision || final.Admin != latest.Admin {
		t.Fatalf("final account %+v does not match last ordered response %+v", final, latest)
	}
}
