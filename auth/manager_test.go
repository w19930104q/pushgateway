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
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) current() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(time.Second)
	return c.now
}

func newTestManager() (*Manager, *fakeClock) {
	clock := &fakeClock{now: time.Unix(1_700_000_000, 0).UTC()}
	m := NewManager(Config{
		AdminID:    "admin",
		AdminToken: "admin-secret-token",
		Now:        clock.current,
	})
	return m, clock
}

func denialStatus(t *testing.T, err error) int {
	t.Helper()
	var denial *Denial
	if !errors.As(err, &denial) {
		t.Fatalf("expected *Denial, got %T: %v", err, err)
	}
	return denial.Status
}

func TestCredentialAndGroupAuthorization(t *testing.T) {
	m, _ := newTestManager()

	alice, err := m.CreateAccount(CreateAccountRequest{ID: "alice", Token: "alice-token"})
	if err != nil {
		t.Fatal(err)
	}
	if alice.Token != "" {
		t.Fatal("explicit token must not be returned again")
	}
	bob, err := m.CreateAccount(CreateAccountRequest{ID: "bob"})
	if err != nil {
		t.Fatal(err)
	}
	if bob.Token == "" {
		t.Fatal("generated token must be returned once")
	}

	admin, err := m.Authenticate(Credential{Token: "admin-secret-token", Scheme: "bearer"})
	if err != nil {
		t.Fatalf("bootstrap admin credential failed: %v", err)
	}
	if !admin.Admin || admin.ID != "admin" {
		t.Fatalf("unexpected admin account: %+v", admin)
	}

	if _, err := m.Authenticate(Credential{}); !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("empty credential: expected ErrInvalidCredential, got %v", err)
	}
	_, err = m.AuthorizeGroup(Credential{Token: "wrong"}, "g")
	if got := denialStatus(t, err); got != 401 {
		t.Fatalf("invalid credential status: want 401, got %d", got)
	}

	groupKey := "job\x00demo\x00instance\x00alice"
	if _, err := m.AuthorizeGroup(Credential{AccountID: "alice", Token: "wrong", Scheme: "basic"}, groupKey); !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("wrong Basic password: expected invalid credential, got %v", err)
	}
	_, err = m.AuthorizeGroup(Credential{AccountID: "alice", Token: "alice-token", Scheme: "basic"}, groupKey)
	if got := denialStatus(t, err); got != 403 {
		t.Fatalf("ungranted group: want 403, got %d", got)
	}

	if _, err := m.AddGroupOwner(groupKey, "alice"); err != nil {
		t.Fatal(err)
	}
	account, err := m.AuthorizeGroup(Credential{Token: "alice-token", Scheme: "bearer"}, groupKey)
	if err != nil {
		t.Fatalf("authorized Alice push rejected: %v", err)
	}
	if account.ID != "alice" {
		t.Fatalf("unexpected authenticated account %q", account.ID)
	}

	if _, err := m.AddGroupOwner(groupKey, "bob"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.AuthorizeGroup(Credential{Token: bob.Token, Scheme: "bearer"}, groupKey); err != nil {
		t.Fatalf("second owner should be authorized: %v", err)
	}

	if removed, err := m.RemoveGroupOwner(groupKey, "alice"); err != nil || !removed {
		t.Fatalf("remove Alice grant: removed=%v err=%v", removed, err)
	}
	if _, err := m.AuthorizeGroup(Credential{AccountID: "alice", Token: "alice-token", Scheme: "basic"}, groupKey); !errors.Is(err, ErrGroupNotAuthorized) {
		t.Fatalf("Alice after removal: expected group denial, got %v", err)
	}

	if err := m.DeleteAccount("bob"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Authenticate(Credential{Token: bob.Token, Scheme: "bearer"}); !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("deleted Bob token should no longer authenticate, got %v", err)
	}
	groups := m.ListGroupOwners()
	if len(groups) != 0 {
		t.Fatalf("deleting Bob should remove his grant; remaining groups: %+v", groups)
	}
}

func TestAccountAndGrantValidation(t *testing.T) {
	m, _ := newTestManager()

	if _, err := m.CreateAccount(CreateAccountRequest{ID: "bad/account"}); denialStatus(t, err) != 400 {
		t.Fatalf("invalid account ID status: want 400, got %v", err)
	}
	if _, err := m.CreateAccount(CreateAccountRequest{ID: "alice", Token: "alice-token"}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.CreateAccount(CreateAccountRequest{ID: "alice", Token: "other-token"}); denialStatus(t, err) != 409 {
		t.Fatalf("duplicate account: want 409, got %v", err)
	}
	if _, err := m.CreateAccount(CreateAccountRequest{ID: "bob", Token: "admin-secret-token"}); denialStatus(t, err) != 409 {
		t.Fatalf("duplicate token: want 409, got %v", err)
	}
	if _, err := m.AddGroupOwner("g1", "missing"); denialStatus(t, err) != 404 {
		t.Fatalf("grant to missing account: want 404, got %v", err)
	}
	if _, err := m.AddGroupOwner("", "alice"); denialStatus(t, err) != 400 {
		t.Fatalf("empty group key: want 400, got %v", err)
	}
	if removed, err := m.RemoveGroupOwner("missing", "alice"); err != nil || removed {
		t.Fatalf("idempotent remove missing grant: removed=%v err=%v", removed, err)
	}
}

func TestDisabledAccountRejected(t *testing.T) {
	m, _ := newTestManager()
	if _, err := m.CreateAccount(CreateAccountRequest{ID: "alice", Token: "alice-token"}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.AddGroupOwner("g", "alice"); err != nil {
		t.Fatal(err)
	}
	disabled := false
	if _, err := m.UpdateAccount("alice", UpdateAccountRequest{Enabled: &disabled}); err != nil {
		t.Fatal(err)
	}
	_, err := m.AuthorizeGroup(Credential{Token: "alice-token"}, "g")
	var denial *Denial
	if !errors.As(err, &denial) || denial.Reason != ReasonAccountDisabled || denial.Status != 403 {
		t.Fatalf("expected disabled denial, got %v", err)
	}
}

func TestConcurrentChangesHaveMonotonicOrder(t *testing.T) {
	m, _ := newTestManager()
	if _, err := m.CreateAccount(CreateAccountRequest{ID: "alice", Token: "alice-token"}); err != nil {
		t.Fatal(err)
	}

	enable := true
	disable := false
	var wg sync.WaitGroup
	results := make([]Account, 2)
	errs := make([]error, 2)
	start := make(chan struct{})
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		results[0], errs[0] = m.UpdateAccount("alice", UpdateAccountRequest{Admin: &enable})
	}()
	go func() {
		defer wg.Done()
		<-start
		results[1], errs[1] = m.UpdateAccount("alice", UpdateAccountRequest{Admin: &disable})
	}()
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent update %d failed: %v", i, err)
		}
	}
	if results[0].Revision == results[1].Revision {
		t.Fatalf("concurrent changes received same revision %d", results[0].Revision)
	}
	final, ok := m.GetAccount("alice")
	if !ok {
		t.Fatal("account disappeared")
	}
	latest := results[0]
	for _, result := range results[1:] {
		if result.Revision > latest.Revision {
			latest = result
		}
	}
	if final.Revision != latest.Revision || final.Admin != latest.Admin {
		t.Fatalf("final state %+v does not match last ordered change %+v", final, latest)
	}
}

func TestConcurrentGrantChangesAreRaceFree(t *testing.T) {
	m, _ := newTestManager()
	if _, err := m.CreateAccount(CreateAccountRequest{ID: "pusher", Token: "pusher-token"}); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		groupKey := fmt.Sprintf("group-%02d", i%10)
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _ = m.AddGroupOwner(groupKey, "pusher")
		}()
		go func() {
			defer wg.Done()
			_, _ = m.RemoveGroupOwner(groupKey, "pusher")
		}()
	}
	wg.Wait()

	// The manager must remain usable and return a consistent snapshot.
	if _, err := m.AuthorizeGroup(Credential{Token: "pusher-token"}, "group-00"); err != nil {
		// The final add/remove order is not prescribed by this stress test.
		var denial *Denial
		if !errors.As(err, &denial) || denial.Reason != ReasonGroupNotAuthorized {
			t.Fatalf("unexpected authorization error after concurrent changes: %v", err)
		}
	}
}
