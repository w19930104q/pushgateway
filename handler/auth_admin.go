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
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/prometheus/common/promslog"
	"github.com/prometheus/common/route"

	"github.com/prometheus/pushgateway/auth"
	"github.com/prometheus/pushgateway/storage"
)

type adminActorContextKey struct{}

// AuthAdminAPI exposes account and group-ownership management endpoints.
// Every endpoint requires an authenticated administrator account.
type AuthAdminAPI struct {
	auth   *auth.Manager
	logger *slog.Logger
}

// NewAuthAdminAPI creates the authorization administration handler.
func NewAuthAdminAPI(authorizer *auth.Manager, logger *slog.Logger) *AuthAdminAPI {
	if logger == nil {
		logger = promslog.NewNopLogger()
	}
	return &AuthAdminAPI{auth: authorizer, logger: logger}
}

// Register adds the management routes to r. The routes are intended to be
// mounted below /api/v1/admin by main.
func (a *AuthAdminAPI) Register(r *route.Router) {
	if a == nil || a.auth == nil || r == nil {
		return
	}

	accountPrefixes := []string{
		"/admin/accounts",
		"/admin/users",
		"/admin/auth/accounts",
	}
	for _, prefix := range accountPrefixes {
		r.Get(prefix, a.Protect("admin/auth/list-accounts", a.listAccounts))
		r.Post(prefix, a.Protect("admin/auth/create-account", a.createAccount))
		r.Put(prefix+"/:accountID", a.Protect("admin/auth/update-account", a.updateAccount))
		r.Del(prefix+"/:accountID", a.Protect("admin/auth/delete-account", a.deleteAccount))
	}

	grantPrefixes := []string{
		"/admin/group-owners",
		"/admin/groups/owners",
		"/admin/auth/group-owners",
	}
	for _, prefix := range grantPrefixes {
		r.Get(prefix, a.Protect("admin/auth/list-group-owners", a.listGroupOwners))
		r.Put(prefix, a.Protect("admin/auth/add-group-owner", a.addGroupOwner))
		r.Post(prefix, a.Protect("admin/auth/add-group-owner", a.addGroupOwner))
		r.Del(prefix, a.Protect("admin/auth/remove-group-owner", a.removeGroupOwner))
	}
}

// Protect wraps an administration handler with administrator authentication
// and the standard request instrumentation.
func (a *AuthAdminAPI) Protect(handlerName string, h http.HandlerFunc) http.HandlerFunc {
	return InstrumentWithCounter(
		handlerName,
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			account, err := a.auth.RequireAdminRequest(r)
			if err != nil {
				rejectAuthorization(w, a.logger, r, "admin-api", err)
				return
			}
			ctx := context.WithValue(r.Context(), adminActorContextKey{}, account.ID)
			h(w, r.WithContext(ctx))
		}),
	)
}

// AdminOnly enforces administrator authentication around an existing HTTP
// handler without adding another request-instrumentation layer.
func (a *AuthAdminAPI) AdminOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := a.auth.RequireAdminRequest(r); err != nil {
			rejectAuthorization(w, a.logger, r, "admin-api", err)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func adminActor(r *http.Request) string {
	actor, _ := r.Context().Value(adminActorContextKey{}).(string)
	return actor
}

type accountRequest struct {
	ID        string `json:"id"`
	AccountID string `json:"account_id"`
	Token     string `json:"token"`
	Password  string `json:"password"`
	Admin     bool   `json:"admin"`
}

type accountUpdateRequest struct {
	Enabled  *bool  `json:"enabled"`
	Admin    *bool  `json:"admin"`
	Token    string `json:"token"`
	Password string `json:"password"`
}

type groupOwnerRequest struct {
	GroupKey      string            `json:"group_key"`
	GroupKeyCamel string            `json:"groupKey"`
	Labels        map[string]string `json:"labels"`
	AccountID     string            `json:"account_id"`
	Account       string            `json:"account"`
}

func decodeJSONBody(r *http.Request, dst any) error {
	if r.Body == nil {
		return nil
	}
	defer r.Body.Close()
	decoder := json.NewDecoder(r.Body)
	if err := decoder.Decode(dst); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func (a *AuthAdminAPI) writeError(w http.ResponseWriter, r *http.Request, err error) {
	rejectAuthorization(w, a.logger, r, "admin-api", err)
}

func (a *AuthAdminAPI) listAccounts(w http.ResponseWriter, _ *http.Request) {
	accounts := a.auth.ListAccounts()
	w.Header().Set("X-Auth-Revision", strconv.FormatUint(a.auth.Revision(), 10))
	writeJSON(w, http.StatusOK, map[string]any{
		"accounts": accounts,
		"revision": a.auth.Revision(),
	})
}

func (a *AuthAdminAPI) createAccount(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	req := accountRequest{
		ID:        query.Get("id"),
		AccountID: query.Get("account_id"),
		Token:     query.Get("token"),
		Password:  query.Get("password"),
		Admin:     query.Get("admin") == "true",
	}
	if err := decodeJSONBody(r, &req); err != nil {
		http.Error(w, "invalid JSON request body", http.StatusBadRequest)
		return
	}

	result, err := a.auth.CreateAccount(auth.CreateAccountRequest{
		ID:    firstNonEmpty(req.ID, req.AccountID),
		Token: firstNonEmpty(req.Token, req.Password),
		Admin: req.Admin,
	})
	if err != nil {
		a.writeError(w, r, err)
		return
	}

	w.Header().Set("X-Auth-Revision", strconv.FormatUint(result.Revision, 10))
	writeJSON(w, http.StatusCreated, result)
	a.logger.Info(
		"authorization account created",
		"actor", adminActor(r),
		"account_id", result.ID,
		"admin", result.Admin,
		"remote_addr", r.RemoteAddr,
		"revision", result.Revision,
	)
}

func (a *AuthAdminAPI) deleteAccount(w http.ResponseWriter, r *http.Request) {
	accountID := route.Param(r.Context(), "accountID")
	if err := a.auth.DeleteAccount(accountID); err != nil {
		a.writeError(w, r, err)
		return
	}
	w.Header().Set("X-Auth-Revision", strconv.FormatUint(a.auth.Revision(), 10))
	w.WriteHeader(http.StatusNoContent)
	a.logger.Info(
		"authorization account deleted",
		"actor", adminActor(r),
		"account_id", accountID,
		"remote_addr", r.RemoteAddr,
		"revision", a.auth.Revision(),
	)
}

func (a *AuthAdminAPI) updateAccount(w http.ResponseWriter, r *http.Request) {
	accountID := route.Param(r.Context(), "accountID")
	req := accountUpdateRequest{}
	if err := decodeJSONBody(r, &req); err != nil {
		http.Error(w, "invalid JSON request body", http.StatusBadRequest)
		return
	}

	account, err := a.auth.UpdateAccount(accountID, auth.UpdateAccountRequest{
		Enabled: req.Enabled,
		Admin:   req.Admin,
		Token:   firstNonEmpty(req.Token, req.Password),
	})
	if err != nil {
		a.writeError(w, r, err)
		return
	}
	w.Header().Set("X-Auth-Revision", strconv.FormatUint(account.Revision, 10))
	writeJSON(w, http.StatusOK, account)
	a.logger.Info(
		"authorization account updated",
		"actor", adminActor(r),
		"account_id", accountID,
		"enabled", account.Enabled,
		"admin", account.Admin,
		"remote_addr", r.RemoteAddr,
		"revision", account.Revision,
	)
}

func (a *AuthAdminAPI) listGroupOwners(w http.ResponseWriter, _ *http.Request) {
	groups := a.auth.ListGroupOwners()
	revision := a.auth.Revision()
	w.Header().Set("X-Auth-Revision", strconv.FormatUint(revision, 10))
	writeJSON(w, http.StatusOK, map[string]any{
		"groups":   groups,
		"revision": revision,
	})
}

func (a *AuthAdminAPI) groupOwnerRequest(r *http.Request) (string, string, error) {
	query := r.URL.Query()
	req := groupOwnerRequest{
		GroupKey:      query.Get("group_key"),
		GroupKeyCamel: query.Get("groupKey"),
		AccountID:     query.Get("account_id"),
		Account:       query.Get("account"),
	}
	if err := decodeJSONBody(r, &req); err != nil {
		return "", "", err
	}

	groupKey := firstNonEmpty(req.GroupKey, req.GroupKeyCamel)
	if len(req.Labels) > 0 {
		if req.Labels["job"] == "" {
			return "", "", auth.ErrInvalidRequest
		}
		groupKey = storage.GroupingKeyFor(req.Labels)
	}
	accountID := firstNonEmpty(req.AccountID, req.Account)
	return groupKey, accountID, nil
}

func (a *AuthAdminAPI) addGroupOwner(w http.ResponseWriter, r *http.Request) {
	groupKey, accountID, err := a.groupOwnerRequest(r)
	if err != nil {
		if errors.Is(err, auth.ErrInvalidRequest) {
			http.Error(w, "labels must include the job label", http.StatusBadRequest)
			return
		}
		http.Error(w, "invalid JSON request body", http.StatusBadRequest)
		return
	}

	grant, err := a.auth.AddGroupOwner(groupKey, accountID)
	if err != nil {
		a.writeError(w, r, err)
		return
	}
	w.Header().Set("X-Auth-Revision", strconv.FormatUint(grant.Revision, 10))
	writeJSON(w, http.StatusOK, grant)
	a.logger.Info(
		"group owner added",
		"actor", adminActor(r),
		"group_key", groupKey,
		"account_id", accountID,
		"remote_addr", r.RemoteAddr,
		"revision", grant.Revision,
	)
}

func (a *AuthAdminAPI) removeGroupOwner(w http.ResponseWriter, r *http.Request) {
	groupKey, accountID, err := a.groupOwnerRequest(r)
	if err != nil {
		if errors.Is(err, auth.ErrInvalidRequest) {
			http.Error(w, "labels must include the job label", http.StatusBadRequest)
			return
		}
		http.Error(w, "invalid JSON request body", http.StatusBadRequest)
		return
	}

	removed, err := a.auth.RemoveGroupOwner(groupKey, accountID)
	if err != nil {
		a.writeError(w, r, err)
		return
	}
	revision := a.auth.Revision()
	w.Header().Set("X-Auth-Revision", strconv.FormatUint(revision, 10))
	writeJSON(w, http.StatusOK, map[string]any{
		"removed":    removed,
		"group_key":  groupKey,
		"account_id": accountID,
		"revision":   revision,
	})
	a.logger.Info(
		"group owner removed",
		"actor", adminActor(r),
		"group_key", groupKey,
		"account_id", accountID,
		"removed", removed,
		"remote_addr", r.RemoteAddr,
		"revision", revision,
	)
}
