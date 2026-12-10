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

// Package auth implements account credentials and group-level write
// authorization for the Pushgateway.
package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

// Rejection reasons are stable values used in logs and metrics.
const (
	ReasonMissingCredential   = "missing_credential"
	ReasonInvalidCredential   = "invalid_credential"
	ReasonAccountDisabled     = "account_disabled"
	ReasonGroupNotAuthorized  = "group_not_authorized"
	ReasonAdminRequired       = "admin_required"
	ReasonAccountExists       = "account_exists"
	ReasonAccountNotFound     = "account_not_found"
	ReasonGrantNotFound       = "group_owner_not_found"
	ReasonInvalidRequest      = "invalid_request"
	ReasonTokenAlreadyInUse   = "token_already_in_use"
	ReasonAuthorizationDenied = "authorization_denied"
)

var (
	ErrMissingCredential  = errors.New("missing authentication credential")
	ErrInvalidCredential  = errors.New("invalid authentication credential")
	ErrAccountDisabled    = errors.New("account is disabled")
	ErrGroupNotAuthorized = errors.New("account is not authorized for this group")
	ErrAdminRequired      = errors.New("administrator credential is required")
	ErrAccountExists      = errors.New("account already exists")
	ErrAccountNotFound    = errors.New("account not found")
	ErrGrantNotFound      = errors.New("group ownership grant not found")
	ErrInvalidRequest     = errors.New("invalid authorization request")
	ErrTokenAlreadyInUse  = errors.New("credential token is already in use")
)

var accountIDPattern = regexp.MustCompile(`^[A-Za-z0-9_.@:-]{1,128}$`)

// Denial describes an authorization failure and the HTTP status that should
// be returned to the caller.
type Denial struct {
	Reason    string
	Status    int
	AccountID string
	Err       error
}

func (d *Denial) Error() string {
	if d.Err != nil {
		return d.Err.Error()
	}
	return d.Reason
}

// Unwrap allows errors.Is and errors.As to inspect the underlying sentinel.
func (d *Denial) Unwrap() error { return d.Err }

func denial(reason string, status int, err error) *Denial {
	return &Denial{Reason: reason, Status: status, Err: err}
}

// Account is the externally visible account state. Token material is never
// included.
type Account struct {
	ID        string    `json:"id"`
	Admin     bool      `json:"admin"`
	Enabled   bool      `json:"enabled"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
	Revision  uint64    `json:"revision"`
}

type accountRecord struct {
	Account
	tokenHash string
}

// Grant records that an account may write to one canonical grouping key.
type Grant struct {
	GroupKey  string    `json:"group_key"`
	AccountID string    `json:"account_id"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
	Revision  uint64    `json:"revision"`
}

// GroupOwners is the list of authorized accounts for one group key.
type GroupOwners struct {
	GroupKey string   `json:"group_key"`
	Owners   []string `json:"owners"`
}

// Config configures a Manager.
type Config struct {
	AdminID    string
	AdminToken string
	Now        func() time.Time
}

// CreateAccountRequest creates an account. An empty Token causes a strong
// random token to be generated and returned once in CreateAccountResult.
type CreateAccountRequest struct {
	ID    string `json:"id"`
	Token string `json:"token,omitempty"`
	Admin bool   `json:"admin,omitempty"`
}

// CreateAccountResult contains the account and, when a token was generated,
// the only plaintext copy of that token.
type CreateAccountResult struct {
	Account
	Token string `json:"token,omitempty"`
}

// UpdateAccountRequest changes optional account fields. Nil pointers leave
// the corresponding field unchanged. A non-empty Token rotates the credential.
type UpdateAccountRequest struct {
	Enabled *bool
	Admin   *bool
	Token   string
}

// Manager owns accounts, credential hashes, and group-to-account grants.
//
// All mutations hold the write lock and receive a monotonically increasing
// revision. Push authorization takes the read lock and performs only map
// lookups plus a fixed-length hash comparison. The maps are indexed by the
// canonical grouping key, so checking a group is O(1) regardless of the
// total number of groups.
type Manager struct {
	mu            sync.RWMutex
	now           func() time.Time
	revision      uint64
	accounts      map[string]*accountRecord
	tokenIndex    map[string]string
	grants        map[string]map[string]Grant
	accountGroups map[string]map[string]struct{}
}

// NewManager creates an empty authorization manager and optionally installs
// the bootstrap administrator.
func NewManager(cfg Config) *Manager {
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	m := &Manager{
		now:           now,
		accounts:      make(map[string]*accountRecord),
		tokenIndex:    make(map[string]string),
		grants:        make(map[string]map[string]Grant),
		accountGroups: make(map[string]map[string]struct{}),
	}
	adminID := strings.TrimSpace(cfg.AdminID)
	if adminID != "" && cfg.AdminToken != "" {
		nowTime := now()
		m.revision = 1
		m.accounts[adminID] = &accountRecord{
			Account: Account{
				ID:        adminID,
				Admin:     true,
				Enabled:   true,
				CreatedAt: nowTime,
				UpdatedAt: nowTime,
				Revision:  m.revision,
			},
			tokenHash: HashToken(cfg.AdminToken),
		}
		m.tokenIndex[HashToken(cfg.AdminToken)] = adminID
	}
	return m
}

// GenerateToken returns a high-entropy opaque bearer token.
func GenerateToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate authorization token: %w", err)
	}
	return "pgw_" + base64.RawURLEncoding.EncodeToString(b), nil
}

// HashToken returns the non-reversible lookup key for a credential token.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func normalizeAccountID(id string) (string, error) {
	id = strings.TrimSpace(id)
	if !accountIDPattern.MatchString(id) {
		return "", &Denial{
			Reason: ReasonInvalidRequest,
			Status: http.StatusBadRequest,
			Err:    fmt.Errorf("%w: account ID must be 1-128 characters from [A-Za-z0-9_.@:-]", ErrInvalidRequest),
		}
	}
	return id, nil
}

func validateGroupKey(groupKey string) error {
	if groupKey == "" {
		return &Denial{
			Reason: ReasonInvalidRequest,
			Status: http.StatusBadRequest,
			Err:    fmt.Errorf("%w: group_key is required", ErrInvalidRequest),
		}
	}
	return nil
}

func (m *Manager) nextRevisionLocked() uint64 {
	m.revision++
	return m.revision
}

// Revision returns the latest serialized authorization-state revision.
func (m *Manager) Revision() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.revision
}

// CreateAccount creates an account. It is safe for concurrent use.
func (m *Manager) CreateAccount(req CreateAccountRequest) (CreateAccountResult, error) {
	id, err := normalizeAccountID(req.ID)
	if err != nil {
		return CreateAccountResult{}, err
	}
	token := req.Token
	generated := false
	if token == "" {
		token, err = GenerateToken()
		if err != nil {
			return CreateAccountResult{}, err
		}
		generated = true
	}
	tokenHash := HashToken(token)

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.accounts[id]; ok {
		return CreateAccountResult{}, &Denial{
			Reason:    ReasonAccountExists,
			Status:    http.StatusConflict,
			AccountID: id,
			Err:       fmt.Errorf("%w: %s", ErrAccountExists, id),
		}
	}
	if ownerID, ok := m.tokenIndex[tokenHash]; ok && ownerID != id {
		return CreateAccountResult{}, &Denial{
			Reason: ReasonTokenAlreadyInUse,
			Status: http.StatusConflict,
			Err:    fmt.Errorf("%w", ErrTokenAlreadyInUse),
		}
	}
	nowTime := m.now()
	revision := m.nextRevisionLocked()
	account := Account{
		ID:        id,
		Admin:     req.Admin,
		Enabled:   true,
		CreatedAt: nowTime,
		UpdatedAt: nowTime,
		Revision:  revision,
	}
	m.accounts[id] = &accountRecord{Account: account, tokenHash: tokenHash}
	m.tokenIndex[tokenHash] = id

	result := CreateAccountResult{Account: account}
	if generated {
		result.Token = token
	}
	return result, nil
}

// DeleteAccount removes an account and every group grant it owns.
func (m *Manager) DeleteAccount(id string) error {
	id, err := normalizeAccountID(id)
	if err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	record, ok := m.accounts[id]
	if !ok {
		return &Denial{
			Reason:    ReasonAccountNotFound,
			Status:    http.StatusNotFound,
			AccountID: id,
			Err:       fmt.Errorf("%w: %s", ErrAccountNotFound, id),
		}
	}
	delete(m.accounts, id)
	delete(m.tokenIndex, record.tokenHash)

	for groupKey := range m.accountGroups[id] {
		if owners, ok := m.grants[groupKey]; ok {
			delete(owners, id)
			if len(owners) == 0 {
				delete(m.grants, groupKey)
			}
		}
	}
	delete(m.accountGroups, id)
	m.nextRevisionLocked()
	return nil
}

// ListAccounts returns all accounts sorted by ID.
func (m *Manager) ListAccounts() []Account {
	m.mu.RLock()
	defer m.mu.RUnlock()

	result := make([]Account, 0, len(m.accounts))
	for _, record := range m.accounts {
		result = append(result, record.Account)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// GetAccount returns one account view.
func (m *Manager) GetAccount(id string) (Account, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	record, ok := m.accounts[id]
	if !ok {
		return Account{}, false
	}
	return record.Account, true
}

// UpdateAccount applies an account update and returns the updated account.
// Every applied update receives a new monotonic revision, making the
// serialization order of concurrent changes observable.
func (m *Manager) UpdateAccount(id string, req UpdateAccountRequest) (Account, error) {
	id, err := normalizeAccountID(id)
	if err != nil {
		return Account{}, err
	}

	newTokenHash := ""
	if req.Token != "" {
		newTokenHash = HashToken(req.Token)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	record, ok := m.accounts[id]
	if !ok {
		return Account{}, &Denial{
			Reason:    ReasonAccountNotFound,
			Status:    http.StatusNotFound,
			AccountID: id,
			Err:       fmt.Errorf("%w: %s", ErrAccountNotFound, id),
		}
	}
	if newTokenHash != "" {
		if ownerID, exists := m.tokenIndex[newTokenHash]; exists && ownerID != id {
			return Account{}, &Denial{
				Reason: ReasonTokenAlreadyInUse,
				Status: http.StatusConflict,
				Err:    fmt.Errorf("%w", ErrTokenAlreadyInUse),
			}
		}
		delete(m.tokenIndex, record.tokenHash)
		record.tokenHash = newTokenHash
		m.tokenIndex[newTokenHash] = id
	}
	if req.Enabled != nil {
		record.Enabled = *req.Enabled
	}
	if req.Admin != nil {
		record.Admin = *req.Admin
	}
	record.UpdatedAt = m.now()
	record.Revision = m.nextRevisionLocked()
	return record.Account, nil
}

// AddGroupOwner grants an account write access to a canonical group key.
// Adding an existing grant is idempotent and does not create a new revision.
func (m *Manager) AddGroupOwner(groupKey, accountID string) (Grant, error) {
	if err := validateGroupKey(groupKey); err != nil {
		return Grant{}, err
	}
	id, err := normalizeAccountID(accountID)
	if err != nil {
		return Grant{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.accounts[id]; !ok {
		return Grant{}, &Denial{
			Reason:    ReasonAccountNotFound,
			Status:    http.StatusNotFound,
			AccountID: id,
			Err:       fmt.Errorf("%w: %s", ErrAccountNotFound, id),
		}
	}
	if m.grants[groupKey] == nil {
		m.grants[groupKey] = make(map[string]Grant)
	}
	if m.accountGroups[id] == nil {
		m.accountGroups[id] = make(map[string]struct{})
	}
	if grant, ok := m.grants[groupKey][id]; ok {
		return grant, nil
	}

	nowTime := m.now()
	grant := Grant{
		GroupKey:  groupKey,
		AccountID: id,
		CreatedAt: nowTime,
		UpdatedAt: nowTime,
		Revision:  m.nextRevisionLocked(),
	}
	m.grants[groupKey][id] = grant
	m.accountGroups[id][groupKey] = struct{}{}
	return grant, nil
}

// RemoveGroupOwner removes a group grant. It returns false when the grant did
// not exist, making deletion idempotent.
func (m *Manager) RemoveGroupOwner(groupKey, accountID string) (bool, error) {
	if err := validateGroupKey(groupKey); err != nil {
		return false, err
	}
	id, err := normalizeAccountID(accountID)
	if err != nil {
		return false, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	owners, ok := m.grants[groupKey]
	if !ok {
		return false, nil
	}
	if _, ok := owners[id]; !ok {
		return false, nil
	}
	delete(owners, id)
	if len(owners) == 0 {
		delete(m.grants, groupKey)
	}
	if groups, ok := m.accountGroups[id]; ok {
		delete(groups, groupKey)
		if len(groups) == 0 {
			delete(m.accountGroups, id)
		}
	}
	m.nextRevisionLocked()
	return true, nil
}

// ListGroupOwners returns all group grants sorted by group key and account ID.
func (m *Manager) ListGroupOwners() []GroupOwners {
	m.mu.RLock()
	defer m.mu.RUnlock()

	groupKeys := make([]string, 0, len(m.grants))
	for groupKey := range m.grants {
		groupKeys = append(groupKeys, groupKey)
	}
	sort.Strings(groupKeys)

	result := make([]GroupOwners, 0, len(groupKeys))
	for _, groupKey := range groupKeys {
		owners := make([]string, 0, len(m.grants[groupKey]))
		for accountID := range m.grants[groupKey] {
			owners = append(owners, accountID)
		}
		sort.Strings(owners)
		result = append(result, GroupOwners{GroupKey: groupKey, Owners: owners})
	}
	return result
}

// GroupOwners returns the authorized accounts for one group key.
func (m *Manager) GroupOwners(groupKey string) ([]string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	owners, ok := m.grants[groupKey]
	if !ok {
		return nil, false
	}
	result := make([]string, 0, len(owners))
	for accountID := range owners {
		result = append(result, accountID)
	}
	sort.Strings(result)
	return result, true
}

// Credential is the identity material extracted from an HTTP request.
type Credential struct {
	AccountID string
	Token     string
	Scheme    string
}

// CredentialFromRequest extracts a Bearer token, an X-Auth-Token value, or
// HTTP Basic credentials where the username is the account ID and the
// password is the account token.
func CredentialFromRequest(r *http.Request) (Credential, error) {
	if r == nil {
		return Credential{}, denial(ReasonInvalidCredential, http.StatusUnauthorized, ErrInvalidCredential)
	}

	if authorization := r.Header.Get("Authorization"); authorization != "" {
		scheme, value, found := strings.Cut(authorization, " ")
		if !found || strings.TrimSpace(value) == "" {
			return Credential{}, denial(ReasonInvalidCredential, http.StatusUnauthorized,
				fmt.Errorf("%w: malformed Authorization header", ErrInvalidCredential))
		}
		switch strings.ToLower(strings.TrimSpace(scheme)) {
		case "bearer":
			token := strings.TrimSpace(value)
			if token == "" {
				return Credential{}, denial(ReasonInvalidCredential, http.StatusUnauthorized, ErrInvalidCredential)
			}
			return Credential{Token: token, Scheme: "bearer"}, nil
		case "basic":
			raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(value))
			if err != nil {
				return Credential{}, denial(ReasonInvalidCredential, http.StatusUnauthorized,
					fmt.Errorf("%w: invalid Basic authentication encoding: %v", ErrInvalidCredential, err))
			}
			accountID, token, found := strings.Cut(string(raw), ":")
			if !found || accountID == "" || token == "" {
				return Credential{}, denial(ReasonInvalidCredential, http.StatusUnauthorized,
					fmt.Errorf("%w: Basic credentials must contain account ID and token", ErrInvalidCredential))
			}
			return Credential{AccountID: accountID, Token: token, Scheme: "basic"}, nil
		default:
			return Credential{}, denial(ReasonInvalidCredential, http.StatusUnauthorized,
				fmt.Errorf("%w: unsupported authentication scheme %q", ErrInvalidCredential, scheme))
		}
	}

	if token := strings.TrimSpace(r.Header.Get("X-Auth-Token")); token != "" {
		return Credential{Token: token, Scheme: "x-auth-token"}, nil
	}

	return Credential{}, denial(ReasonMissingCredential, http.StatusUnauthorized, ErrMissingCredential)
}

func (m *Manager) authenticateLocked(credential Credential) (Account, error) {
	if credential.Token == "" {
		return Account{}, denial(ReasonInvalidCredential, http.StatusUnauthorized, ErrInvalidCredential)
	}

	accountID := credential.AccountID
	if accountID == "" {
		var ok bool
		accountID, ok = m.tokenIndex[HashToken(credential.Token)]
		if !ok {
			return Account{}, denial(ReasonInvalidCredential, http.StatusUnauthorized, ErrInvalidCredential)
		}
	}

	record, ok := m.accounts[accountID]
	if !ok {
		return Account{}, denial(ReasonInvalidCredential, http.StatusUnauthorized, ErrInvalidCredential)
	}

	providedHash := HashToken(credential.Token)
	if subtle.ConstantTimeCompare([]byte(providedHash), []byte(record.tokenHash)) != 1 {
		return Account{}, &Denial{
			Reason:    ReasonInvalidCredential,
			Status:    http.StatusUnauthorized,
			AccountID: accountID,
			Err:       ErrInvalidCredential,
		}
	}
	if !record.Enabled {
		return Account{}, &Denial{
			Reason:    ReasonAccountDisabled,
			Status:    http.StatusForbidden,
			AccountID: accountID,
			Err:       ErrAccountDisabled,
		}
	}
	return record.Account, nil
}

// Authenticate verifies a credential without checking a group grant.
func (m *Manager) Authenticate(credential Credential) (Account, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.authenticateLocked(credential)
}

// AuthorizeGroup verifies the credential and the group grant in one read
// lock hold, giving the push path a single consistent authorization snapshot.
func (m *Manager) AuthorizeGroup(credential Credential, groupKey string) (Account, error) {
	if err := validateGroupKey(groupKey); err != nil {
		return Account{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	account, err := m.authenticateLocked(credential)
	if err != nil {
		return Account{}, err
	}
	if _, ok := m.grants[groupKey][account.ID]; !ok {
		return Account{}, &Denial{
			Reason:    ReasonGroupNotAuthorized,
			Status:    http.StatusForbidden,
			AccountID: account.ID,
			Err:       fmt.Errorf("%w: account %q cannot write group %q", ErrGroupNotAuthorized, account.ID, groupKey),
		}
	}
	return account, nil
}

// AuthorizeRequest extracts credentials from an HTTP request and authorizes
// access to groupKey.
func (m *Manager) AuthorizeRequest(r *http.Request, groupKey string) (Account, error) {
	credential, err := CredentialFromRequest(r)
	if err != nil {
		return Account{}, err
	}
	return m.AuthorizeGroup(credential, groupKey)
}

// RequireAdminRequest authenticates the request and requires the account to
// have the administrator role.
func (m *Manager) RequireAdminRequest(r *http.Request) (Account, error) {
	credential, err := CredentialFromRequest(r)
	if err != nil {
		return Account{}, err
	}
	account, err := m.Authenticate(credential)
	if err != nil {
		return Account{}, err
	}
	if !account.Admin {
		return Account{}, &Denial{
			Reason:    ReasonAdminRequired,
			Status:    http.StatusForbidden,
			AccountID: account.ID,
			Err:       fmt.Errorf("%w: account %q", ErrAdminRequired, account.ID),
		}
	}
	return account, nil
}
