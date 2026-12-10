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
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	rateLimitCleanupIntervalSeconds = int64(60)
	rateLimitIdleTTLSeconds         = int64(120)
)

var (
	pushRateLimitRequests = prometheus.NewDesc(
		"pushgateway_push_rate_limit_requests_total",
		"Total push requests handled by the per-client rate limiter.",
		[]string{"client", "result"}, nil,
	)
	pushRateLimitCurrentRequests = prometheus.NewDesc(
		"pushgateway_push_rate_limit_current_requests",
		"Number of push requests accepted from the client during the current one-second window.",
		[]string{"client"}, nil,
	)
	pushRateLimitMaxRequestsPerSecond = prometheus.NewDesc(
		"pushgateway_push_rate_limit_max_requests_per_second",
		"Configured maximum number of push requests per second for the client.",
		[]string{"client"}, nil,
	)
	pushRateLimitActiveClients = prometheus.NewDesc(
		"pushgateway_push_rate_limit_active_clients",
		"Number of clients currently tracked by the push rate limiter.",
		nil, nil,
	)
)

// PushRateLimiter applies a fixed one-second request quota to each client.
type PushRateLimiter struct {
	defaultLimit int
	clientLimits map[string]int
	clientHeader string

	now         func() time.Time
	mu          sync.RWMutex
	clients     map[string]*pushRateLimitClientState
	lastCleanup int64
}

type pushRateLimitClientState struct {
	mu sync.Mutex

	windowSecond          int64
	currentSecondRequests int64
	acceptedRequests      uint64
	rejectedRequests      uint64
	lastSeenSecond        int64
}

// PushRateLimitConfig configures per-client push rate limiting.
type PushRateLimitConfig struct {
	DefaultLimit int
	ClientLimits map[string]int
	ClientHeader string
}

// NewPushRateLimiter creates a rate limiter and registers its metrics.
func NewPushRateLimiter(config PushRateLimitConfig, registerer prometheus.Registerer) (*PushRateLimiter, error) {
	if config.DefaultLimit <= 0 {
		return nil, errors.New("default push rate limit must be greater than zero")
	}

	clientLimits := make(map[string]int, len(config.ClientLimits))
	for client, limit := range config.ClientLimits {
		if strings.TrimSpace(client) == "" {
			return nil, errors.New("push rate limit client ID must not be empty")
		}
		if limit <= 0 {
			return nil, fmt.Errorf("push rate limit for client %q must be greater than zero", client)
		}
		clientLimits[client] = limit
	}

	limiter := &PushRateLimiter{
		defaultLimit: config.DefaultLimit,
		clientLimits: clientLimits,
		clientHeader: config.ClientHeader,
		now:          time.Now,
		clients:      make(map[string]*pushRateLimitClientState),
	}
	limiter.lastCleanup = time.Now().Unix()

	if registerer == nil {
		registerer = prometheus.DefaultRegisterer
	}
	if err := registerer.Register(limiter); err != nil {
		return nil, err
	}

	return limiter, nil
}

// Allow reports whether a push request from the request's client is within its
// quota for the current second.
func (l *PushRateLimiter) Allow(r *http.Request) bool {
	nowSecond := l.now().Unix()
	client := l.clientID(r)
	limit := l.limitForClient(client)

	l.mu.RLock()
	state := l.clients[client]
	l.mu.RUnlock()
	if state == nil {
		l.mu.Lock()
		state = l.clients[client]
		if state == nil {
			state = &pushRateLimitClientState{
				windowSecond:   nowSecond,
				lastSeenSecond: nowSecond,
			}
			l.clients[client] = state
		}
		l.mu.Unlock()
	}

	state.mu.Lock()
	if state.windowSecond != nowSecond {
		state.windowSecond = nowSecond
		state.currentSecondRequests = 0
	}
	state.lastSeenSecond = nowSecond

	if state.currentSecondRequests >= int64(limit) {
		state.rejectedRequests++
		state.mu.Unlock()
		l.cleanup(nowSecond)
		return false
	}

	state.currentSecondRequests++
	state.acceptedRequests++
	state.mu.Unlock()

	l.cleanup(nowSecond)
	return true
}

// Describe implements prometheus.Collector.
func (l *PushRateLimiter) Describe(ch chan<- *prometheus.Desc) {
	ch <- pushRateLimitRequests
	ch <- pushRateLimitCurrentRequests
	ch <- pushRateLimitMaxRequestsPerSecond
	ch <- pushRateLimitActiveClients
}

// Collect implements prometheus.Collector.
func (l *PushRateLimiter) Collect(ch chan<- prometheus.Metric) {
	nowSecond := l.now().Unix()
	activeClients := 0

	l.mu.RLock()
	for client, state := range l.clients {
		state.mu.Lock()
		currentRequests := int64(0)
		if state.windowSecond == nowSecond {
			currentRequests = state.currentSecondRequests
		}
		accepted := float64(state.acceptedRequests)
		rejected := float64(state.rejectedRequests)
		state.mu.Unlock()

		activeClients++
		ch <- prometheus.MustNewConstMetric(
			pushRateLimitRequests, prometheus.CounterValue, accepted, client, "allowed",
		)
		ch <- prometheus.MustNewConstMetric(
			pushRateLimitRequests, prometheus.CounterValue, rejected, client, "rejected",
		)
		ch <- prometheus.MustNewConstMetric(
			pushRateLimitCurrentRequests, prometheus.GaugeValue, float64(currentRequests), client,
		)
		ch <- prometheus.MustNewConstMetric(
			pushRateLimitMaxRequestsPerSecond, prometheus.GaugeValue, float64(l.limitForClient(client)), client,
		)
	}
	l.mu.RUnlock()

	ch <- prometheus.MustNewConstMetric(
		pushRateLimitActiveClients, prometheus.GaugeValue, float64(activeClients),
	)
}

func (l *PushRateLimiter) clientID(r *http.Request) string {
	if l.clientHeader != "" {
		if value := strings.TrimSpace(r.Header.Get(l.clientHeader)); value != "" {
			if comma := strings.IndexByte(value, ','); comma >= 0 {
				value = value[:comma]
			}
			if client := strings.TrimSpace(value); client != "" {
				return client
			}
		}
	}

	host := r.RemoteAddr
	if colon := strings.LastIndexByte(host, ':'); colon >= 0 && !strings.HasSuffix(host, "]") {
		host = host[:colon]
	}
	host = strings.Trim(host, "[]")
	if host == "" {
		return "unknown"
	}
	return host
}

func (l *PushRateLimiter) limitForClient(client string) int {
	if limit, ok := l.clientLimits[client]; ok {
		return limit
	}
	return l.defaultLimit
}

func (l *PushRateLimiter) cleanup(nowSecond int64) {
	l.mu.RLock()
	lastCleanup := l.lastCleanup
	l.mu.RUnlock()
	if nowSecond-lastCleanup < rateLimitCleanupIntervalSeconds {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.lastCleanup != lastCleanup || nowSecond-l.lastCleanup < rateLimitCleanupIntervalSeconds {
		return
	}
	l.lastCleanup = nowSecond

	for client, state := range l.clients {
		state.mu.Lock()
		idleFor := nowSecond - state.lastSeenSecond
		state.mu.Unlock()

		if idleFor >= rateLimitIdleTTLSeconds {
			delete(l.clients, client)
		}
	}
}

// ParseClientRateLimits parses repeated client=limit quota overrides.
func ParseClientRateLimits(values []string) (map[string]int, error) {
	limits := make(map[string]int, len(values))
	for _, value := range values {
		client, limitValue, found := strings.Cut(value, "=")
		client = strings.TrimSpace(client)
		limitValue = strings.TrimSpace(limitValue)
		if !found || client == "" || limitValue == "" {
			return nil, fmt.Errorf("invalid push rate limit override %q, expected client=limit", value)
		}

		limit, err := strconv.Atoi(limitValue)
		if err != nil {
			return nil, fmt.Errorf("invalid push rate limit override %q: %w", value, err)
		}
		if limit <= 0 {
			return nil, fmt.Errorf("invalid push rate limit override %q: limit must be greater than zero", value)
		}
		if _, exists := limits[client]; exists {
			return nil, fmt.Errorf("duplicate push rate limit override for client %q", client)
		}
		limits[client] = limit
	}
	return limits, nil
}
