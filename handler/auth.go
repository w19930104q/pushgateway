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
	"log/slog"
	"net/http"

	"github.com/prometheus/pushgateway/auth"
)

// rejectAuthorization records an authorization failure, increments the
// rejection metric, and writes the appropriate HTTP error. Credential values
// are never logged.
func rejectAuthorization(w http.ResponseWriter, logger *slog.Logger, r *http.Request, groupKey string, err error) {
	status := http.StatusForbidden
	reason := auth.ReasonAuthorizationDenied
	accountID := ""

	var denial *auth.Denial
	if errors.As(err, &denial) {
		status = denial.Status
		if denial.Reason != "" {
			reason = denial.Reason
		}
		accountID = denial.AccountID
	}

	authRejections.WithLabelValues(reason).Inc()
	if logger != nil {
		logger.Warn(
			"request rejected by authorization",
			"reason", reason,
			"status", status,
			"remote_addr", r.RemoteAddr,
			"method", r.Method,
			"url_path", r.URL.Path,
			"group_key", groupKey,
			"account_id", accountID,
		)
	}

	if status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", `Bearer realm="pushgateway"`)
	}
	http.Error(w, fmt.Sprintf("authorization failed: %s", reason), status)
}
