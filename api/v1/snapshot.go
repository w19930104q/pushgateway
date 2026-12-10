// Copyright The Prometheus Authors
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

package v1

import (
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/prometheus/pushgateway/storage"
)

// snapshotStore is implemented by the disk-backed metric store. The API keeps
// this small interface so tests can use a MetricStore without snapshot support.
type snapshotStore interface {
	ExportSnapshot(w io.Writer) error
	ImportSnapshot(r io.Reader, options storage.SnapshotImportOptions) (*storage.SnapshotImportReport, error)
}

func (api *API) snapshotExport(w http.ResponseWriter, _ *http.Request) {
	if api.snapshots == nil {
		api.respondError(w, apiError{
			typ: errorNotFound,
			err: fmt.Errorf("snapshot export is not supported by this metric store"),
		}, nil)
		return
	}

	filename := "pushgateway-snapshot-" + time.Now().UTC().Format("20060102T150405Z") + ".jsonl"
	headers := w.Header()
	headers.Set("Content-Type", "application/x-ndjson; charset=utf-8")
	headers.Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, filename))
	headers.Set("Cache-Control", "no-store")

	if err := api.snapshots.ExportSnapshot(w); err != nil {
		// Streaming responses may already have sent part of the snapshot.
		// The error is logged; clients can validate the downloaded file and
		// retry the export.
		api.logger.Error("failed to export metric snapshot", "err", err)
	}
}

func (api *API) snapshotImport(w http.ResponseWriter, r *http.Request) {
	if api.snapshots == nil {
		api.respondError(w, apiError{
			typ: errorNotFound,
			err: fmt.Errorf("snapshot import is not supported by this metric store"),
		}, nil)
		return
	}

	mode := storage.SnapshotImportMode(r.URL.Query().Get("mode"))
	switch mode {
	case "":
		mode = storage.SnapshotImportMerge
	case storage.SnapshotImportMerge, storage.SnapshotImportReplace:
	default:
		api.respondError(w, apiError{
			typ: errorBadData,
			err: fmt.Errorf("invalid mode %q: use %q or %q", mode, storage.SnapshotImportMerge, storage.SnapshotImportReplace),
		}, nil)
		return
	}

	report, err := api.snapshots.ImportSnapshot(r.Body, storage.SnapshotImportOptions{Mode: mode})
	if err != nil {
		api.respondError(w, apiError{
			typ: errorInternal,
			err: err,
		}, report)
		return
	}

	api.respond(w, report)
}
