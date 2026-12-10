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

package storage

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"time"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/encoding/protojson"
)

const (
	// SnapshotFormat identifies the text-based snapshot format.
	SnapshotFormat = "pushgateway-snapshot"
	// SnapshotVersion is the currently supported snapshot format version.
	SnapshotVersion = 1

	snapshotHeaderRecordType = "pushgateway-snapshot-header"
	snapshotGroupRecordType  = "pushgateway-snapshot-group"

	// snapshotIOBufferSize bounds the per-operation buffer used by the
	// streaming encoder and decoder. Individual records can still grow as
	// needed, but the buffer itself stays small.
	snapshotIOBufferSize = 1 << 20
)

// SnapshotImportMode controls how imported groups are applied.
type SnapshotImportMode string

const (
	// SnapshotImportMerge upserts every group contained in the snapshot.
	// Groups not present in the snapshot are left unchanged.
	SnapshotImportMerge SnapshotImportMode = "merge"
	// SnapshotImportReplace clears the current store before applying the
	// first valid group from the snapshot.
	SnapshotImportReplace SnapshotImportMode = "replace"
)

// SnapshotImportOptions configure snapshot import.
type SnapshotImportOptions struct {
	Mode SnapshotImportMode
}

// SnapshotImportError describes one skipped snapshot line.
type SnapshotImportError struct {
	Line  int    `json:"line"`
	Group string `json:"group,omitempty"`
	Error string `json:"error"`
}

// SnapshotImportReport summarizes a streaming snapshot import. Malformed
// lines are skipped and included in Errors instead of aborting the import.
type SnapshotImportReport struct {
	Format           string                `json:"format"`
	Version          int                   `json:"version"`
	LinesRead        int                   `json:"lines_read"`
	RecordsRead      int                   `json:"records_read"`
	ImportedGroups   int                   `json:"imported_groups"`
	ImportedFamilies int                   `json:"imported_families"`
	SkippedLines     int                   `json:"skipped_lines"`
	ReplacedStore    bool                  `json:"replaced_store"`
	Errors           []SnapshotImportError `json:"errors"`
}

type snapshotHeaderWire struct {
	Type       string    `json:"type"`
	Format     string    `json:"format"`
	Version    int       `json:"version"`
	ExportedAt time.Time `json:"exported_at"`
	GroupCount int       `json:"group_count"`
}

type snapshotFamilyWire struct {
	Timestamp time.Time       `json:"timestamp"`
	Family    json.RawMessage `json:"family"`
}

type snapshotGroupWire struct {
	Type     string                        `json:"type"`
	Format   string                        `json:"format"`
	Version  int                           `json:"version"`
	Labels   map[string]string             `json:"labels"`
	Families map[string]snapshotFamilyWire `json:"families"`
}

var snapshotJSONMarshaler = protojson.MarshalOptions{
	UseProtoNames: true,
}

var snapshotJSONUnmarshaler = protojson.UnmarshalOptions{
	DiscardUnknown: false,
}

// ExportSnapshot writes a consistent point-in-time snapshot of all metric
// groups to w. The complete export is encoded while holding the store read
// lock, so write processing cannot change the group map while the snapshot is
// being written. The output is JSON Lines: one header line followed by one
// group record per line.
func (dms *DiskMetricStore) ExportSnapshot(w io.Writer) error {
	if w == nil {
		return errors.New("snapshot writer is nil")
	}

	dms.lock.RLock()
	defer dms.lock.RUnlock()

	exportedAt := time.Now().UTC()
	bw := bufio.NewWriterSize(w, snapshotIOBufferSize)
	encoder := json.NewEncoder(bw)
	encoder.SetEscapeHTML(false)

	header := snapshotHeaderWire{
		Type:       snapshotHeaderRecordType,
		Format:     SnapshotFormat,
		Version:    SnapshotVersion,
		ExportedAt: exportedAt,
		GroupCount: len(dms.metricGroups),
	}
	if err := encoder.Encode(header); err != nil {
		return fmt.Errorf("write snapshot header: %w", err)
	}

	keys := make([]string, 0, len(dms.metricGroups))
	for key := range dms.metricGroups {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	for _, key := range keys {
		group := dms.metricGroups[key]
		record := snapshotGroupWire{
			Type:     snapshotGroupRecordType,
			Format:   SnapshotFormat,
			Version:  SnapshotVersion,
			Labels:   group.Labels,
			Families: make(map[string]snapshotFamilyWire, len(group.Metrics)),
		}

		for name, timestampedFamily := range group.Metrics {
			family := timestampedFamily.GetMetricFamily()
			if family == nil {
				return fmt.Errorf("group %q contains nil metric family %q", key, name)
			}
			familyJSON, err := snapshotJSONMarshaler.Marshal(family)
			if err != nil {
				return fmt.Errorf("encode group %q family %q: %w", key, name, err)
			}
			record.Families[name] = snapshotFamilyWire{
				Timestamp: timestampedFamily.Timestamp.UTC(),
				Family:    json.RawMessage(familyJSON),
			}
		}

		if err := encoder.Encode(record); err != nil {
			return fmt.Errorf("write group %q: %w", key, err)
		}
	}

	if err := bw.Flush(); err != nil {
		return fmt.Errorf("flush snapshot: %w", err)
	}
	return nil
}

// ExportSnapshotFile writes a snapshot to filename. A partially written file
// is removed when the export fails.
func (dms *DiskMetricStore) ExportSnapshotFile(filename string) (err error) {
	f, err := os.Create(filename)
	if err != nil {
		return fmt.Errorf("create snapshot file %q: %w", filename, err)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("close snapshot file %q: %w", filename, closeErr)
		}
	}()

	if err = dms.ExportSnapshot(f); err != nil {
		_ = os.Remove(filename)
		return err
	}
	return nil
}

// ImportSnapshot reads a JSON Lines snapshot from r and applies its valid
// group records. Malformed lines are skipped and recorded in the returned
// report. A non-nil error indicates a failure that stopped reading, such as
// an I/O error or an unsupported import mode.
func (dms *DiskMetricStore) ImportSnapshot(r io.Reader, options SnapshotImportOptions) (*SnapshotImportReport, error) {
	if r == nil {
		return nil, errors.New("snapshot reader is nil")
	}

	mode := options.Mode
	if mode == "" {
		mode = SnapshotImportMerge
	}
	if mode != SnapshotImportMerge && mode != SnapshotImportReplace {
		return nil, fmt.Errorf("unsupported snapshot import mode %q", mode)
	}

	report := &SnapshotImportReport{
		Format:  SnapshotFormat,
		Version: SnapshotVersion,
		Errors:  []SnapshotImportError{},
	}
	reader := bufio.NewReaderSize(r, snapshotIOBufferSize)
	lineNumber := 0
	replacedStore := false

	for {
		line, readErr := reader.ReadBytes('\n')
		if len(line) > 0 {
			lineNumber++
			report.LinesRead++

			trimmed := bytes.TrimSpace(line)
			if len(trimmed) == 0 {
				if readErr == io.EOF {
					break
				}
				continue
			}
			report.RecordsRead++

			recordType, groupRecord, headerRecord, err := decodeSnapshotLine(trimmed)
			if err != nil {
				report.addError(lineNumber, "", err)
			} else {
				switch recordType {
				case snapshotHeaderRecordType:
					if err := validateSnapshotHeader(headerRecord); err != nil {
						report.addError(lineNumber, "", err)
					}
				case snapshotGroupRecordType:
					group, familyCount, err := restoreSnapshotGroup(groupRecord)
					if err != nil {
						groupName := snapshotGroupName(groupRecord.Labels)
						report.addError(lineNumber, groupName, err)
					} else {
						if mode == SnapshotImportReplace && !replacedStore {
							dms.lock.Lock()
							dms.metricGroups = GroupingKeyToMetricGroup{}
							dms.lock.Unlock()
							replacedStore = true
							report.ReplacedStore = true
						}

						key := groupingKeyFor(group.Labels)
						dms.lock.Lock()
						dms.metricGroups[key] = group
						dms.lock.Unlock()

						report.ImportedGroups++
						report.ImportedFamilies += familyCount
					}
				default:
					report.addError(lineNumber, "", fmt.Errorf("unknown snapshot record type %q", recordType))
				}
			}
		}

		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return report, fmt.Errorf("read snapshot at line %d: %w", lineNumber, readErr)
		}
	}

	report.SkippedLines = len(report.Errors)
	if report.ImportedGroups > 0 {
		if err := dms.persist(); err != nil {
			return report, fmt.Errorf("snapshot imported but persistence failed: %w", err)
		}
	}
	return report, nil
}

// ImportSnapshotFile reads a snapshot from filename and imports it.
func (dms *DiskMetricStore) ImportSnapshotFile(filename string, options SnapshotImportOptions) (*SnapshotImportReport, error) {
	f, err := os.Open(filename)
	if err != nil {
		return nil, fmt.Errorf("open snapshot file %q: %w", filename, err)
	}
	defer f.Close()
	return dms.ImportSnapshot(f, options)
}

func (r *SnapshotImportReport) addError(line int, group string, err error) {
	r.Errors = append(r.Errors, SnapshotImportError{
		Line:  line,
		Group: group,
		Error: err.Error(),
	})
	r.SkippedLines = len(r.Errors)
}

func decodeSnapshotLine(line []byte) (string, snapshotGroupWire, snapshotHeaderWire, error) {
	var envelope struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(line, &envelope); err != nil {
		return "", snapshotGroupWire{}, snapshotHeaderWire{}, fmt.Errorf("invalid JSON: %w", err)
	}

	switch envelope.Type {
	case snapshotHeaderRecordType:
		var header snapshotHeaderWire
		if err := json.Unmarshal(line, &header); err != nil {
			return "", snapshotGroupWire{}, snapshotHeaderWire{}, fmt.Errorf("invalid snapshot header: %w", err)
		}
		return snapshotHeaderRecordType, snapshotGroupWire{}, header, nil
	case snapshotGroupRecordType:
		var group snapshotGroupWire
		if err := json.Unmarshal(line, &group); err != nil {
			return "", snapshotGroupWire{}, snapshotHeaderWire{}, fmt.Errorf("invalid group record: %w", err)
		}
		return snapshotGroupRecordType, group, snapshotHeaderWire{}, nil
	default:
		return "", snapshotGroupWire{}, snapshotHeaderWire{}, fmt.Errorf("unknown record type %q", envelope.Type)
	}
}

func validateSnapshotHeader(header snapshotHeaderWire) error {
	if header.Format != SnapshotFormat {
		return fmt.Errorf("unsupported snapshot format %q", header.Format)
	}
	if header.Version != SnapshotVersion {
		return fmt.Errorf("unsupported snapshot version %d", header.Version)
	}
	return nil
}

func restoreSnapshotGroup(record snapshotGroupWire) (MetricGroup, int, error) {
	if record.Format != SnapshotFormat {
		return MetricGroup{}, 0, fmt.Errorf("unsupported snapshot format %q", record.Format)
	}
	if record.Version != SnapshotVersion {
		return MetricGroup{}, 0, fmt.Errorf("unsupported snapshot version %d", record.Version)
	}
	if len(record.Labels) == 0 {
		return MetricGroup{}, 0, errors.New("group labels are empty")
	}
	if record.Labels["job"] == "" {
		return MetricGroup{}, 0, errors.New(`group label "job" is required`)
	}

	labels := make(map[string]string, len(record.Labels))
	for name, value := range record.Labels {
		if name == "" {
			return MetricGroup{}, 0, errors.New("group label name is empty")
		}
		labels[name] = value
	}
	if len(record.Families) == 0 {
		return MetricGroup{}, 0, errors.New("group contains no metric families")
	}

	group := MetricGroup{
		Labels:  labels,
		Metrics: make(NameToTimestampedMetricFamilyMap, len(record.Families)),
	}
	familyCount := 0
	for name, familyRecord := range record.Families {
		if name == "" {
			return MetricGroup{}, 0, errors.New("metric family name is empty")
		}
		if len(familyRecord.Family) == 0 {
			return MetricGroup{}, 0, fmt.Errorf("metric family %q is empty", name)
		}

		family := &dto.MetricFamily{}
		if err := snapshotJSONUnmarshaler.Unmarshal(familyRecord.Family, family); err != nil {
			return MetricGroup{}, 0, fmt.Errorf("decode metric family %q: %w", name, err)
		}
		if family.GetName() != name {
			return MetricGroup{}, 0, fmt.Errorf("metric family name %q does not match record key %q", family.GetName(), name)
		}
		if family.Type == nil {
			return MetricGroup{}, 0, fmt.Errorf("metric family %q has no type", name)
		}
		if timestampsPresent(map[string]*dto.MetricFamily{name: family}) {
			return MetricGroup{}, 0, fmt.Errorf("metric family %q contains sample timestamps", name)
		}

		// Reapply the storage invariants: grouping labels and the default
		// instance label must be present and consistently ordered.
		sanitizeLabels(family, labels)

		timestamp := familyRecord.Timestamp
		if timestamp.IsZero() {
			timestamp = time.Now().UTC()
		}
		group.Metrics[name] = TimestampedMetricFamily{
			Timestamp:            timestamp,
			GobbableMetricFamily: (*GobbableMetricFamily)(family),
		}
		familyCount++
	}

	return group, familyCount, nil
}

func snapshotGroupName(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	if job := labels["job"]; job != "" {
		return "job=" + job
	}
	return groupingKeyFor(labels)
}
