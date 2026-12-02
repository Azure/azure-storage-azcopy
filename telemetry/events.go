// Copyright © Microsoft <wastore@microsoft.com>
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
// THE SOFTWARE.

// Package telemetry defines the AzCopy telemetry event model and the reporter
// used to send those events to Azure Monitor (Application Insights).
//
// AzCopy defines three telemetry events. Job-producing commands emit a pair of
// lifecycle events:
//
//	Event 1 (azcopy.job.started)  - emitted at job start.
//	Event 2 (azcopy.job.finished) - emitted at job completion, with measurements.
//
// Commands that do not produce jobs can instead emit:
//
//	Event 3 (azcopy.command.invoked) - emitted when an eligible command is invoked.
package telemetry

import (
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// SchemaVersion identifies the event payload shape. Increment it whenever
// released clients change which properties or measurements an event carries.
// Version 4 omits zero-valued counters and host hardware fields from job.finished.
// Versions 2 and 3 were used by pre-release builds and are not reused.
const SchemaVersion = "4"

// ---------------------------------------------------------------------------
// Resource attributes - machine/system facts, constant for the process.
// Identity attributes, OSType and AzureVMDetected are attached to every
// telemetry event: aggregates of finished runs group by them (AzureVMDetected
// tells whether a local upload or download stayed inside Azure). The other
// host attributes are attached only to job.started and command.invoked; join
// job.finished to job.started on InvocationID for them.
// ---------------------------------------------------------------------------

type ResourceAttributes struct {
	AzCopyVersion     string // "10.32.2"
	SchemaVersion     string
	E2ETestRunID      string // optional correlation ID used only by AzCopy E2E validation
	OSType            string // runtime.GOOS
	OSVersion         string // uname / RtlGetVersion
	HostArch          string // runtime.GOARCH of the AzCopy build
	OSArch            string // native OS architecture in GOARCH names; amd64 for a 386 build on 64-bit Windows
	HostNumCPU        int    // runtime.NumCPU()
	HostCPUModel      string // /proc/cpuinfo, WMI, sysctl
	HostMemoryTotalGB int    // total physical memory
	AzureVMDetected   bool   // true for a local Azure public-cloud chassis-tag match; false means not detected
	InstallationID    string // anonymous, stable per-install identifier (no PII)
	InvocationContext string // inferred at startup: known CI environment markers produce "ci"; otherwise "interactive" ("sdk" and "unknown" are reserved)
}

func (ra ResourceAttributes) props() map[string]string {
	props := map[string]string{
		"AzCopyVersion":     ra.AzCopyVersion,
		"SchemaVersion":     ra.SchemaVersion,
		"OSType":            ra.OSType,
		"AzureVMDetected":   strconv.FormatBool(ra.AzureVMDetected),
		"InstallationID":    ra.InstallationID,
		"InvocationContext": ra.InvocationContext,
	}
	if ra.E2ETestRunID != "" {
		props["E2ETestRunID"] = ra.E2ETestRunID
	}
	return props
}

func (ra ResourceAttributes) hostProps() map[string]string {
	return map[string]string{
		"OSVersion":         ra.OSVersion,
		"HostArch":          ra.HostArch,
		"OSArch":            ra.OSArch,
		"HostNumCPU":        strconv.Itoa(ra.HostNumCPU),
		"HostCPUModel":      ra.HostCPUModel,
		"HostMemoryTotalGB": strconv.Itoa(ra.HostMemoryTotalGB),
	}
}

// ---------------------------------------------------------------------------
// Job dimension attributes - job-specific facts attached to each data point.
// Present on both job lifecycle events.
// ---------------------------------------------------------------------------

type OptionAttributes struct {
	FlagsSet   []string
	EnvVarsSet []string
	Values     map[string]string
}

func (o OptionAttributes) Clone() OptionAttributes {
	clone := OptionAttributes{
		FlagsSet:   append([]string(nil), o.FlagsSet...),
		EnvVarsSet: append([]string(nil), o.EnvVarsSet...),
	}
	if len(o.Values) > 0 {
		clone.Values = make(map[string]string, len(o.Values))
		for key, value := range o.Values {
			clone.Values[key] = value
		}
	}
	return clone
}

func (o OptionAttributes) addTo(props map[string]string) {
	if len(o.FlagsSet) > 0 {
		props["OptFlagsSet"] = strings.Join(o.FlagsSet, ",")
	}
	if len(o.EnvVarsSet) > 0 {
		props["OptEnvVarsSet"] = strings.Join(o.EnvVarsSet, ",")
	}
	for key, value := range o.Values {
		if validOptionPropertyName(key) && value != "" {
			props[key] = value
		}
	}
}

func validOptionPropertyName(name string) bool {
	if len(name) <= len("Opt") || len(name) > maxIdentifierValueLen ||
		!strings.HasPrefix(name, "Opt") || name == "OptFlagsSet" || name == "OptEnvVarsSet" {
		return false
	}
	for _, character := range name[len("Opt"):] {
		if (character < 'a' || character > 'z') &&
			(character < 'A' || character > 'Z') &&
			(character < '0' || character > '9') {
			return false
		}
	}
	return true
}

type JobDimensions struct {
	Command                   string // "copy" | "sync" | "remove"
	SummaryCounterScope       string // job-cumulative for resume summaries; empty otherwise
	SourceType                string // "Local" | "Blob" | "File" | "S3" | ...
	DestType                  string // SourceType values, or "Trash" for delete jobs
	SourceProtocol            string // "local" | "https" | "s3" | "gcs"
	SourceMountType           string // "nas-smb" | "nas-nfs" | "nas-other" | "vm-share" | "local-disk" | "cloud-azure" | ...
	SourceStorageAccount      string // public-cloud Azure accounts only; empty elsewhere
	SourceScope               string // service | container | share | bucket | object-or-prefix | local-* | stream | benchmark
	SourceEndpointKind        string // "public" | "private-endpoint" | "unknown"; hostname classification only
	DestProtocol              string
	DestStorageAccount        string // public-cloud Azure accounts only; empty elsewhere
	DestScope                 string
	DestEndpointKind          string // "public" | "private-endpoint" | "unknown"
	SourceCloudType           string // "public" | "usgov" | "china" | "ussec" | "usnat" | "bleu" | "delos" | "govsg" | "unknown"; empty for non-Azure
	DestCloudType             string // same values as SourceCloudType
	SourceAuthMechanism       string // "OAuthToken" | "Anonymous" | "SharedKey" | ...
	DestAuthMechanism         string // "OAuthToken" | "Anonymous" | "SharedKey" | ...
	BenchmarkMode             string // upload | download
	BenchmarkFileCount        int64
	BenchmarkFileSizeBytes    int64
	BenchmarkFolderCount      int64
	BenchmarkCleanupRequested bool
	BenchmarkIsCleanup        bool
	Options                   OptionAttributes
}

func (jd JobDimensions) props() map[string]string {
	props := map[string]string{
		"Command":              jd.Command,
		"SourceType":           jd.SourceType,
		"DestType":             jd.DestType,
		"SourceProtocol":       jd.SourceProtocol,
		"SourceMountType":      jd.SourceMountType,
		"SourceStorageAccount": jd.SourceStorageAccount,
		"SourceScope":          jd.SourceScope,
		"SourceEndpointKind":   jd.SourceEndpointKind,
		"DestProtocol":         jd.DestProtocol,
		"DestStorageAccount":   jd.DestStorageAccount,
		"DestScope":            jd.DestScope,
		"DestEndpointKind":     jd.DestEndpointKind,
		"SourceCloudType":      jd.SourceCloudType,
		"DestCloudType":        jd.DestCloudType,
		"SourceAuthMechanism":  jd.SourceAuthMechanism,
		"DestAuthMechanism":    jd.DestAuthMechanism,
	}
	if jd.SummaryCounterScope != "" {
		props["SummaryCounterScope"] = jd.SummaryCounterScope
	}
	if jd.Command == "bench" {
		props["BenchmarkMode"] = jd.BenchmarkMode
		props["BenchmarkFileCount"] = strconv.FormatInt(jd.BenchmarkFileCount, 10)
		props["BenchmarkFileSizeBytes"] = strconv.FormatInt(jd.BenchmarkFileSizeBytes, 10)
		props["BenchmarkFolderCount"] = strconv.FormatInt(jd.BenchmarkFolderCount, 10)
		props["BenchmarkCleanupRequested"] = strconv.FormatBool(jd.BenchmarkCleanupRequested)
		props["BenchmarkIsCleanup"] = strconv.FormatBool(jd.BenchmarkIsCleanup)
	}
	jd.Options.addTo(props)
	return props
}

// ---------------------------------------------------------------------------
// Event 1: job.started
// ---------------------------------------------------------------------------

type JobStartedEvent struct {
	Resource   ResourceAttributes
	Dimensions JobDimensions
	// JobID correlates the original attempt and all resume attempts. A paired
	// job.started and job.finished event also share an InvocationID.
	JobID        string
	InvocationID string
	Timestamp    time.Time
}

// ---------------------------------------------------------------------------
// Event 2: job.finished (+ measurements)
// ---------------------------------------------------------------------------

type JobFinishedEvent struct {
	Resource     ResourceAttributes
	Dimensions   JobDimensions
	JobID        string
	InvocationID string
	EndTimestamp time.Time

	JobStatus        string // "Completed" | "CompletedWithErrors" | "Failed" | "Cancelled" | ...
	TerminalStage    string // initialization | enumeration | transfer | completion | completed
	JobErrorCategory string // authentication | authorization | throttling | timeout | network | local-io | conflict | not-found | service | azcopy | initialization | enumeration | transfer | completion | unknown
	JobErrorCode     string // bounded stable code; never raw error text

	// FailureErrorCodes is a compact, bounded histogram of the error codes seen
	// across failed transfers, e.g. "403:5,500:2" (ordered by descending count).
	// Empty when there were no failures. Contains no PII (only numeric codes).
	FailureErrorCodes      string
	PerformanceConstraint  string
	PerformanceAdviceCodes []string

	Measurements JobMeasurements
}

// JobMeasurements contains the numeric observations for a finished job attempt.
// The event's measurements method maps these fields to the flat wire schema.
type JobMeasurements struct {
	FailureErrorOtherCount          int64
	BytesEnumerated                 int64 // Source sizes in scheduled job-plan entries after filters and copy/sync comparison; not all bytes scanned
	BytesExpected                   int64 // Current successful + still-expected payload bytes
	BytesTransferred                int64 // Logical successful payload bytes; no retry duplication
	BytesOverWire                   int64 // Physical payload traffic; includes retries and failed-transfer traffic
	ObjectsScheduled                int64 // File-like payload transfers: regular files/objects, symlinks, and converted or preserved hardlinks
	RegularFilesScheduled           int64 // Regular file/object transfers only
	SymlinksScheduled               int64 // Preserved symlink transfers
	HardlinksConvertedScheduled     int64 // Hardlinks scheduled as converted file transfers
	HardlinksPreservedScheduled     int64 // Hardlinks scheduled to be preserved as hardlinks at the destination
	FolderPropertiesScheduled       int64 // Folder existence/property transfers, not contained files
	ObjectsCompleted                int64 // Completed payload objects, excluding folder-property transfers
	ObjectsFailed                   int64 // Failed payload objects, excluding folder-property transfers
	ObjectsSkipped                  int64 // Skipped payload objects, excluding folder-property transfers
	FolderPropertiesCompleted       int64
	FolderPropertiesFailed          int64
	FolderPropertiesSkipped         int64
	SourceObjectsScanned            int64
	SourceBytesScanned              int64
	SourceAverageObjectSizeBytes    float64
	SourceObjectSizeP50BytesApprox  int64
	SourceObjectSizeP90BytesApprox  int64
	SourceObjectSizeP95BytesApprox  int64
	SourceObjectsUnder1MiB          int64
	SourceObjectsUnder1MiBRatioPct  float64
	SourceMaxDirectoryDepth         int64
	ContainersScanned               int64
	ContainersTouched               int64
	BucketsScanned                  int64
	BucketsTouched                  int64
	TransfersCompleted              int64   // TransfersCompleted
	TransfersFailed                 int64   // TransfersFailed
	TransfersSkipped                int64   // TransfersSkipped
	TransfersTotal                  int64   // TotalTransfers
	JobDurationSeconds              float64 // Entire job attempt, including enumeration/finalization
	EnumerationPhaseDurationSeconds float64 // Tracker start through final job part dispatch; overlaps transfer
	TransferPhaseDurationSeconds    float64 // First part ordered through terminal wait; may overlap enumeration
	JobThroughputMbps               float64 // BytesTransferred * 8 / 1e6 / JobDurationSeconds
	TransferPhaseThroughputMbps     float64 // BytesTransferred * 8 / 1e6 / TransferPhaseDurationSeconds
	AverageStorageHTTPAttemptE2EMs  int64   // Mean Storage HTTP attempt duration; retries are separate attempts
	AvgIOPS                         int64
	StorageHTTPAttemptCount         int64
	NetworkErrorAttemptCount        int64
	ServerBusy503Count              int64
	ServerBusyThroughputCount       int64
	ServerBusyIOPSCount             int64
	ServerBusyOtherCount            int64
	ServerBusyPct                   float64
	NetworkErrorPct                 float64
	PercentComplete                 float64 // PercentComplete (0-100); useful especially for cancelled jobs
}

// namedMetric is a single numeric measurement to be sent to a backend.
type namedMetric struct {
	Name  string
	Value float64
}

// MetricEvent is implemented by every telemetry event the telemetry package can
// process and send. A single Reporter can therefore handle any event type.
type MetricEvent interface {
	// EventName returns the metric/event name (e.g. "azcopy.job.started").
	EventName() string
	// properties returns the flattened resource + dimension properties.
	properties() map[string]string
	// measurements returns the numeric data points to send.
	measurements() []namedMetric
	// timestamp returns the event time to stamp on the telemetry.
	timestamp() time.Time
}

const (
	jobStartedEventName     = "azcopy.job.started"
	jobFinishedEventName    = "azcopy.job.finished"
	commandInvokedEventName = "azcopy.command.invoked"
)

func (JobStartedEvent) EventName() string  { return jobStartedEventName }
func (JobFinishedEvent) EventName() string { return jobFinishedEventName }

func (e JobStartedEvent) timestamp() time.Time  { return e.Timestamp }
func (e JobFinishedEvent) timestamp() time.Time { return e.EndTimestamp }

func (e JobStartedEvent) properties() map[string]string {
	attrs := mergeProps(e.Resource.props(), e.Resource.hostProps(), e.Dimensions.props())
	attrs["JobID"] = e.JobID
	if e.InvocationID != "" {
		attrs["InvocationID"] = e.InvocationID
	}
	return boundProperties(attrs)
}

func (e JobFinishedEvent) properties() map[string]string {
	attrs := mergeProps(e.Resource.props(), e.Dimensions.props())
	if e.Dimensions.SummaryCounterScope == "job-cumulative" {
		attrs["ThroughputStatus"] = "unavailable-cumulative-summary"
	}
	if e.Measurements.ContainersScanned < 0 || e.Measurements.ContainersTouched < 0 || e.Measurements.BucketsScanned < 0 || e.Measurements.BucketsTouched < 0 {
		attrs["SourceScopeCountsStatus"] = "incomplete"
	}
	attrs["JobID"] = e.JobID
	if e.InvocationID != "" {
		attrs["InvocationID"] = e.InvocationID
	}
	attrs["JobStatus"] = e.JobStatus
	attrs["TerminalStage"] = e.TerminalStage
	if e.JobErrorCategory != "" {
		attrs["JobErrorCategory"] = e.JobErrorCategory
	}
	if e.JobErrorCode != "" {
		attrs["JobErrorCode"] = e.JobErrorCode
	}
	if e.FailureErrorCodes != "" {
		attrs["FailureErrorCodes"] = e.FailureErrorCodes
	}
	if e.PerformanceConstraint != "" {
		attrs["PerformanceConstraint"] = e.PerformanceConstraint
	}
	if len(e.PerformanceAdviceCodes) > 0 {
		attrs["PerformanceAdviceCodes"] = strings.Join(e.PerformanceAdviceCodes, ",")
	}
	return boundProperties(attrs)
}

func (e JobStartedEvent) measurements() []namedMetric {
	return nil
}

func (e JobFinishedEvent) measurements() []namedMetric {
	values := e.Measurements
	metrics := []namedMetric{
		{Name: "azcopy.failure_error_other_count", Value: float64(values.FailureErrorOtherCount)},
		{Name: "azcopy.bytes_enumerated", Value: float64(values.BytesEnumerated)},
		{Name: "azcopy.bytes_expected", Value: float64(values.BytesExpected)},
		{Name: "azcopy.bytes_transferred", Value: float64(values.BytesTransferred)},
		{Name: "azcopy.bytes_over_wire", Value: float64(values.BytesOverWire)},
		{Name: "azcopy.objects_scheduled", Value: float64(values.ObjectsScheduled)},
		{Name: "azcopy.regular_files_scheduled", Value: float64(values.RegularFilesScheduled)},
		{Name: "azcopy.symlinks_scheduled", Value: float64(values.SymlinksScheduled)},
		{Name: "azcopy.hardlinks_converted_scheduled", Value: float64(values.HardlinksConvertedScheduled)},
		{Name: "azcopy.hardlinks_preserved_scheduled", Value: float64(values.HardlinksPreservedScheduled)},
		{Name: "azcopy.folder_properties_scheduled", Value: float64(values.FolderPropertiesScheduled)},
		{Name: "azcopy.objects_completed", Value: float64(values.ObjectsCompleted)},
		{Name: "azcopy.objects_failed", Value: float64(values.ObjectsFailed)},
		{Name: "azcopy.objects_skipped", Value: float64(values.ObjectsSkipped)},
		{Name: "azcopy.folder_properties_completed", Value: float64(values.FolderPropertiesCompleted)},
		{Name: "azcopy.folder_properties_failed", Value: float64(values.FolderPropertiesFailed)},
		{Name: "azcopy.folder_properties_skipped", Value: float64(values.FolderPropertiesSkipped)},
		{Name: "azcopy.source_objects_scanned", Value: float64(values.SourceObjectsScanned)},
		{Name: "azcopy.source_bytes_scanned", Value: float64(values.SourceBytesScanned)},
		{Name: "azcopy.source_average_object_size_bytes", Value: values.SourceAverageObjectSizeBytes},
		{Name: "azcopy.source_object_size_p50_bytes_approx", Value: float64(values.SourceObjectSizeP50BytesApprox)},
		{Name: "azcopy.source_object_size_p90_bytes_approx", Value: float64(values.SourceObjectSizeP90BytesApprox)},
		{Name: "azcopy.source_object_size_p95_bytes_approx", Value: float64(values.SourceObjectSizeP95BytesApprox)},
		{Name: "azcopy.source_objects_under_1_mib", Value: float64(values.SourceObjectsUnder1MiB)},
		{Name: "azcopy.source_objects_under_1_mib_ratio_pct", Value: values.SourceObjectsUnder1MiBRatioPct},
		{Name: "azcopy.source_max_directory_depth", Value: float64(values.SourceMaxDirectoryDepth)},
		{Name: "azcopy.containers_scanned", Value: float64(values.ContainersScanned)},
		{Name: "azcopy.containers_touched", Value: float64(values.ContainersTouched)},
		{Name: "azcopy.buckets_scanned", Value: float64(values.BucketsScanned)},
		{Name: "azcopy.buckets_touched", Value: float64(values.BucketsTouched)},
		{Name: "azcopy.transfers_completed", Value: float64(values.TransfersCompleted)},
		{Name: "azcopy.transfers_failed", Value: float64(values.TransfersFailed)},
		{Name: "azcopy.transfers_skipped", Value: float64(values.TransfersSkipped)},
		{Name: "azcopy.transfers_total", Value: float64(values.TransfersTotal)},
		{Name: "azcopy.job_duration_seconds", Value: values.JobDurationSeconds},
		{Name: "azcopy.enumeration_phase_duration_seconds", Value: values.EnumerationPhaseDurationSeconds},
		{Name: "azcopy.transfer_phase_duration_seconds", Value: values.TransferPhaseDurationSeconds},
		{Name: "azcopy.job_throughput_mbps", Value: values.JobThroughputMbps},
		{Name: "azcopy.transfer_phase_throughput_mbps", Value: values.TransferPhaseThroughputMbps},
		{Name: "azcopy.average_storage_http_attempt_e2e_ms", Value: float64(values.AverageStorageHTTPAttemptE2EMs)},
		{Name: "azcopy.avg_iops", Value: float64(values.AvgIOPS)},
		{Name: "azcopy.storage_http_attempt_count", Value: float64(values.StorageHTTPAttemptCount)},
		{Name: "azcopy.network_error_attempt_count", Value: float64(values.NetworkErrorAttemptCount)},
		{Name: "azcopy.server_busy_503_count", Value: float64(values.ServerBusy503Count)},
		{Name: "azcopy.server_busy_throughput_count", Value: float64(values.ServerBusyThroughputCount)},
		{Name: "azcopy.server_busy_iops_count", Value: float64(values.ServerBusyIOPSCount)},
		{Name: "azcopy.server_busy_other_count", Value: float64(values.ServerBusyOtherCount)},
		{Name: "azcopy.server_busy_pct", Value: values.ServerBusyPct},
		{Name: "azcopy.network_error_pct", Value: values.NetworkErrorPct},
		{Name: "azcopy.percent_complete", Value: values.PercentComplete},
	}
	filtered := metrics[:0]
	for _, metric := range metrics {
		if metric.Value == 0 && zeroOmittedMeasurements[metric.Name] {
			continue
		}
		switch metric.Name {
		case "azcopy.job_throughput_mbps", "azcopy.transfer_phase_throughput_mbps":
			if e.Dimensions.SummaryCounterScope == "job-cumulative" {
				continue
			}
		case "azcopy.containers_scanned", "azcopy.containers_touched", "azcopy.buckets_scanned", "azcopy.buckets_touched":
			if metric.Value < 0 {
				continue
			}
		}
		filtered = append(filtered, metric)
	}
	return filtered
}

// zeroOmittedMeasurements are job.finished counters that consumers sum, so a
// missing value means zero and omitting zeros does not change any total.
// Durations, rates, percentages, sizes and other values that are averaged are
// always sent, because a missing value would change their averages.
var zeroOmittedMeasurements = map[string]bool{
	"azcopy.failure_error_other_count":     true,
	"azcopy.bytes_enumerated":              true,
	"azcopy.bytes_expected":                true,
	"azcopy.bytes_transferred":             true,
	"azcopy.bytes_over_wire":               true,
	"azcopy.objects_scheduled":             true,
	"azcopy.regular_files_scheduled":       true,
	"azcopy.symlinks_scheduled":            true,
	"azcopy.hardlinks_converted_scheduled": true,
	"azcopy.hardlinks_preserved_scheduled": true,
	"azcopy.folder_properties_scheduled":   true,
	"azcopy.objects_completed":             true,
	"azcopy.objects_failed":                true,
	"azcopy.objects_skipped":               true,
	"azcopy.folder_properties_completed":   true,
	"azcopy.folder_properties_failed":      true,
	"azcopy.folder_properties_skipped":     true,
	"azcopy.source_objects_scanned":        true,
	"azcopy.source_bytes_scanned":          true,
	"azcopy.source_objects_under_1_mib":    true,
	"azcopy.containers_scanned":            true,
	"azcopy.containers_touched":            true,
	"azcopy.buckets_scanned":               true,
	"azcopy.buckets_touched":               true,
	"azcopy.transfers_completed":           true,
	"azcopy.transfers_failed":              true,
	"azcopy.transfers_skipped":             true,
	"azcopy.transfers_total":               true,
	"azcopy.storage_http_attempt_count":    true,
	"azcopy.network_error_attempt_count":   true,
	"azcopy.server_busy_503_count":         true,
	"azcopy.server_busy_throughput_count":  true,
	"azcopy.server_busy_iops_count":        true,
	"azcopy.server_busy_other_count":       true,
}

// MeasurementOmittedWhenZero reports whether job.finished omits the named
// measurement when its value is zero, so readers should treat it as zero.
func MeasurementOmittedWhenZero(name string) bool {
	return zeroOmittedMeasurements[name]
}

// ---------------------------------------------------------------------------
// Event 3: command.invoked
//
// Emitted once for commands that do not emit paired job-attempt start/finish
// events. It is a lightweight usage signal carrying only the resource
// attributes plus the canonical full command path, so we can answer which
// subcommands customers use without conflating nested commands or aliases.
// ---------------------------------------------------------------------------

type CommandInvokedEvent struct {
	Resource ResourceAttributes
	Command  string // "login" | "jobs.list" | "remove" | ...
	Options  OptionAttributes
	// JobID is present when the invocation has an AzCopy JobID.
	JobID        string
	InvocationID string
	Timestamp    time.Time
}

func (CommandInvokedEvent) EventName() string { return commandInvokedEventName }

func (e CommandInvokedEvent) timestamp() time.Time { return e.Timestamp }

func (e CommandInvokedEvent) properties() map[string]string {
	attrs := mergeProps(e.Resource.props(), e.Resource.hostProps())
	attrs["Command"] = e.Command
	e.Options.addTo(attrs)
	if e.JobID != "" {
		attrs["JobID"] = e.JobID
	}
	if e.InvocationID != "" {
		attrs["InvocationID"] = e.InvocationID
	}
	return boundProperties(attrs)
}

func (e CommandInvokedEvent) measurements() []namedMetric {
	return nil
}

const (
	maxPropValueLen         = 1024
	maxIdentifierValueLen   = 128
	maxHostValueLen         = 256
	maxOptionValueLen       = 512
	maxCompactListValueLen  = 512
	truncatedPropertyMarker = "...(truncated)"
)

// These application-level budgets are intentionally conservative rather than
// copies of backend maxima. They keep each event bounded, with tighter limits
// for identifiers and compact lists than for general string properties.
var propertyValueLimits = map[string]int{
	"AzCopyVersion":             64,
	"SchemaVersion":             32,
	"E2ETestRunID":              maxIdentifierValueLen,
	"OSType":                    32,
	"OSVersion":                 maxHostValueLen,
	"HostArch":                  32,
	"OSArch":                    32,
	"HostNumCPU":                32,
	"HostCPUModel":              maxHostValueLen,
	"HostMemoryTotalGB":         32,
	"AzureVMDetected":           5,
	"InstallationID":            maxIdentifierValueLen,
	"InvocationContext":         32,
	"Command":                   64,
	"SummaryCounterScope":       32,
	"SourceType":                64,
	"DestType":                  64,
	"SourceProtocol":            32,
	"SourceMountType":           64,
	"SourceStorageAccount":      maxHostValueLen,
	"SourceScope":               64,
	"SourceEndpointKind":        64,
	"DestProtocol":              32,
	"DestStorageAccount":        maxHostValueLen,
	"DestScope":                 64,
	"DestEndpointKind":          64,
	"SourceCloudType":           32,
	"DestCloudType":             32,
	"SourceAuthMechanism":       64,
	"DestAuthMechanism":         64,
	"BenchmarkMode":             32,
	"BenchmarkFileCount":        32,
	"BenchmarkFileSizeBytes":    32,
	"BenchmarkFolderCount":      32,
	"BenchmarkCleanupRequested": 5,
	"BenchmarkIsCleanup":        5,
	"JobID":                     maxIdentifierValueLen,
	"InvocationID":              maxIdentifierValueLen,
	"JobStatus":                 maxIdentifierValueLen,
	"TerminalStage":             maxIdentifierValueLen,
	"JobErrorCategory":          maxIdentifierValueLen,
	"JobErrorCode":              maxIdentifierValueLen,
	"FailureErrorCodes":         maxCompactListValueLen,
	"PerformanceConstraint":     maxIdentifierValueLen,
	"PerformanceAdviceCodes":    maxCompactListValueLen,
	"OptFlagsSet":               maxPropValueLen,
	"OptEnvVarsSet":             maxOptionValueLen,
	"OptExcludeBlobTypes":       maxPropValueLen,
}

func truncateValueTo(value string, maxBytes int) string {
	value = strings.ToValidUTF8(value, "\uFFFD")
	if maxBytes <= 0 {
		return ""
	}
	if len(value) <= maxBytes {
		return value
	}

	marker := truncatedPropertyMarker
	end := maxBytes - len(marker)
	if end <= 0 {
		marker = ""
		end = maxBytes
	}
	for end > 0 && !utf8.RuneStart(value[end]) {
		end--
	}
	return value[:end] + marker
}

func propertyValueLimit(name string) int {
	if limit, ok := propertyValueLimits[name]; ok {
		return limit
	}
	if strings.HasPrefix(name, "Opt") {
		return maxOptionValueLen
	}
	return maxPropValueLen
}

func boundProperties(properties map[string]string) map[string]string {
	for name, value := range properties {
		properties[name] = truncateValueTo(value, propertyValueLimit(name))
	}
	return properties
}

// mergeProps merges the given property maps into a single map. Later maps win
// on key collisions.
func mergeProps(maps ...map[string]string) map[string]string {
	out := make(map[string]string)
	for _, m := range maps {
		for k, v := range m {
			out[k] = v
		}
	}
	return out
}
