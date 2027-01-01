# Host-provided selection

Storage Mover can opt into a compiled, concurrency-safe matcher without changing
native CLI pattern or regex semantics. The host owns the versioned rule contract,
input validation, reserved-path exclusions and persisted job configuration.

## Copy integration

1. Construct `NewSelectionFilter(match)` once per enumeration attempt.
2. Append it to the existing filter list and call `ScopeSelectionFilters` with
   the job-relative directory prefix and `source=true`.
3. Use `NewSelectionSource` and `WrapCopyProcessor` around the existing plan sink.
   The wrapper emits real required ancestor directories before selected files.
   It includes the directory root once a file is selected; the plan's folder
   policy still excludes it for explicit contents-only (`/*`) copies. It does
   not emit unrelated empty directories or the parent of a single-file source.
4. Check `CheckEnumeration(ctx)` before final-part publication. Read `Counts()`
   for selected/rejected source entries; target traversal and index replay must
   use `source=false`.

The host must forward enumeration failures to `RecordEnumerationFailure`.
Local traversers also retain opt-in failures so partial enumeration cannot be
mistaken for a successful empty selection.

## Sync and Mirror

Supply `SyncEnumeratorOptions.Selection`. This version supports mounted/local
sources and uses the existing comparator and serialized plan dispatcher.
Directory-scoped tasks rebase only the host filter; native filters retain their
existing context. Directories remain traversable independently of selection.

With source LMT selection enabled, pattern/regex and time predicates are ANDed
on source objects before comparison, ancestor scheduling and source counters.
Rule-only counters are suppressed during intermediate pattern evaluation.
LMT-only sync also uses the ancestor selection path; metadata/stat failures
before the selection callback are retained as incomplete enumeration.
Time filtering cannot be combined with manifests or destination deletion.

Selected source files cause their real ancestors' supported properties to be
scheduled even when comparison finds the files already current. Existing
preservation options and destination capabilities continue to govern the actual
ACL/metadata transfer. Existing required ancestors may be updated; this can affect
access to unselected descendants. Filtered local-source sync also preserves the
source root unless the source explicitly requests contents-only (`/*`) copying.
Zero-match selections do not schedule root properties. Local manifest jobs use
the same lazy root-property scheduling, including when selected files are already
current at the destination. The ancestor set
uses memory proportional to unique required ancestors, not all source files.

Filtered Mirror journals selected destination-only **files** to a temporary file.
Deletion is replayed only after successful enumeration. Authoritative zero-match
source enumeration can therefore remove selected destination files. Directories
are never deleted, including type-conflict cases; a selected file conflicting with
a destination directory fails explicitly. Destination-only directories are
traversed to find selected files within them. A failed/canceled scan cannot replay
its deletion journal. A crash discards the journal and the host must replan an
incomplete attempt; it is not an enumeration checkpoint.

Destination-only directory descent is needed only for deletion-enabled scans.
Each queued directory must be a strict descendant of the current traversal root;
an HNS root object must never enqueue itself. Default selected Local-to-BlobFS
sync uses the same source-first accounting and ancestor path as other uploads.

No source-listing pushdown, provider-specific matching or standalone manifest
feature is added. Native CLI jobs without the opt-in policy retain their paths.

Cancellation wakeups do not count as completed parts. An incomplete job keeps
its transfer-report channel open so already admitted work can finish its
epilogs. Hosts must stop enumeration and check runtime part completion rather
than `AllTransfersScheduled`, which depends on a nonempty final part.
Empty parts report their completion too. Cleanup closes and joins the remaining
status reporter before unmapping plans; it does not send another cancellation
notification to a part reporter that has already exited.

For immediate selected-run resume, a host can join the stopped manager's
reporters with `StopTransferReporting` before retiring it through JobsAdmin.
Enumeration and runtime transfers must already be stopped. Keep completed plan
files and let resume recreate a fresh manager; `Reset` alone does not recreate
drained reporting channels. Summary restoration is serialized through the
status reporter so recreation cannot race its initialization.

Manifest, rule and time-selected local-directory cancellation drains the existing
walker before closing its parallel-stat reader and retains the first callback
error. The ordinary unselected walker path is unchanged. Remote Blob
manifest flat listings honor included nested directory stubs even when the
subtree has no data blobs.

## Verification

Run both default and sliding-window configurations on Linux:

```text
go test -race -short ./cmd ./ste -run '^(TestSelection.*|TestIncludeFilter|TestExcludeFilter)$' -count=1
go test -tags=mover,smslidingwindow -race -short ./cmd ./ste -run '^TestSelection' -count=1
```

Tests cover job-relative paths, required ancestors, source-only counting,
native-filter isolation, delayed Mirror deletion, empty selection, cancellation,
enumeration failure, destination-only directory discovery and type conflicts.
The tagged suite invokes the complete scale orchestrator using local source and
target fixtures, intercepted deletion and a dry-run plan sink, including error
and cancellation cases. A transfer-engine regression blocks the final epilog to
verify that runtime completion is not inferred from persisted part status.
Cloud credentials are not required for these tests.
