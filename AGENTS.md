# AGENTS.md

AzCopy v10, a Go CLI (`main.go` → `cmd/`) that moves data to/from Azure Storage. The transfer engine is `ste/`; shared models, flags, and config live in `common/`; `azcopy/` holds job-management commands; `testSuite/` is a separate standalone fixture/diagnostic CLI.

## Build and unit tests

- Go 1.25.4 (`go.mod`, `build-1es-pipeline.yaml`).
- Build the binary with `go build -o azcopy.exe` at the repo root.
- Default build compiles neither optional engine: `-tags mover` (high-performance mover profile) and `-tags smslidingwindow` (alternate sync engine, also used by one E2E workflow). CI builds Linux with `-tags netgo`.
- Unit tests: `go test ./cmd/... ./common/... ./ste/... ./sddl/...` (CI runs each directory separately with `-timeout=1h`). Do not use `go test ./...` for a quick check: it also compiles `e2etest` and fails without E2E env.
- Lint is golangci-lint (`.github/workflows/golangci-lint.yml`); **`e2etest` is excluded**. Use `go vet ./e2etest` to type-check E2E edits (it currently reports one pre-existing unreachable-code warning in `newe2e_resource_manager_azstorage.go`).
- `windows`, `linux`, and `smslidingwindow` build tags exist. Keep platform-specific code in the matching `*_windows.go` / `*_linux.go` file.

## E2E frameworks

Two frameworks coexist in `e2etest`, same package:

- **New, preferred**: `newe2e_*` framework, entered through `TestNewE2E` in `zt_aanewe2e_testmain_test.go` (build tag `!olde2etest`). Suites are ordinary Go test files named `zt_*.go`, registered from `init()` with `suiteManager.RegisterSuite(&MySuite{})`; scenarios are methods `Scenario_X(svm *ScenarioVariationManager)`.
- **Legacy declarative**: `declarative*.go`, driven by top-level `TestXxx` funcs and `RunScenarios(...)`. Select it with `-tags olde2etest`.

Start a new test from `zt_newe2e_example_test.go` (currently unregistered; uncomment its `init`), then copy the closest real suite: `zt_newe2e_blob_test.go`, `zt_newe2e_remove_test.go`, `zt_newe2e_jobs_list_test.go`.

## The new framework is deliberately low-code

**Prefer the high-level task helpers over hand-rolled SDK/OS setup and assertions.** `CreateResource` and `ValidateResource` are the main verbs. They take a resource definition, scale it to the base resource's level, create/adopt missing parents, and return the typed manager. One call can mold or verify an entire container/object subtree (a `ResourceDefinitionService` can add multiple containers when the base is already a service):

```go
definition := ResourceDefinitionContainer{
    Objects: ObjectResourceMappingFlat{
        "a/b.txt": {Body: NewRandomObjectContentContainer(SizeFromString("1K"))},
    },
}
src := CreateResource[ContainerResourceManager](svm, GetRootResource(svm, common.ELocation.Local()), definition)
dst := CreateResource[ContainerResourceManager](svm, GetRootResource(svm, common.ELocation.Blob()), ResourceDefinitionContainer{})
RunAzCopy(svm, AzCopyCommand{
    Verb:    AzCopyVerbCopy,
    Targets: []ResourceManager{src, dst},
    Flags:   CopyFlags{CopySyncCommonFlags: CopySyncCommonFlags{Recursive: pointerTo(true)}},
})
ValidateResource[ContainerResourceManager](svm, dst, definition,
    ValidateResourceOptions{validateObjectContent: true})
```

Utility map:

- Roots/accounts: `GetRootResource(svm, location, GetResourceOptions{PreferredAccount: pointerTo(PremiumPageBlobAcct)})`, `GetAccount(svm, PrimaryHNSAcct)`. Constants: `PrimaryStandardAcct`, `PrimaryHNSAcct`, `PremiumPageBlobAcct`, `PremiumFileShareAcct`, `PublicBlobAcct`.
- Definitions: `ResourceDefinitionService` / `ResourceDefinitionContainer` / `ResourceDefinitionObject`, `ContainerProperties`, `ObjectProperties`; `ContainerShouldExist` / `ObjectShouldExist` for negative tests; `ResourceDefinition.Hash()` for content-addressed reusable fixtures (see `zt_newe2e_public_access_test.go`).
- Subtrees: `ObjectResourceMappingFlat`, `ObjectResourceMappingFolder`, `ObjectResourceMappingParentFolder`, `ObjectResourceMappingOverlay`.
- Bodies: `NewRandomObjectContentContainer`, `NewZeroObjectContentContainer`, `NewStringObjectContentContainer`, `NewPartialSparseObjectContentContainer`, `SizeFromString`.
- Direct steps when definitions are too coarse: `ServiceResourceManager.GetContainer`, `ContainerResourceManager.GetObject/ListObjects`, then `Create/GetProperties/SetMetadata/SetObjectProperties/Delete/ListChildren/Exists/Download`, or `ResourceClient()` for the native SDK client.
- Variations: `ResolveVariation`, `NamedResolveVariation`, `ResolveVariationByID`, `svm.InsertVariationSeparator`, `svm.InvalidateScenario`.
- AzCopy: `RunAzCopy` + `AzCopyCommand` (`Verb`, `Targets`, typed `Flags` such as `CopyFlags`/`SyncFlags`/`RemoveFlags`, `Environment: &AzCopyEnvironment{...}`, `Stdout`, `ShouldFail`). Flag fields are pointers; only non-nil fields become CLI args.
- Auth: prefer `RemoteResourceManager.WithSpecificAuthType(...)` or `TryApplySpecificAuthType(rm, EExplicitCredentialType.SASToken(), svm, CreateAzCopyTargetOptions{SASTokenOptions: GenericServiceSignatureValues{ContainerName: ..., Permissions: ...}})`. Bare managers default to SAS.
- Stdout/state validators: `ValidateMessageOutput`, `ValidateContainsError`, `ValidateDoesNotContainError`, `ValidateSkippedSymlinksCount`, `ValidateSkippedSpecialFileCount`, `ValidateDryRunOutput`, `ValidateListOutput`, `ValidateJobsListOutput`, `ValidateStatsReturned`, `ValidateLogFileRetention`.
- Asserts/cleanup: `svm.NoError`, `Assert`, `AssertNow`, `Error`, `Skip`, `Log`; `svm.Cleanup`; `svm.UntrackCreatedResource` for fixtures that must survive teardown.

### Variation and dry-run contract

Each scenario first executes once as a **dry run** (`svm.t == nil`, mock resource managers, `RunAzCopy` returns nil), then once per variation for real.

- Never touch `svm.t` directly; use the asserter methods.
- Guard raw OS/SDK work with `if !svm.Dryrun()`, and do not dereference command output during a dry run.
- The variation ID is the call stack: calling `ResolveVariation` inside a loop gives one variation dimension, not N. Use `ResolveVariationByID` for stable IDs.
- Use `svm.InvalidateScenario()` for impossible combinations (e.g. source and destination both remote or both local), not `svm.Skip`; a skip during the dry run produces no variations.
- Only mark a suite as an early-run suite (`RegisterEarlyRunSuite`) when it must serialize before everything else; normal suites run in parallel.

## Running E2E

The framework never rebuilds AzCopy; always build first and point it at that binary.

```powershell
go build -o azcopy.exe
$env:NEW_E2E_AZCOPY_PATH = (Resolve-Path .\azcopy.exe)
$env:NEW_E2E_ENVIRONMENT = "AzurePipeline"   # required; enables workload identity
go test ./e2etest -run 'TestNewE2E/BlobTestSuite/Scenario_UploadPageBlob' -v -timeout 2h
```

- Whole suite: `-run 'TestNewE2E/<SuiteStructName>'`; all new suites: `-run 'TestNewE2E/.*'`; legacy framework: `-tags olde2etest`.
- Auth (one mode): dynamic ARM provisioning needs `NEW_E2E_SUBSCRIPTION_ID` plus SPN (`NEW_E2E_APPLICATION_ID`, `NEW_E2E_CLIENT_SECRET`, `NEW_E2E_TENANT_ID`); or static accounts via `NEW_E2E_STANDARD_ACCOUNT_NAME/KEY`, `NEW_E2E_HNS_ACCOUNT_NAME/KEY`, `NEW_E2E_PREMIUM_PAGE_ACCOUNT_NAME/KEY`, `NEW_E2E_PREMIUM_FILESHARE_ACCOUNT_NAME/KEY`. The registry requires at least one; tests needing another type fail.
- Azurite-backed tests need `azurite --silent --location <dir>` running (key is in `config.go`).
- `AZCOPY_E2E_LOG_OUTPUT` collects job logs; `AZCOPY_E2E_KEEP_FAILED_DATA=true` leaves failed data in place; `AZCOPY_E2E_TEST_SUMMARY_LOG` emits the legacy CSV coverage summary.
- Stress suite only registers with telemetry plus pre-generated stress fixtures (`NEW_E2E_TELEMETRY_*`, `NEW_E2E_TELEMETRY_STRESS_TEST_ENABLED=true`). Interactive tests are gated by `-run-interactive-test`.
- Missing/conflicting config is reported as a full list of `NEW_E2E_*` errors. Read it rather than guessing.

## Gotchas

- `CreateResource` tracks created resources and cleanup is LIFO; don't delete manually unless the test needs to observe deletion. Use `UntrackCreatedResource` for persistent fixtures.
- Expectation maps are fine (validators flatten them), but do not rely on map range order when deriving names or paths.
- A definition can be reused for creation and validation. Clear `Body` only when `validateObjectContent` is false.
- `GetAccount` panics on a dry run if the account is not registered, so make registry setup a prerequisite, not part of the scenario.
- `e2etest` is one Go package with many helpers: check for name collisions before adding a top-level identifier.
