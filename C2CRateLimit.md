# Rate Limiting Design — Blob→Blob, S3→Blob, OnPrem→Blob, OnPrem→AzureFiles, and AzureFiles→AzureFiles

**Status:** Draft, consolidated from `DESIGN_V4_DUAL_MODE.md` (V4) plus design review decisions (October–November 2026).

**Precedence:** where this document and V4 differ, this document wins. V4 sections that are still valid are reproduced verbatim in [Appendix A](#appendix-a--retained-v4-sections-verbatim). [Section 17](#17-v4-section-mapping) maps every V4 section to its status here.

**Scope of changes:** Blob→Blob rate limiting is redesigned. S3→Blob is a new requirement (§18) that reuses the Blob→Blob design. OnPrem→Blob rate limiting is applied at the Azure Blob target, not the on-prem source, and reuses the Blob→Blob target-side design. OnPrem→AzureFiles rate limiting is applied at the Azure Files target, not the on-prem source. AzureFiles→AzureFiles control (V4 §5.9) is retained, but now uses `GetShareStats` from both the source and the destination share (§19).

---

## Table of Contents

1. [Problem Statement](#1-problem-statement)
2. [Job Contract](#2-job-contract)
3. [Architecture Overview](#3-architecture-overview)
4. [Throttle Signals and Classification](#4-throttle-signals-and-classification)
5. [Rate Limiter Structure](#5-rate-limiter-structure)
6. [Start of Job](#6-start-of-job)
7. [Uncapped Jobs (Mode B)](#7-uncapped-jobs-mode-b)
8. [Capped Jobs (Mode A)](#8-capped-jobs-mode-a)
9. [Orchestrator Role and Mode Transitions](#9-orchestrator-role-and-mode-transitions)
10. [Storage Account Limits](#10-storage-account-limits)
11. [Account Metrics: Not Used](#11-account-metrics-not-used)
12. [High-Throughput Workers](#12-high-throughput-workers)
13. [Edge Cases](#13-edge-cases)
14. [Metrics and Observability](#14-metrics-and-observability)
15. [Configuration Reference](#15-configuration-reference)
16. [Simulation Results, Open Decisions, and Validation](#16-simulation-results-open-decisions-and-validation)
17. [V4 Section Mapping](#17-v4-section-mapping)
18. [S3→Blob Scenarios (New Requirement)](#18-s3blob-scenarios-new-requirement)
19. [AzureFiles→AzureFiles: Source and Destination Share Stats](#19-azurefilesazurefiles-source-and-destination-share-stats)
- [Appendix A — Retained V4 Sections (Verbatim)](#appendix-a--retained-v4-sections-verbatim)

---

## 1. Problem Statement

Customer jobs copy data across a shared, autoscaled worker pool. The scenarios covered here are:

| Scenario | Operations | Control |
|---|---|---|
| **Blob→Blob** | **Server-side copy only:** `PutBlockFromURL`, `PutBlobFromURL`. `Put Block List` commits block-based uploads. | This document, §2–§13 |
| **S3→Blob** (new) | **Server-side copy:** `PutBlockFromURL` / `PutBlobFromURL` with an S3 pre-signed URL as the source. **Client-side copy:** S3 `GetObject` (range) from source, then `Put Block` / `Put Blob` to target. `Put Block List` commits block-based uploads in both paths. | §18; reuses §2–§13 |
| **OnPrem→Blob** | Worker reads data from the on-prem source, then uploads it with `Put Block` / `Put Blob` to the target. `Put Block List` commits block-based uploads. | Apply Blob→Blob target-side control (§4–§13) to Azure Blob target ingress and transactions; do not rate-limit the on-prem source. |
| **OnPrem→AzureFiles** | Worker reads data from the on-prem source and uploads it to Azure Files. | Apply rate limiting to Azure Files target requests/share limits, using the destination share's `GetShareStats` (§19.6); do not rate-limit the on-prem source. |
| **AzureFiles→AzureFiles** | `PutRangeFromURL` (data), `GetProperties` (metadata) | V4 §5.9 (Appendix A.2), updated to use `GetShareStats` from both source and destination shares (§19) |

For OnPrem→Blob, the Azure Blob target account is the rate-limited resource. Only target-side signals (`dst.ingress`, `dst.ops`, `dst.partition`) drive control. The bandwidth bucket rate is the target ingress limit, and the ops bucket rate is the target transaction limit; there are no source-side signals or source-proxy streams. Source reads from on-prem storage are not admitted through either bucket. Tokens are taken before each `Put Block` or `Put Blob` attempt, including retries (§4.4), and `Put Block List` is ops-only. A target retry may re-read the range from the on-prem source; on-prem reads are not rate-limited, so this costs only local I/O.

For OnPrem→AzureFiles, the Azure Files destination is the rate-limited resource, controlled from the destination share's `GetShareStats` (§19.6). The on-prem source is not governed by the Azure Files share limiter; this direction is distinct from AzureFiles→AzureFiles control in V4 §5.9.

Cloud copies use two paths. Blob→Blob always uses the server-side path. S3→Blob uses either path, chosen per job by the copy engine (§18.1):

| Path | Used by | Data flow | Source call | Target call |
|---|---|---|---|---|
| **Server-side** (URL APIs) | Blob→Blob (always), S3→Blob | Storage reads the source directly; bytes don't pass through the worker | Done by the service on our behalf | `PutBlockFromURL` (+ `Put Block List`) or `PutBlobFromURL` |
| **Client-side** (streamed) | S3→Blob only | The worker downloads from S3 and uploads to the target | S3 `GetObject` with a range | `Put Block` (+ `Put Block List`) or `Put Blob` |

The target-side controllers are the same for both paths. The paths differ in where throttles appear (§4), in what a throttle costs (§4.4), and in admission: client-side S3-compatible reads are admitted to the provider-scoped request-rate limiter, and target writes are admitted to the shared buckets (§5.1, §18.1).

Each Blob→Blob job uses four account resources:
- **source account egress** (bytes/s)
- **source account transactions** (requests/s)
- **target account ingress** (bytes/s)
- **target account transactions** (requests/s)

Default account limits can be raised through Azure Support. No API exposes an account's actual limits (§10).

Design goals:
1. **Capped jobs** start paced at the customer's configured bandwidth. With `AdaptiveBelowCap` they never exceed it; with `AdaptiveCap` (default) they may exceed it only after verified no-throttling at the configured ceiling (§8.4).
2. **Uncapped jobs** run as close as possible to the account's *actual* limits, not to regional defaults.
3. **Minimize slowdown when nothing is throttling:** adaptive rate buckets are bypassed when inactive; measure the no-throttle overhead against the existing 1% target (§12).
4. **Coordination through Cosmos DB**, which is already in the infrastructure. No Redis, and no Cosmos calls on the per-request path.

---

## 2. Job Contract

The job contract defines Mode A's bandwidth and ops ceilings. Customers can provide explicit `jobRate` and `jobRps` values, or select the provider-default profile in §8.1 to initialize those ceilings from the static defaults. The control-plane interface also supports versioned runtime updates to the proactive bandwidth and ops settings (§2.1).

| | Capped (Mode A) | Uncapped (Mode B) |
|---|---|---|
| Customer input | Explicit `jobRate` (bytes/s) and optional `jobRps`, or the provider-default profile; `throttlePolicy` | None |
| Promise | `AdaptiveCap` (default): the job starts at its active bandwidth and ops ceilings, may exceed them only after verified no-throttling at the ceilings, and may go below them on throttling. `AdaptiveBelowCap`: the job never exceeds its active ceilings. Provider defaults are the initial ceilings unless updated at runtime. | The job runs as close as possible to the binding account limit (source egress, target ingress, or transactions) |
| Normal operation | FixedShare: each worker paces at its share of the active bandwidth and ops ceilings | Starts unpaced; adaptive control only after confirmed throttling |
| No throttling at the ceiling | `AdaptiveCap`: after verified quiet with the share fully used, probe above the share (§8.4). `AdaptiveBelowCap`: stay at the share. | Not applicable (already unpaced) |
| On sustained throttling | Both policies: adaptive control (AIMD) below the share. `AdaptiveCap` (default) may later probe back above it; `AdaptiveBelowCap` (opt-in) recovers at most to the share. | Per-dimension adaptive control (AIMD) |
| Regional default limits | Used only when the provider-default profile is selected; otherwise registration-time warning only | Never used as a ceiling or target |

Operating states (chosen by the system, never by the customer):

```
Uncapped:  UNCAPPED ⇄ CAPPED                      (per controller, whole job)
Capped:    FixedShare ⇄ Adaptive                  (per worker, per controller; AdaptiveCap: Adaptive may be
                                                   above or below the share; AdaptiveBelowCap: Adaptive ≤ share)
```

Mode B's internal **CAPPED** state is a pacing state. It isn't the Mode A contract.

### 2.1 Runtime hook for Mode A proactive rate updates

Reserve a control-plane hook with the conceptual signature:

```text
UpdateJobProactiveLimits(jobId, bandwidthBps?, opsPerSecond?, expectedConfigVersion)
```

The hook updates one or both Mode A proactive ceilings. At least one dimension must be supplied; omitted dimensions remain unchanged, and supplied rates must be positive. `expectedConfigVersion` provides compare-and-swap semantics so concurrent or stale updates cannot silently overwrite newer settings. A stale version or invalid rate is rejected without changing the active contract. Success returns the new version only after all active participants have applied it.

A runtime update changes the customer's active bandwidth and/or ops ceiling. Adaptive throttling changes the operating rate around those ceilings (below them, or above them under `AdaptiveCap`) and must not mutate them. Updates are control-plane operations, never per-request calls.

**Application across workers:**

- Persist the updated ceilings and version in job-config, then publish the version to all active workers/replicas.
- Do not report the update as effective until all active participants have applied it. During a decrease, limit aggregate grants to the new ceilings (or pause new admissions) while participants converge; clamp existing token balances and leases, and drain or account for requests already in flight before acknowledging the new ceiling.
- During an increase, keep the old aggregate ceiling until the new version is applied, then grant the newly available share. In FixedShare, the updated share becomes the proactive target.
- **Adaptive controllers (`AdaptiveBelowCap`):** the AIMD rate remains bounded by the updated share and probes upward to it.
- **Adaptive controllers (`AdaptiveCap`):**
  - If the controller had a qualifying throttle within the last `probeReset` (§7.5), keep its AIMD rate, clamped to at most the new share, and set `wmax` to the new share. The account is already pushing back, so an increase doesn't jump into it.
  - Otherwise, including a controller that was probing above the old share, return to FixedShare at the new share. Probing above it resumes only after the verified-quiet rule in §8.4. A decrease therefore takes effect immediately, even for a controller that was above its old share.
- A participant that cannot apply or renew the active version must self-fence or stop admitting work. Report propagation failures explicitly; do not silently retain a stale rate.

Updates do not change Mode A/Mode B, `throttlePolicy`, or the selected provider profile. Setting zero is invalid; switching to uncapped operation is not part of this hook.

---

## 3. Architecture Overview

```
┌───────────────────────────────────────────────────────────────────────────────┐
│ Orchestrator                                                                   │
│  • registers contract; applies versioned Mode A rate updates (§2.1)            │
│  • collects throttle events (side, dimension, prefix) → reporting, alerts      │
└──────────────┬────────────────────────────────────────────────────────────────┘
               │ job-config / job-state / membership / leases
               ▼
┌───────────────────────────────────────────────────────────────────────────────┐
│ Cosmos DB  container: bandwidth-management   partition key: /jobId             │
│  job-config │ job-state │ membership (Mode A small scale) │ leases (high scale)│
│  heartbeats │ throttle events (TTL) │ usage metrics (TTL)                      │
└──────────────┬────────────────────────────────────────────────────────────────┘
               │ startup reads / Mode A poll
               │ — never on the per-request path
               ▼
┌───────────────────────────────────────────────────────────────────────────────┐
│ Worker pool (autoscaled; replicas host one or more workers)                    │
│  per job, per worker:                                                          │
│   classifier → counters → controllers (bandwidth, ops) → token buckets (2)     │
│   range-size adapter · hot-prefix handler · retry with full jitter             │
└───────────────────────────────────────────────────────────────────────────────┘
```

Key decisions:
- **In-band control.** Rate decisions come from responses to the counted copy and enumeration operations (§4.1), not from Azure Monitor. Source and target account metrics are never read for rate limiting (§6, §11).
- **Coordination differs by mode.** Capped jobs coordinate shares through Cosmos (membership document, or rate leases at high scale). Uncapped jobs have no coordination on the request path; workers read job-state at startup.
- **Cosmos documents.** V4's Cosmos data model (Appendix A.1) is kept, with the **job-state** document (§7.6) and the **membership/lease** documents (§8.2–§8.3).
- **Phase 2 observation wiring is passive.** Each transfer job manager owns a `RateLimitAccounting` instance in its context. Annotated Azure SDK calls, including Blob and Azure Files copy data requests, are observed by a per-retry pipeline policy; S3 calls are observed by a transport wrapper so SDK retries are counted as separate HTTP attempts. All S3 providers use one shared rate-limit classification profile; the S3 URL provider kind remains available for AWS-only prefix grouping. Enumeration contexts share the job accounting and infer endpoint, side, provider, operation, and prefix for each request (§7.7). Azure Files retains its existing stats-assisted controller; shared observation does not replace that enforcement path. The observer restores error bodies before returning them to the SDK. No pacer, admission, retry, or controller behavior changes in this phase.
- **Phase 3 evidence pools remain passive.** Each participant's accounting keeps non-overlapping per-stream response windows, closes them on the first one-second tick with at least 20 eligible responses or after five seconds, and marks a pool qualifying only at 20 responses, three throttles, and a ratio strictly above 1%. Unknown outcomes are excluded from the denominator and prevent quiet evidence; pending attempts and transport failures also prevent quiet. Closed windows are retained for 30 seconds, with a 4,096-stream cap; overflow is exposed as evidence loss rather than quiet. A cancellable accounting context advances pools once per second. With adaptive control off (the default), these pools do not drive controllers.
- **Phase 4 work accounting remains passive.** Each observed attempt records offered units when its response or transport failure is observed; a successful response also records goodput. Both are assigned to the attempt's completion second, so retries that finish later are charged to that later interval. A bounded 32-second per-key ring retains offered and goodput rates; incomplete or overwritten intervals are explicitly marked incomplete, never zero. Client-side S3 reads contribute provider-scoped request units only; target writes contribute bytes and ops, while server-side source-proxy evidence does not create duplicate work. Response windows now use whole-second boundaries so their rates can be queried over the same interval. Work accounting remains local to each accounting instance; it is measured only by the Phase 4 adaptive controllers.
- **Phase 4 adaptive controllers are worker-local and env-gated.** `AZCOPY_RATE_LIMIT_ADAPTIVE` selects `off`, `shadow`, or `enforce` (default when unset); an empty value means `off`, and an invalid value logs a warning and falls back to `off`. In `shadow` and `enforce`, each job's accounting (shared by its copy and enumeration participants in the same process) runs one bandwidth controller, one shared Blob ops controller for enumeration and copy requests, and one request controller per S3 source endpoint, on the existing one-second evidence tick (§7.3–§7.7). `shadow` computes and logs decisions but leaves admission unlimited; `enforce` also applies the rate to a per-controller debt-based admission bucket checked before every HTTP attempt, including SDK retries (§5.5). Controllers do not coordinate across workers. The range-size adapter (§5.3) is deferred to the final phase: until then, copy-origin Blob ops throttling drives the shared ops controller directly (lowering request rate, and with it bytes per second). Blob copy partition throttling drives per-prefix controllers that pace only the hot prefix (§5.4); the rest of the hot-prefix handler is deferred to the final phase. Azure Files keeps its existing controller.
- **Observation is not reporting.** Phases 2–4 populate worker/participant-local snapshots only. They do not publish counters or combine participant snapshots; distributed control remains a later stage.
- **Observation traces are bounded.** The first annotated request for each participant logs an activation message at info level. Annotation and observer failures share a process-wide warning budget of one per minute; the next warning includes the number suppressed. Routine HTTP attempts and throttle responses stay in the local counters, not the observation log.

---

## 4. Throttle Signals and Classification

### 4.1 Scope
Responses to data-moving copy operations and job enumeration APIs are counted. Enumeration is request work, not copied data: it consumes ops tokens but no copy-bandwidth tokens.

| Path | Counted operations | Side |
|---|---|---|
| Server-side (Blob→Blob, S3→Blob) | `PutBlockFromURL`, `PutBlobFromURL` | Target. A source failure arrives wrapped in `CannotVerifyCopySource` (§4.2; S3 per §18.4). |
| S3→Blob, client-side | S3-compatible `GetObject` (range read) | Source. Classified per §18.4. Admitted to the provider-scoped request-rate limiter (§18.1). |
| S3→Blob client-side, OnPrem→Blob | `Put Block`, `Put Blob` | Target |
| All Blob targets | `Put Block List` | Target. Counted for ops only (no data bytes). |
| OnPrem→Blob | (source read) | Not counted. Only the target operations above are counted. |
| Azure Blob enumeration | `List Blobs` (flat or hierarchical), `List Containers`, when used by the job | The account being enumerated: source or target. Counted for ops only. |
| S3 enumeration | `ListObjectsV2`, legacy `ListObjects`, `ListObjectVersions`, when used by the job | Source (S3). Counted for ops only; S3 classification follows §18.4. |

In the client-side path (S3→Blob only), the side comes from **which call failed**: an S3 `GetObject` failure is source-side and a `Put` failure is target-side. No wrapper is involved. For enumeration, attach the provider, account or bucket, side, operation, and requested prefix to each call; a listing response is direct, never a wrapped copy-source response. Container listings have account scope rather than blob-prefix scope.

Count each page request and each retry as an attempt, not each returned object. Record successful and throttled attempts so the enumeration throttle ratio has its own denominator (§4.3.1). Evaluate enumeration separately from copy requests using the sample-pooling and qualification rules in §7.3; a high copy rate must not dilute listing throttles. Keep enumeration goodput in requests/s, not bytes/s.

Enumeration throttling drives the shared ops controller (account transaction limits) or provider-scoped request-rate control (including a verified hot prefix), never the copy-bandwidth controller (§5.1.2). Increasing copy range size cannot reduce list requests; enumeration therefore bypasses the range-size-first response (§5.3). Properties and other metadata operations remain log-only in this Blob/S3 scope. AzureFiles enumeration and metadata behavior remains as in Appendix A.2, with the two-share accounting in §19.3.

### 4.2 Error codes and messages
Microsoft's common REST API error reference documents four `ServerBusy` (503) messages:

| HTTP | Code | Message | Meaning |
|---|---|---|---|
| 503 | `ServerBusy` | Ingress is over the account limit. | Account ingress limit |
| 503 | `ServerBusy` | Egress is over the account limit. | Account egress limit |
| 503 | `ServerBusy` | Operations per second is over the account limit. | Account transaction limit |
| 503 | `ServerBusy` | The server is currently unable to receive requests. Please retry your request. | Generic (often a hot partition) |
| 500 | `OperationTimedOut` | The operation could not be completed within the permitted time… | Timeout |
| 500 | `CannotVerifyCopySource` | Could not verify the copy source within the specified time… | Copy-source failure (wraps the source error) |

For the server-side URL APIs, from version **2024-02-04**, a source-side failure includes `CopySourceStatusCode`, `CopySourceErrorCode`, and `CopySourceErrorMessage` in the XML body. It also includes `x-ms-copy-source-status-code` and `x-ms-copy-source-error-code` headers. The source *message* is only in the body.

For the client-side S3 path, the S3 source returns its own errors directly on the `GetObject` response; classify them per §18.4.

**Requirements:**
- Send `x-ms-version` **2024-02-04 or later** on the URL APIs.
- 429 is **not** documented for Blob. Treat it as unverified. If observed, classify it the same as 503.

### 4.3 Classification table

| Response | Side | Dimension | Key | Drives control? |
|---|---|---|---|---|
| Target call (`PutBlockFromURL`, `PutBlobFromURL`, `Put Block`, `Put Blob`, `Put Block List`): 503 `ServerBusy` "Ingress is over…" | Target | Bandwidth | `dst.ingress` | Yes (bandwidth controller) |
| Target call: 503 `ServerBusy` "Operations per second…" | Target | Ops | `dst.ops` | Yes (range size first, then ops controller) |
| Target call: 503 `ServerBusy` generic | Target | Partition | `dst.partition` | Prefix handling; widespread persistent copy throttling may escalate (§5.4) |
| Target call: 503 `ServerBusy` "Egress is over…" | Target | Egress | `dst.egress` | No. Our writes don't use target egress; alert only. |
| Target call: 500 `OperationTimedOut` | Target | Timeout | `dst.timeout` | No. Backoff and latency tracking. |
| URL API: 500 `CannotVerifyCopySource`, source 503 "Egress is over…" | Source | Bandwidth | `src.egress` | Yes (bandwidth controller) |
| URL API: 500 `CannotVerifyCopySource`, source 503 "Operations per second…" | Source | Ops | `src.ops` | Yes (range size first, then ops controller) |
| URL API: 500 `CannotVerifyCopySource`, source 503 generic | Source | Partition | `src.partition` | Prefix handling; widespread persistent copy throttling may escalate (§5.4) |
| URL API: 500 `CannotVerifyCopySource`, source 500 | Source | Timeout | `src.timeout` | No. Backoff and latency tracking. |
| URL API: 500 `CannotVerifyCopySource`, no usable source status | Source | Unknown | `src.unknown` | No specific throttle. Record unknown, back off, and retry; it is not quiet evidence. |
| URL API: 500 `CannotVerifyCopySource`, source 403/404 | Source | — | — | No. Not a throttle (auth or missing blob). |
| Azure Blob enumeration: 503 `ServerBusy` "Operations per second…" | Enumerated side | Ops | `src.ops` or `dst.ops` | Yes (shared ops controller directly; no range growth, §5.1.2) |
| Azure Blob enumeration: 503 `ServerBusy` generic or unrecognized message | Enumerated side | Partition | `src.partition` or `dst.partition` | Per-prefix pacing only (§5.4); do not infer a bandwidth limit |
| Azure Blob enumeration: 503 `ServerBusy` naming ingress or egress | Enumerated side | Bandwidth diagnostic | Side's `ingress` or `egress` key | No copy-bandwidth cut from listing alone; backoff and report |
| Azure Blob enumeration: 500 `OperationTimedOut` | Enumerated side | Timeout | `src.timeout` or `dst.timeout` | No. Backoff and latency tracking. |
| Azure Blob enumeration: 403/404 | Enumerated side | — | — | No. Report auth or missing-resource errors; not a throttle. |
| S3-compatible request: 429 | Request side | Request-rate | `src.ops` or `dst.ops` | Yes (provider-neutral request-rate handling, §18.5) |
| S3-compatible request: 503 with a recognized throttle error code | Request side | Request-rate | `src.ops` or `dst.ops` | Yes (provider-neutral request-rate handling, §18.5) |
| S3-compatible request: 503 with any other or missing error code | Request side | Unknown | `src.unknown` or `dst.unknown` | No. Record separately; not a throttle or quiet sample. |

Classifier rules:
- Match messages case-insensitively on known substrings.
- For Azure Blob, log unrecognized throttle messages and count them as `*.partition`, the generic case for that side. S3-compatible 503s use the provider-neutral status/code rules below instead.
- A parse failure must never be treated as "no throttle".
- For S3-compatible providers, every 429 is a request-rate throttle. A 503 is a throttle only when its error code matches the shared S3-compatible throttle-code list in §18.4; otherwise classify it as unknown. Do not treat an unrecognized 503 as quiet evidence.
- Dispatch S3-compatible responses to §18.4. For Azure enumeration, use the enumerated account's side and the enumeration rows above before applying the copy-operation classifier below. Unknown listing prefixes use account-scoped enumeration request pacing, never an invented blob prefix.

The following pseudocode applies only to Azure Blob responses; S3-compatible responses use the status/code rules above.

```go
func classify(op Op, resp *Response) (key string, isThrottle bool) {
    side, status, msg := "dst", resp.Status, resp.ErrorMessage
    if resp.ErrorCode == "CannotVerifyCopySource" {       // server-side path: wrapped source error
        side, status, msg = "src", resp.CopySourceStatus, resp.CopySourceErrorMessage
        if status == 403 || status == 404 { return "", false }
        if status == 0                    { return side + ".unknown", false }
        if status == 500                  { return side + ".timeout", false }
    }
    switch {
    case status == 500:                                return side + ".timeout", false
    case status != 503 && status != 429:               return "", false
    case contains(msg, "ingress is over the account"): return side + ".ingress", true
    case contains(msg, "egress is over the account"):  return side + ".egress", true
    case contains(msg, "operations per second"):       return side + ".ops", true
    default:                                           return side + ".partition", true
    }
}
```

The classifier's `isThrottle = false` is not a success or quiet indicator. In particular, `*.unknown` must be tracked separately from both successful responses and classified non-throttle failures (§4.3.1).

### 4.3.1 Response counters and denominators

These are **worker-local, per-job** control counters. Group observations by endpoint (Azure account, S3-compatible bucket, or provider endpoint where the limit is endpoint-scoped), side (`src` or `dst`), traffic class (`copy` or `enumeration`), path (client-side copy, server-side URL copy, or direct listing), and controller dimension. Prefix-scoped samples are used only when the provider documents or observed evidence justifies prefix-level control. Retain the operation and status for diagnostics. Copy and enumeration, and client-side and server-side copy, have separate samples.

| Stream | Eligible response observations |
|---|---|
| Client-side source copy | Direct S3-compatible `GetObject` responses (S3→Blob only), kept at provider-documented/verified scope; AWS may use per-prefix samples (§18.5). |
| Client-side target copy | Direct `Put Block` / `Put Blob` responses; include `Put Block List` for ops, not bandwidth. |
| Server-side source copy | **Proxy:** the outer `PutBlockFromURL` / `PutBlobFromURL` response for each URL-copy attempt. Use the wrapped source status only to identify a source throttle. |
| Server-side target copy | The outer URL-copy response; also include `Put Block List` for ops, not bandwidth. |
| Enumeration | Direct page responses for the enumerated endpoint and side; listing has ops/scope samples only, never bandwidth samples. S3-compatible listing and copy-read samples remain separate. |

For each applicable stream and dimension, keep:

- `responses`: completed HTTP responses whose outcome can be classified, including successes, recognized throttles, and other classified failures such as 403, 404, or `OperationTimedOut`. Count an attempt once in that stream when its response arrives; count every retry separately. A list page is one attempt regardless of object count.
- `successes`: successful responses, for diagnostics. A success contributes to the denominator for each applicable dimension but is not labeled as an egress, ingress, or ops throttle. A server-side source-proxy success means the **outer URL request** succeeded; it is not a separately observed source response.
- `throttles`: responses classified into that stream's specific side and dimension (§4.3); generic partition and S3 signals follow their own routing rules. A response contributes at most one primary throttle classification. In particular, a wrapped source throttle is not also a target throttle or target timeout.
- `unknown`: responses whose outcome cannot be classified, such as a `CannotVerifyCopySource` response with no usable source status or an S3-compatible 503 without a recognized throttle code. Record and report them separately; do not count them as success, as a specific throttle, or in the affected control denominators. They cannot establish a quiet interval. An Azure Blob 503 with an unrecognized message remains a generic partition throttle. Transport failures without an HTTP response are recorded separately and are not response samples.

For a stream with `D = responses` and `T = throttles` for the dimension:

```text
streamRatio = T / D
qualifies   = D >= 20 AND T >= 3 AND streamRatio > 0.01
```

`D = 0` has no ratio. A pool with fewer than 20 eligible responses is **insufficient**, not a zero ratio (§7.3). The response counts used for a ratio are not the controller's offered rate or goodput.

A response can be eligible for both bandwidth and ops denominators, but increments only the numerator for its primary throttle classification. Other classified failures remain in the denominator rather than being mistaken for successes; their volume must be reported because they can dilute the throttle ratio.

A URL-copy response is one actual target HTTP observation and may also be used as one **source proxy opportunity**; it is not evidence that a separately observed source request succeeded. The proxy denominator includes classifiable URL-copy responses even when the target may have rejected a request before reading the source, so it can dilute a source ratio. Source service-side request counts and exposure are unverified (§16.3). Never add the source-proxy and target denominators together as if they were disjoint requests.

### 4.3.2 Combining signals for a controller

At each worker tick, route each newly closed, qualifying stream to the applicable controller: `src.egress` and `dst.ingress` to bandwidth; `src.ops` and `dst.ops` to ops; and partition/S3 signals to their documented or verified scope handler or the explicitly applicable escalation rule. Enumeration never supplies a bandwidth signal. Copy-origin ops signals are excluded from the shared ops controller during the range-growth window (§5.3); enumeration ops signals remain eligible.

For each controller, let `Q` be its newly closed qualifying streams at this tick:

```text
controllerRatio = max(streamRatio for stream in Q)
```

If `Q` is empty there is no qualifying ratio or decrease decision for that tick; this alone does not establish quiet. Do **not** sum side ratios, numerators, or denominators, and do not pool copy with enumeration. The controller applies at most one trip/decrease decision for the tick, subject to debounce (§7.4), even if several sides qualify. Separate bandwidth and ops controllers can each react in the same tick.

The trip gates use the time coverage of these independently evaluated streams (§7.3). For a selected maximum ratio, use the same stream's pool time span to measure controller goodput and offered rate across **all** relevant admitted work (§5.1.2), not just the selected side. If maxima tie, select the longest pool, then the pool with more responses, then the lexically first stream key; this makes the measurement interval deterministic.

For job-level reporting only, combine raw numerators and denominators across workers **within the same stream key and reporting time window**, and report `sum(T) / sum(D)` with the counts. Keep sides, paths, and enumeration separate; report no ratio when `sum(D) = 0`. Never feed that job-level ratio back into worker-local control or average worker percentages.

**Example: client-side S3-compatible→Blob throttles.** In one second, 100 source reads produce 85 successes and 15 request-rate throttles; the 85 successful reads produce 85 target writes, of which 75 succeed and 10 report `dst.ingress`. With no other outcomes or retries:

| Stream | Throttles / responses | Ratio | Controller |
|---|---:|---:|---|
| S3-compatible source reads (provider scope) | 15 / 100 | 15% | Request-rate controller (§18.5) |
| Target writes | 10 / 85 | 11.8% | Bandwidth controller |

S3 reports no egress signal (§18.4), so the bandwidth controller sees only the target stream, **11.8%**. It never adds the S3 ratio, and never forms 25 / 185. If all successful writes are 8 MiB, copy goodput for this example is 75 × 8 = 600 MiB/s, counted once at the target, not 85 source successes plus 75 target successes. A severe trip uses 0.95 × goodput after the trip gate is met.

**Example: simultaneous server-side bandwidth throttles.** One worker admits 100 `PutBlockFromURL` attempts for 8 MiB ranges and receives all responses in the same one-second pool. Assume no retries, other errors, unknown source statuses, or requests crossing the pool boundary:

| Outer URL-copy response | Count | Classification |
|---|---:|---|
| Successful target response | 75 | Copy success |
| 500 `CannotVerifyCopySource` wrapping source 503 `ServerBusy` with an egress-limit message | 15 | `src.egress` |
| Target 503 `ServerBusy` with an ingress-limit message | 10 | `dst.ingress` |

| Bandwidth stream | Throttles / eligible responses | Ratio |
|---|---:|---:|
| Source proxy | 15 / 100 | 15% |
| Target | 10 / 100 | 10% |

Both denominators use the 100 classifiable outer responses. The target stream includes the 15 wrapped source failures as classified responses, but not as target throttles or timeouts. The source stream includes the 10 target throttles as proxy opportunities, even though the target might have rejected them before contacting the source. Its 75 proxy successes mean the outer requests succeeded, not that 75 separate source responses were observed. Actual source error details and messages must be verified (§16.3).

Both pools qualify; the bandwidth controller selects **max(15%, 10%) = 15%**, not their sum or a ratio formed by adding the two denominators. Offered bandwidth, counting each admitted range once, is 100 × 8 = 800 MiB/s, and successful target copy goodput is 75 × 8 = 600 MiB/s. If an initially UNCAPPED bandwidth controller sees these same qualifying ratios for three consecutive one-second pools, the > 10% fast trip fires after the third pool (§7.3). Using the selected pool's 600 MiB/s goodput, its severe-trip seed is 0.95 × 600 = **570 MiB/s**. One such pool alone does not satisfy the three-second trip; an already adaptive controller can decrease on a qualifying severe signal subject to debounce (§7.4).

### 4.4 Retries
- Every throttled request is retried with **full jitter**: `sleep = rand(0, min(cap, base × 2^n))`.
- `Retry-After`, when present, is a **minimum**, with random spread added on top.
- Retries go through the token buckets like any other request.
- Enumeration retries reacquire one ops token and any applicable enumeration prefix token, with no copy-bandwidth charge. Retry the failed page using its continuation token; do not restart enumeration or advance to the next page until that page succeeds.
- **Throttle cost differs by path:**
  - **Server-side:** a throttled request carries no data, so it wastes only a request and some latency.
  - **Client-side (S3→Blob):** a throttled `Put Block`/`Put Blob` has already sent its body, so the upload bandwidth is wasted and the retry sends it again. A throttled S3 `GetObject` may have transferred part of the range.
- **Client-side retry rule (S3→Blob):** the downloaded range buffer is released as soon as the `Put` body has been fully sent. A target retry re-reads the range from S3 with a new `GetObject`, admitted to the source provider's request-rate scope (§18.1). This keeps buffer ownership simple (no buffer is held across retries, so there is no leak risk) at the cost of one extra S3 GET and one range of source egress per target retry. That cost is roughly proportional to the target retry ratio: about 2% extra reads at a 2% target throttle ratio, and about 25% at a severe 25%. The extra reads are admitted and counted, so control stays correct; AWS egress charges apply only when the source is AWS. Track them with `bw.worker.s3_reread_total` (§14).
- **OnPrem→Blob:** a target retry may re-read the range from the on-prem source. On-prem reads are not rate-limited.

---

## 5. Rate Limiter Structure

### 5.1 Two token buckets, two controllers
For server-side copy (Blob→Blob, S3→Blob), each range moves the same bytes out of the source and into the target, and costs one source transaction and one target transaction: the copy-source read (source side to be verified, §16.3) and the `PutBlockFromURL`/`PutBlobFromURL`. For client-side S3→Blob and OnPrem→Blob, the shared buckets govern only the Azure target; S3-compatible reads are governed by the provider-scoped request-rate limiter (§18.5), and on-prem reads are not limited.

Four separate buckets would always take identical amounts, and only the stricter limit in each pair would matter. So the hot path uses **two** buckets:

| Bucket | Rate | Cost per range | Driven by |
|---|---|---|---|
| **Bandwidth** | min(source egress limit, target ingress limit) | Range size (bytes) | Qualifying `src.egress` or `dst.ingress` signals; combine by maximum (§4.3.2) |
| **Ops** | min(source ops limit, target ops limit) | 1 per range (or a weight if one side counts differently), plus 1 per blob for `Put Block List` | Qualifying `src.ops` or `dst.ops` signals; combine by maximum (§4.3.2); copy range growth first |

- **Admission point:** every HTTP attempt is admitted before it is sent, including retries.
  - **Server-side:** each `PutBlockFromURL`/`PutBlobFromURL` attempt takes range bytes and one ops unit.
  - **Client-side S3→Blob and OnPrem→Blob:** each `Put Block`/`Put Blob` attempt takes range bytes and one ops unit.
  - **Client-side S3-compatible `GetObject`:** takes only a source request-rate token at the provider's configured scope, never a shared bandwidth or ops token. The source read and Azure write are separate requests admitted to separate limits, so a range is never charged twice in the shared buckets (§18.1).
- **Enumeration admission:** each page attempt takes one ops token from the shared ops bucket when that bucket is active (including an explicit or provider-default job ops ceiling), plus a scope token only when provider-specific listing pacing is configured. It takes no bandwidth token. There is no reserved listing share (§5.1.2). Enumeration-only workers must participate in the job's ops admission rather than creating an independent allowance.
- **Controllers:** one per bucket, running once per second off the request path.
- **Side labels:** successes, other outcomes, and classified throttles are tracked in separate side/traffic streams (§4.3.1), so a throttle can be attributed without treating a successful response as a limit classification.
- **Convergence:** either side can pace the shared controller, so probing and cuts can track a change in the binding side. Convergence to the actual stricter limit is not guaranteed when signals are unobservable, diluted by a source proxy, or insufficient for the sample threshold.
- **UNCAPPED controller:** its rate bucket is bypassed.
- **Bucket implementation:** lazy, clock-based refill with fractional balances. Bandwidth capacity is max(0.2 s × rate, one range); the ops parent capacity is max(0.2 s × rate, the largest admitted ops weight). Copy and listing draw from the same ops bucket with no reserved share (§5.1.2). Admission has a lock-free fast path when no bucket or prefix limiter is active, a short critical section that debits all applicable budgets together when one is, and a single dispatcher that wakes queued requests without a timer per request (§12.1).

### 5.1.1 Client-side path specifics (S3→Blob)
- **Worker network is part of the supply.** Each byte crosses the worker's network twice: in from S3, out to the target. Worker supply ≈ min(NIC in, NIC out, concurrency × range ÷ latency).
- **Latency covers both legs.** For Little's law, use S3 `GetObject` time + `Put` time, or overlap the legs with a pipeline (download range *n + 1* while uploading range *n*).
- **Work is charged on completion.** Each HTTP attempt's offered units, and its goodput if successful, belong to the whole-second interval in which the observer receives its response (or transport failure). A failed target `Put` in one second and its successful retry in a later second therefore produce offered bytes in both seconds and byte goodput only in the retry's second. The source `GetObject` is independently counted as one provider-scoped request when its response arrives; its range bytes are not bandwidth goodput. The source and target legs are never combined into one rate.
- **Memory bounds in-flight work.** Buffered bytes ≈ in-flight ranges × range size, bounded by the copy engine's existing memory (cache) limiter. Cap in-flight ranges at memory budget ÷ range size. A buffer is released once its `Put` body has been sent (§4.4).
- **Read-ahead.** Shared bandwidth tokens are taken at the `Put`, not at the S3 read, so prefetch can run ahead of the bandwidth rate until the memory limiter is full. That is a one-time burst of at most the memory budget; after it, S3 reads track Azure writes. The bandwidth rate therefore governs bytes written into Azure (§18.8).
- **Scoped source waits.** Waiting for a provider-scoped S3 request token happens during prefetch, on the copy engine's transfer-initiation workers. If prefix pacing is enabled, limit initiators waiting on one paced prefix (default ¼ of the initiation pool, §15.4) so a hot prefix can't stall other work.
- **Throttles are costlier here** (§4.4), so a low throttle ratio matters more than in the server-side path. The same controllers apply.

### 5.1.2 Enumeration and the shared ops bucket
Enumeration uses the shared ops budget. There's no reserved listing share, no separate account-level enumeration controller, and no additional account capacity. Limits are handled at the scope where they occur:

| Signal | Scope of the limit | What reacts |
|---|---|---|
| Azure enumeration `*.ops` | Account transaction limit, shared with copies | Shared ops controller, directly. No range growth (§5.3). |
| Azure enumeration `*.partition` | Hot listing prefix | Per-prefix limiter (§5.4) |
| S3-compatible enumeration `src.ops` | Provider-documented scope; otherwise bucket/endpoint | Request-rate controller (§18.5); use prefix scope only when documented or verified |

- **Shared ops bucket, no reservation:** each enumeration page attempt, including retries, takes one ops token from the same parent ops bucket that copy ranges, `Put Block List`, and their retries use. No fraction of the ops rate is reserved for listing, and copy is never held back from capacity that listing isn't using. `R` is the active adaptive ops rate. Under `AdaptiveBelowCap` it is limited by the participant's share of the active job ops ceiling (`jobRps` or the provider-default ceiling); under `AdaptiveCap` it starts at that share and may go above it (§8.4). `jobRate` remains a byte limit and is not charged for listing.
- **No enumeration-completion coordination:** because nothing is reserved for listing, workers don't need to learn when job-wide enumeration has completed. Rate limiting needs no completion barrier, completion event, outbox, or fan-out.
- **Local scope:** enumeration must run through a participating worker or replica's ops limiter, and enumeration-only participants count in any active job ops-share allocation. Any job-wide ops ceiling, whether explicit or provider-default, requires coordinated ops shares across all participants (§8.3).
- **Dispatch:** listing and copy requests wait in one FIFO queue for the parent ops bucket, with no class priority. A prefix in backoff or waiting for its prefix limiter must not sit at the head of the queue; other ready requests may proceed. Acquire the required parent and prefix tokens together at dispatch, or release any provisional reservation before waiting. Don't hold tokens, a scheduler lock, or an occupied in-flight slot during retry backoff. A dispatched attempt consumes its tokens even if it later fails; each retry obtains new tokens.
- **Unpaced ops:** if neither an adaptive ops limit nor an explicit/provider-default ops ceiling is active, listing and copy aren't paced by ops; prefix handling still applies.
- **Rate changes:** recompute the parent refill rate when `R` changes. Clamp the balance to the new capacity and preserve the bucket's burst bound; don't create tokens merely because `R` increases. In-flight requests aren't preempted. If an active controller supplies a nonpositive rate, surface an error and don't bypass the bucket; the zero-goodput seed remains unresolved (§7.4).
- **Listing under copy load (accepted trade-off):** when copy saturates the ops rate, listing competes for tokens on equal terms and can be slowed, which can delay discovering more work. This is accepted in exchange for never holding back copy capacity. Monitor listing wait time (§14).
- **Ops units and goodput:** use the ops bucket's admission units, not a sum of the source and target HTTP responses. In client-side S3-compatible→Blob, the S3 `GetObject` and the `Put` are separate work streams for separate limits: the GET counts one provider-scoped source request unit and the `Put` counts its bytes and ops in the target's shared controller. Credit each once in its own controller, and never add them together. Each retry is a separate attempt and is assigned to the whole-second interval when its response or transport failure is observed. A successful response contributes its admission weight to goodput in that same interval; failed attempts contribute offered load only. Enumeration pages and `Put Block List` count ops but no bytes. If a range is weighted because one admission represents more than one transaction against the same limit, use that weight consistently. Count the same hypothetical units when the ops bucket is bypassed. Bandwidth goodput counts successful target copy bytes once, not source-read bytes or both legs.
- **Interval alignment and completeness:** work history uses 32 one-second buckets per local accounting instance. Queries use a start-inclusive, end-exclusive interval with whole-second boundaries. Empty seconds are valid zero only when the ring confirms coverage; an interval older than retained history or affected by dropped work is incomplete and must not be used as zero-load evidence. Rate calculations divide the complete interval's totals by its exact number of seconds. Enumeration and copy accounting instances are not combined unless they share the same accounting owner.
- **Total-ops example:** with `R = 4,750` units/s, in one second 3,800 copy admissions succeed and 200 enumeration attempts produce 170 successes and 30 `src.ops` throttles. The listing ratio is 30/200 = 15%, but total ops goodput is 3,800 + 170 = 3,970 admission units/s. After a severe trip, the seed is 0.95 × 3,970 = 3,771.5 units/s, not 0.95 × 170 and not 0.95 × 4,000 failed-plus-successful attempts. The rate calculation uses all admitted copy and enumeration work over the selected pool's time span (§4.3.2).
- **Separate samples:** enumeration counters are kept apart from copy counters (§4.1) so a high copy rate can't dilute listing throttles. Either set of counters can qualify an interval for the shared ops controller.
- **Enumeration partition throttles never cut account controllers.** An Azure hot listing prefix is paced on its own (§5.4). S3-compatible listing uses its documented or verified scope (§18.5); container listings and unknown prefixes stay account/bucket scoped.
- **Guarantee boundary:** the shared bucket bounds total ops admission, not successful service throughput or immediate dispatch. Prefix throttling and external traffic can still delay listing. `MinOpsRate` applies to the combined ops controller; under `AdaptiveBelowCap` never raise `R` above the participant's share of the active job ops ceiling. At low ops rates, listing may send fewer than §7.3's 20 responses in 5 s; adaptive detection can remain insufficient even though retries still back off.

### 5.2 Why not one bucket
Ops rate equals bandwidth ÷ range size only when every request has the same size. Small blobs (`PutBlobFromURL` or `Put Blob`) and the last short range of each blob break that relationship, so the ops limit needs its own bucket.

### 5.3 Range-size adapter (fixes ops throttling without lowering throughput)
> **Implementation status: deferred to the final phase.** Until then, copy-origin `*.ops` throttling has no growth window: it goes straight to the shared ops controller (§5.1.2) with enumeration ops, and copy and listing requests are paced by the same ops rate.

Range growth doesn't apply to enumeration-origin throttles: larger copy ranges can't reduce list requests. Enumeration `*.ops` throttles go straight to the shared ops controller (§5.1.2).

For copy requests, requests per second = bytes per second ÷ range size. On copy-origin ops throttling (`*.ops`):
1. Double the range size, up to the maximum:
   - **Server-side:** the `PutBlockFromURL` range. A block can be up to 4,000 MiB; verify the maximum source range (§16.3).
   - **Client-side (S3→Blob):** the S3 `GetObject` range and the `Put Block` size. A block can be up to 4,000 MiB (version 2019-12-12 and later). Larger blocks also raise worker memory, so the in-flight cap from §5.1.1 applies.

   Bytes per second stay the same, and requests per second halve. When the qualifying copy-stream ratio is > 50%, quadruple instead.
2. **The growth window suppresses ops trips.** While the window is open, copy-origin `*.ops` throttling doesn't trip, decrease, or seed the ops controller: no fast trip, no sustained gate, and no §7.4 decrease. Each qualifying interval allows one growth step, followed by one shadow interval to observe its effect. Throttled requests still retry with full-jitter backoff (§4.4).
3. **The growth window ends, and the ops controller takes over,** only when one of these is true:
   - The range is at the maximum: the API limit or the memory cap (§5.1.1).
   - The throttled copy work is whole small blobs (single `Put Blob` / `PutBlobFromURL` requests), whose request count range growth can't reduce.

   There's no time limit or effectiveness test. The number of growth steps to the maximum is bounded (for example, 8 MiB → 4,000 MiB is 9 doublings; a memory cap ends it sooner), but elapsed time isn't: pooling, shadow intervals, or a lack of qualifying samples can delay further steps. §7.3 trip rules then evaluate from the next interval. Start a fresh copy-ops control pool at each growth-window boundary so suppressed samples cannot leak into a later ops decision; enumeration pools continue independently.

The bandwidth controller isn't affected by the growth window.

Blobs small enough for a single `Put Blob` or `PutBlobFromURL` use one target request per blob. Verify the single-request size limit for each API version (§16.3).

| Workload | Bytes at 20,000 req/s | Binding limit |
|---|---|---|
| 8 MiB ranges | ≈ 168 GB/s | Target ingress (≈ 3.1 GB/s → ≈ 373 req/s) |
| 1 MiB ranges | ≈ 21 GB/s | Ingress (3.1 GB/s needs ≈ 3,000 req/s) |
| 64 KiB blobs (`PutBlobFromURL` or `Put Blob`) | ≈ 1.3 GB/s | Transactions, below the ingress limit |

### 5.4 Hot-partition handler
> **Implementation status: prefix grouping and per-prefix pacing are implemented for Azure Blob copy; the rest is deferred to the final phase.** Each Blob copy attempt records its target prefix (and, for server-side copy, its Blob source prefix) as `container/` plus the first virtual directory. Only the `*.partition` stream and one request of prefix work per attempt are keyed by it; bandwidth and ops streams stay unprefixed. Each job tracks at most 256 prefixes at once, shared across endpoints and sides. A prefix takes a slot on its first attempt and gives it back after 60 seconds (2 × evidence retention) with no attempt annotated, started, or finished, so the cap limits concurrently active folders, not all folders in the job. Prefixes that arrive while every slot is in use share an overflow group that is observed but not controlled. A prefix whose partition pool qualifies with throttles gets its own request-rate controller (same AIMD rules, 10 req/s floor, at most 32 per job) that paces only that prefix's attempts. The controller is dropped when it is uncapped with no throttling left in the 30-second trip window, or, even while capped, when its prefix slot is freed for idleness; its bucket is then unlimited so waiting attempts proceed. Partition throttles never reach the bandwidth or ops controllers. Still deferred: re-sequencing work across prefixes, the spread-throttling fallback to bandwidth below, and enumeration and S3-compatible prefix scope.

A generic `ServerBusy` (`*.partition`) means a hot partition, not an account limit. Microsoft notes throttling can occur on hot partitions even when the account is below its overall limits.
- Keep a histogram of throttled responses by blob-name prefix.
- For Azure Blob, if a few prefixes dominate, re-sequence work across prefixes and pace only those prefixes with a per-prefix limiter. For S3-compatible providers, use prefix scope only when documented or verified (§18.5).
- Don't cut account-level controllers for an isolated hot partition.
- If generic copy-operation throttling is spread evenly and persists, count it toward the bandwidth controller on that side as a safe default. Enumeration-origin partition throttling never counts toward a bandwidth controller; Azure hot prefixes use per-prefix pacing, while S3-compatible providers use their documented or verified scope (§18.5).

### 5.5 Admission
```go
func admitCopy(ctx context.Context, n int64, opsWeight int64) error {
    return scheduler.AdmitCopy(ctx, n, opsWeight) // applicable byte limits + parent ops
}

func admitListing(ctx context.Context, prefix string) error {
    return scheduler.AdmitListing(ctx, prefix, 1) // parent ops + applicable prefix limit
}
// once per second: classify separate copy/enumeration counters → controllers step;
// copy ops throttle → range growth window (§5.3), then ops controller;
// enumeration ops throttle → ops controller directly; partition → prefix handler
```
The scheduler applies the byte share and active adaptive bandwidth limiter to copy as before. It applies the parent ops budget only while an ops limit is active, to copy and listing alike; listing never takes a byte token. Acquire all applicable limits together, or roll back provisional reservations before waiting (§5.1.2).

---

## 6. Start of Job

Rate limiting doesn't read Azure Monitor or any other storage-account metrics on the source or target account: not at job start, not in the control loop, and not after the job. Throttle detection and limit discovery are entirely in-band (§4, §7.3).

- **Uncapped (Mode B):** both controllers start UNCAPPED (§7.2).
- **Capped (Mode A):** controllers start in FixedShare at the share (§8.1).
- **Account already saturated by other workloads:** the job's first requests add load until in-band throttling trips the controllers (§7.3): within about 1 s of qualifying coverage above 50%, or 3 s above 10%. This startup burst can briefly throttle other workloads on the account; it is accepted (§11).
- **Concurrency:** size it for the job using Little's law (§7.8), not from a metrics estimate.

### 6.1 Probe reset trade-off (model)
After another workload on the account drops its load, the job takes up the freed capacity through probing (§7.5). In simulation (capacity 3,000 MB/s, an existing workload dropping from ~2,600 to ~1,000 MB/s), the job used about 38% of the freed capacity for about 30 s, then 91%. This lag is mostly the probe reset. The default of 30 s favors other workloads. A 10 s reset raised freed-capacity use to 64% for that window, but throttled other workloads about 40% more in steady state.

**Known limitation:** external workloads on the same account are not protected. While an existing workload is near the account limit and bursty, the job's probing throttles it intermittently.

---

## 7. Uncapped Jobs (Mode B)

### 7.1 Lifecycle (per controller: bandwidth, ops)
```
UNCAPPED (unpaced; shadow AIMD tracks a rate)
   │ fast trip or sustained gate
   ▼
CAPPED (paced at AIMD rate; probabilistic decrease; adaptive probing)
   │ 5 min verified quiet + jitter
   ▼
UNCAPPED
```

### 7.2 Start
- **No job-state (or job-state says uncapped):** both controllers start UNCAPPED, with no rate-based slow start.
- **Joining a running job whose controllers are CAPPED:** see §7.6.

### 7.3 Trip into CAPPED (per controller)
Each stream in §4.3.1 has its own non-overlapping pool of one-second intervals, starting when the stream first has an attempt. Close and evaluate the pool at the first worker tick with **≥ 20 eligible responses**, or after **5 s**, whichever comes first; then start a fresh pool if the stream remains active. A pool qualifies only with **≥ 20 responses, ≥ 3 throttles, and r > 1%**. Each response belongs to only one pool in its stream, based on the time the response is observed, even if the request was issued during an earlier pool.

If a 5-s pool has fewer than 20 eligible responses, mark it **insufficient**, emit the sample counts, and discard it for control decisions; do not evaluate `r`, trip, decrease, or treat it as quiet. Unknown classifications and pending observations likewise do not prove quiet. For example, 3 throttles among 19 responses in 5 s are insufficient, not a 15.8% qualifying signal. At fewer than four eligible responses per second, repeated pools can remain insufficient indefinitely; retries still back off (§4.4), but adaptive detection has no guarantee.

For trip timing, a closed qualifying pool supplies its pooled ratio over the pool's covered seconds; this is a window-level average, **not** a claim that each individual second had that ratio. For each controller and second, use the maximum of the qualifying stream ratios covering that second. Count overlapping streams' time only once. Apply a trip only when supporting pools have closed; do not replay a pool's decision on later ticks. For example, a 3-s pool with 20 responses and 3 throttles has r = 15% and supplies 3 s of severe evidence when it closes.

| Trigger | Rule |
|---|---|
| Fast trip, very severe | Controller ratio > 50% over at least 1 s of closed, qualifying coverage |
| Fast trip, severe | Controller ratio > 10% over 3 consecutive seconds of closed, qualifying coverage |
| Sustained gate | At least 24 s of qualifying coverage in the last 30 s; overlapping streams do not add extra time |

An insufficient or unknown pool supplies no qualifying coverage; another stream's qualifying coverage can still drive the controller. On trip, select the newly closed qualifying stream with the maximum ratio (§4.3.2) and start at its shadow rate. After severe throttling the shadow rate is goodput × 0.95.

Copy-origin `*.ops` throttling doesn't count toward any shared-ops trigger while the range-growth window is open (§5.3). Enumeration `*.ops` throttling is evaluated on its own counters (§4.1) and, when it qualifies, drives the shared ops controller with no growth window (§5.1.2).

**Quiet evidence:** a controller advances its quiet timers only for seconds covered by closed, adequate, nonqualifying pools for all streams active for that controller during those seconds. A stream is active in a second if an attempt is issued, an outcome is observed, or a request is in flight. An idle stream is ignored, but an entirely idle controller has no quiet evidence. Pending, insufficient, and unknown observations do not advance quiet; any qualifying stream resets quiet. Reconcile closed-pool coverage in time order, count each second at most once, and never credit an earlier quiet second after a later qualifying signal has reset the timer. This rule applies to fast probing, uncapping, returning to FixedShare, and `AdaptiveCap` probing above the share (§8.4).

The sustained gate replaces V4's "12 events and 20% ratio in 30 s". That rule never tripped at moderate overshoot: 4 × 300 MB/s offered against 1,000 MB/s gives 16.7% throttled indefinitely.

### 7.4 Decrease (probabilistic, per worker)
This step responds to a newly closed throttle pool. It is run independently by each worker and controller (bandwidth or ops); source and target ratios are not added together. `r` is the maximum newly qualifying stream ratio for that controller at this tick (§4.3.2), expressed as a fraction (`0.02` means 2%). A pool must first meet §7.3's sample and throttle-count requirements. `goodput` and `offered` are measured over the selected stream's whole-second pool span using the controller's own work keys, not derived by summing side-response counters. Each attempt is charged in the interval when its observer receives the response or transport failure; a retry succeeding in a later interval contributes goodput there. Use rates only when the work-history query reports complete coverage:

- **Bandwidth:** `goodput` is successfully completed copy bytes per second, counted once at the target. `offered` is bytes/s offered by admitted copy work, including failed attempts.
- **Ops:** both values use the ops admission units defined in §5.1.2. A range is counted once, not once for its source and again for its target; failed attempts are offered load, not goodput.
- **Per-prefix:** use that prefix limiter's request units and work over the selected prefix pool.

The denominator of a throttle ratio is therefore not the denominator for goodput or offered rate. Those rates use the controller's work accounting over the selected pool's time span.

```go
if qualifies {                                       // ≥3 throttled, ≥minSamples, r > 1%
    quiet = 0                                        // even if the probabilistic cut is not selected
    severe := r > 0.10
    if severe || rand.Float64() < min(1, r/rFull) {  // rFull = 5%
        wmax = goodput                               // knee = what actually completed
        if severe { rate = goodput * 0.95 }
        else      { rate = offered * clamp(1-2*r, 0.5, 0.9) }
        quietNeeded = min(120, quietNeeded*2)
    }
}
```

Read the decision in this order:
1. A qualifying signal always resets `quiet`, even if this worker's random draw does not select a cut. This prevents a worker that saw throttling from immediately treating the same interval as quiet recovery.
2. If `r > 10%`, the signal is severe and every worker with that qualifying signal selects a decrease; it does not draw randomly.
3. Otherwise, `p = min(1, r / 5%)` is the probability that this worker cuts. Each worker uses an independent random draw. This spreads small corrections across workers instead of making every worker cut on every mild signal.
4. Once a decrease is selected, set `wmax` to the measured goodput for this pool. For a non-severe signal, multiply offered rate by `clamp(1 - 2r, 0.5, 0.9)`. For a severe signal, seed the rate at 95% of goodput. `wmax` is a recovery reference, not a service-side limit or a promise that this rate is sustainable.
5. Increase `quietNeeded` after a selected decrease, up to 120 seconds. This makes the next multiplicative probe require a longer verified-quiet period. A qualifying pool that does not select a probabilistic cut resets quiet but does not double `quietNeeded`.

| Selected ratio `r` | Cut probability when not severe | Non-severe rate factor if selected |
|---:|---:|---:|
| 2% | 40% | `clamp(0.96, 0.5, 0.9) = 0.9` |
| 5% | 100% | `clamp(0.90, 0.5, 0.9) = 0.9` |
| 8% | 100% | `clamp(0.84, 0.5, 0.9) = 0.84` |
| 10% | 100% | `clamp(0.80, 0.5, 0.9) = 0.80` |
| >10% | 100% | Severe: `0.95 × goodput` |

For example, if the selected stream is 2% and the worker's random draw is 0.30, it cuts because 0.30 < 0.40; a draw of 0.70 does not cut. In either case, the qualifying signal resets quiet and there is no increase on that tick. At 8%, every worker cuts and the non-severe factor is 0.84. Above 10%, the factor is no longer based on offered rate; the controller instead uses the severe goodput seed.

- **Why probabilistic:** when many workers see a small overload simultaneously, having every worker cut by 10% can over-correct. With `p = r ÷ 5%`, the expected fraction of workers making a non-severe cut rises with the observed throttle ratio. This is intended to make aggregate response gentler at low ratios; the model results do not validate the current stream aggregation or production behavior (§16.1).
- **Debounce:** a closed pool is consumed only once, and a worker applies at most one decrease per congestion event. The implementation must define and test when a congestion event ends so repeated pools cannot accidentally cause duplicate cuts or suppress a genuinely new event.
- **Randomness:** each worker seeds its own random number generator; do not share one synchronized draw across the pool.
- **Capped jobs:** in `AdaptiveCap`, the same decrease applies with no share clamp; the result may be below the share (§8.4). In `AdaptiveBelowCap`, the same decrease applies, and the effective rate always remains bounded by the worker's coordinated active bandwidth/ops shares (§8.5).
- **Unresolved seed safety:** `goodput = 0` would produce a zero rate, and delayed completions can make measured goodput exceed the current rate. The non-severe offered-rate calculation can also exceed the current rate if its measurement is stale or noisy. Define and validate a positive seed/floor and a no-increase-on-decrease guard before implementing this pseudocode (§16.3); do not treat either formula as a safe fallback for those cases.

### 7.5 Increase and probing for the actual limit
Recovery has two phases. First, additive recovery moves a reduced rate back toward the last observed `wmax`. Once at that reference, multiplicative probing tests for capacity above it, but only after enough verified quiet. Probes that do not throttle raise the reference so the controller can continue exploring; a later qualifying throttle cuts the rate and lengthens the quiet period needed before another probe.

```go
if !qualifies {
    quiet += newlyVerifiedQuietSeconds               // §7.3; insufficient is not quiet
    if quiet >= probeReset { quietNeeded = 5 }       // long quiet resets fast probing (default 30 s)
    switch {
    case rate < wmax:          rate += max(floorStep, alpha0*(1-rate/wmax))
    case newlyVerifiedQuietSeconds > 0 && quiet >= quietNeeded:
                               rate *= 1.10; wmax = max(wmax, goodput)
    default:                   rate += floorStep
    }
    rate = min(rate, max(offered, minRate)*1.25)     // anti-windup
}
```

In order, the increase logic means:

1. **A newly qualifying throttle blocks all increases for this tick.** This remains true if the probabilistic decrease was not selected. A selected decrease updates `wmax` and `quietNeeded` as described in §7.4.
2. **Count only verified quiet.** `newlyVerifiedQuietSeconds` comes from closed, adequate, nonqualifying pools as defined in §7.3. An insufficient, pending, unknown, or idle interval is not quiet and cannot authorize a probe. No stream activity at all does not prove spare service capacity.
3. **Reset the probe delay after long quiet.** At 30 seconds of verified quiet (`probeReset`), return `quietNeeded` to 5 seconds. After a decrease, `quietNeeded` doubles up to 120 seconds; the reset makes later recovery faster after a long stable period.
4. **Recover toward `wmax`.** While `rate < wmax`, add the larger of the floor step and a proportional step, `alpha0 × (1 − rate/wmax)`. The proportional part is large when the rate is far below `wmax` and tapers as it approaches it. The floor prevents progress from becoming arbitrarily small. This phase takes precedence over probing.
5. **Probe above `wmax`.** Once `rate ≥ wmax`, a newly verified quiet second can trigger a ×1.1 probe when `quiet ≥ quietNeeded`. The updated `wmax = max(wmax, goodput)` tracks the highest observed successful rate. With continued verified quiet, the default is to probe at most once per controller tick (nominally once per second); any qualifying throttle blocks that tick's probe.
6. **Otherwise use the floor step.** If the controller is not yet allowed to probe, the pseudocode still adds `floorStep` on a tick with no newly qualifying signal. Insufficient or pending evidence does not advance `quiet` or authorize a multiplicative probe, but it does not by itself suppress this additive step. This is time-based fallback growth, not evidence that the service was quiet.
7. **Apply anti-windup.** The rate is clamped to at most 1.25 × the larger of measured offered rate and the controller's minimum rate, preventing a supply-limited worker from accumulating an arbitrarily high unused rate. This is the only upper bound for Mode B and for `AdaptiveCap`: under `AdaptiveCap` the share is the starting rate, not a clamp (§8.4). Under `AdaptiveBelowCap` the rate is also clamped to the share; anti-windup never overrides that cap (§8.5). `minRate` is a controller floor for the clamp, not permission to exceed a configured share.

**Example (bandwidth units).** Suppose a severe trip sets `rate = 570 MB/s`, `wmax = 600 MB/s`, with `alpha0 = 40 MB/s per second` and `floorStep = 5 MB/s per second`. While qualifying throttles keep occurring, no increase runs. Once there is no newly qualifying throttle, additive recovery runs even if the latest pool is insufficient; assume adequate quiet evidence is also arriving so the quiet timer advances. At 570, the proportional step is `40 × (1 − 570/600) = 2`, so the 5 MB/s floor applies and rate becomes 575; the next step is also floored at 5, bringing it to 580. This continues toward 600. Once `rate` reaches `wmax`, a ×1.1 probe requires `quietNeeded` verified quiet (initially 5 seconds, unless long quiet reset it); the next probe is then eligible after another newly verified quiet second. If a probe produces a qualifying throttle, §7.4 applies and starts a longer recovery delay.

- **Insufficient evidence:** additive recovery remains time-based as described above, but insufficient or pending pools do not advance quiet timers or authorize a multiplicative quiet probe. A newly qualifying signal blocks increase even when its probabilistic cut is not selected.
- **Units:** the same code runs for every controller. Rates, goodput, and offered are in MB/s for the bandwidth controller, ops admission units/s for the shared ops controller, and requests/s for per-prefix limiters. One unweighted range admission is one ops unit (§5.1.2). Dimensionless parameters are shared: β, `rFull`, the severe threshold, the 0.95 seed, the ×1.1 probe, `quietNeeded`, and the ×1.25 anti-windup. Absolute steps are per unit:

  | Parameter | Bandwidth | Ops and per-prefix |
  |---|---|---|
  | `alpha0` (recovery toward `wmax`) | 40 MB/s per s | 6% × `wmax` per s, at least 1 request/s per s |
  | `floorStep` | 5 MB/s per s | 0.75% × `wmax` per s, at least 1 request/s per s |
  | `minRate` | — | `MinOpsRate` (ops); `MinPrefixRate` (per-prefix) |

  The ops values are the bandwidth values scaled to the simulated operating point: 40 and 5 MB/s per s against about 650 MB/s per worker (§7.9). Relative steps keep recovery time the same for 80 requests/s (8 MiB ranges) and 3,800 requests/s (small blobs). Validate them (§16.3).
- **Anti-windup:** a worker limited by supply never builds up an internal rate far above what it sends. In one simulation an unclamped rate reached 5,420 MB/s while the worker sent 800 MB/s.
- **Learned values are never ceilings.** Regional defaults are never applied.

### 7.6 Workers joining and leaving
| Event | Behavior |
|---|---|
| Join, job-state UNCAPPED | Start unpaced |
| Join, job-state CAPPED | Start CAPPED at **10% of the job's median rate**, with `Wmax` = median, then probe up. Starting at the full median caused 39.8% throttling in simulation; 10% kept it to 2.2%. |
| Graceful leave | Finish in-flight requests, deregister. No protocol needed; freed capacity appears as fewer throttles. |
| Crash | Traffic stops. Others probe up within about 15 s. The heartbeat TTL affects bookkeeping only. |

**Job-state document** (read at worker start; workers or the orchestrator update controller fields periodically from heartbeats):
```json
{"id":"job-state","jobId":"job-12345","type":"job-state",
 "configVersion":3,"bandwidthCeilingBps":1000000000,"opsCeilingRps":4000,
 "bw":{"state":"CAPPED","medianBps":590000000},
 "ops":{"state":"UNCAPPED"},
 "rangeSizeBytes":8388608,
 "updatedAt":"2026-11-11T22:00:00Z"}
```

Rate limiting doesn't track enumeration state in job-state; listing shares the ops bucket with no reservation to release (§5.1.2).

### 7.7 Uncap and end
- **Uncap:** each controller returns to UNCAPPED independently after 5 minutes of verified quiet (§7.3), plus 0–30 s jitter. Insufficient or idle intervals do not advance that timer. The jitter avoids a synchronized blast (V4 §12.4).
- **Phase 4 implementation (worker-local).** `common/rateLimitAdaptive.go` implements §7.3–§7.5 and this uncap for one worker, with these choices:
  - **Activation:** `AZCOPY_RATE_LIMIT_ADAPTIVE=off|shadow|enforce`, default `enforce` when unset. `shadow` logs decisions only; `enforce` also paces admission.
  - **Routing:** Blob target bandwidth and egress, plus server-side source-proxy bandwidth, go to the bandwidth controller. Enumeration and copy-origin Blob ops both go to the shared ops controller (§5.1.2), which measures and paces their combined request rate; until the range-size adapter (§5.3, deferred to the final phase) exists, copy-ops throttling lowers this rate directly. S3 source request throttles go to a per-endpoint request controller (§18.5), capped at 64 endpoints. Blob copy partition evidence with a tracked prefix goes to a per-prefix request controller (§5.4), capped at 32 per job; unprefixed, overflow-prefix, and enumeration partition evidence is not routed, nor is timeout, unknown, client-side download, or Azure Files evidence.
  - **Floors:** bandwidth 10 MB/s, Blob ops 10 requests/s, S3 10 requests/s (MB = 10⁶ bytes). A seed or cut never goes below the floor, so a zero-goodput pool seeds the floor.
  - **Debounce:** a capped controller reacts only to qualifying pools that started at or after its last cut; earlier pools belong to the same congestion event.
  - **Deferral:** a trip or cut is deferred, not guessed, when work history does not cover the pool's interval.
  - **Quiet:** only seconds covered by closed quiet pools and no non-quiet pool count. Open pools stop counting at their start. Idle, insufficient, and pending seconds do not count.
  - **Admission:** each controller has a debt-based bucket with a 0.2-second burst cap. An attempt is admitted when the balance is non-negative and may go into debt; later attempts wait until the debt is repaid. Rate changes never mint tokens. Waits honor context cancellation and count against the SDK per-try timeout.
  - **Transfer requests:** the transfer context carries the source and destination identity, so call sites pass `jptm.Context()` without per-request annotations. For Blob destinations, the Azure SDK retry policy annotates each attempt that matches the transfer's destination Blob object: data writes are charged their body size, or for server-side copies their `x-ms-source-range` or source size with source-proxy metadata; other requests (property checks, tags, metadata, block-list commits) cost one op. Explicit annotations, where present, take precedence. Direct Blob source requests are observed separately, without pacing; block-blob failure cleanup is also observed without waiting for admission. For S3 sources, the S3 transport annotates `GET`/`HEAD` requests for the transfer's source object (ranged reads are charged their range) as S3 source requests; bucket-level requests are not counted.
  - **Enumeration requests:** the copy, sync, remove, set-properties and list commands register one job-level enumeration scope with the job's source and destination, so traversers pass their plain context without per-request annotations. Every Azure Blob (including DFS, mapped to the Blob host) or S3 request made with the enumeration context that targets a job endpoint is one enumeration op: listings, container and blob properties, tags, existence checks, `StatObject` during listing, and destination container creation. Blob requests resolve their side by an explicit sync-destination traverser marker, then by container, then default to the source; S3 requests are always source-side and use the job's configured endpoint and bucket, with AWS prefixes taken from the listing `prefix` or object key. Requests to other hosts (for example Azure Files) are not counted here. Transfers run under the job manager's context, never the enumeration context, so copy traffic cannot be classified as enumeration; both feed the same job accounting.
  - **Local validation:** the [Blob copy throttle matrix](./internal/ratelimitsim/integration_test.go) runs AzCopy against `ratelimitsim` when `AZCOPY_RATELIMITSIM=1`. In its source/target TPS and fine-grained bandwidth cases, it checks settled, rolling 5-second offered work, including rejected retries. The test budget is the simulated limit plus 25% recovery headroom, 0.2 seconds of burst at that rate, and one request of debt. This checks effective pacing, not an exact bucket rate or a hard account ceiling.
  - **Lifetime:** accounting is registered per job ID, reused by resume in the same process, and released when the job manager is cleaned up.
- **End:** drain in-flight requests and deregister. Store `learnedFloor` per account and side: the highest goodput sustained without throttling, measured in-band. It only ever goes up and expires after a configurable time. It's used only for registration-time warnings (§8.6).

### 7.8 Scaling the worker pool
- **Workers are the bottleneck** when there's no throttling for 30 s, goodput is about equal to the offered rate, and backlog remains. Add in-flight requests, then JPs per worker, then workers.
- **Don't add workers to a throttled job.** In simulation, joins at the account's limit added overhead but no throughput.
- **Sizing:** in-flight requests needed = rate × latency ÷ range size. Example: 3.125 GB/s × 0.2 s ÷ 4 MiB ≈ 149.

### 7.9 Worked example (simulation: 3,000 MB/s account, 800 MB/s supply per worker)
| Time | Event | Result |
|---|---|---|
| 0–2 s | 5 workers unpaced; about 25% throttled | Fast trip at t = 2; CAPPED at 529–593 MB/s each |
| 3–59 s | Steady state | 98.9% utilization, 1.9% throttled |
| 60 s | 3 workers join at 10% of the median | 98.8% utilization during the join window |
| 120 s / 150 s | W2 crashes; W3 leaves | 96.9% utilization; recovery in about 15 s |
| 200–280 s | External workload takes 1,000 MB/s | 100% of the remaining capacity; yields within 1 s |
| 280 s+ | External workload stops | Back near the limit in about 20–30 s |

---

## 8. Capped Jobs (Mode A)

### 8.1 Enforcement
- **Share:** each active bandwidth/ops ceiling divided among participants, from the membership document (small scale) or replica rate leases (high scale).
- **Bucket:** the share bucket starts empty. First requests are staggered by a random 0–1 s.
- **Invariant:** while a controller is in FixedShare, and always under `AdaptiveBelowCap`, issued bytes over any window W ≤ the active bandwidth ceiling × W plus a small burst; admitted ops likewise do not exceed the active ops ceiling. Retries consume tokens too. Under `AdaptiveCap`, an Adaptive controller may exceed its share (§8.4).
- **Ops share:** `jobRps ÷ N` when explicitly configured, or the effective provider-default ops ceiling divided across participants when that profile is selected. Include enumeration-only participants; listing draws from the same ops budget as copy (§5.1.2).

#### Provider-default proactive profile

As an alternative to explicit `jobRate` / `jobRps`, a customer may select `ProviderDefaults` at registration. The corresponding static values initialize Mode A's bandwidth and ops ceilings; the TPS values are the static ops/IOPS defaults. They are not live measurements or guarantees of the actual account limits. An explicit customer value for a dimension takes precedence for that dimension. These defaults are not used in Mode B, and listing a provider here does not add a new copy scenario.

| Metric / Dimension | AWS S3 | Azure Blob Storage (GPv2) | Google Cloud Storage (GCS) | OCI Object Storage |
|---|---|---|---|---|
| Scaling scope | Per partitioned prefix inside a bucket | Per storage account and per blob partition | Per bucket (auto-sharded) and per project | Per namespace / region |
| Read TPS (GET/HEAD) | 5,500 RPS per prefix; scales horizontally across prefixes | 20,000–40,000 RPS total per account (region-dependent); up to 3,000 RPS per single block blob | 5,000 RPS initial baseline per bucket; scales automatically if ramped up | 12,000 RPS in 3-AD regions or 5,000 RPS in 1-AD regions per namespace |
| Write TPS (PUT/POST/DELETE) | 3,500 RPS per prefix; scales horizontally across prefixes | Shares the 20,000–40,000 RPS account limit; up to 3,000 RPS per single block blob | 1,000 RPS initial baseline per bucket (about 1 write/s per single object) | 3,000 RPS per namespace; 2,000 RPS for List operations |
| Default bandwidth | No hard bucket cap; up to 100 Gbps per single EC2 instance | 60 Gbps ingress / 200 Gbps egress in major regions; 25 / 50 Gbps elsewhere | 200 Gbps egress per project/region to Google services; 1 Tbps for Rapid zonal buckets | No fixed published Gbps cap; governed by VCN/FastConnect/client limits |

Use the table's service and resource scope when creating the profile; do not collapse per-prefix or per-object limits into an account-wide number. For Blob→Blob, the initial bandwidth ceiling is bounded by the applicable source egress and target ingress defaults, and ops by the applicable source-read and target-write limits. Narrower per-prefix/per-object limits require their own scoped buckets in addition to the job-wide ceilings. S3-compatible read limits use the source provider's documented scope; AWS's per-prefix behavior is specific to AWS (§18.5). A worker-network bandwidth figure applies only to client-side transfer, not server-side URL copy. Treat entries with no published service cap as unconfigured rather than inventing a numeric limit. Azure Files is not listed here: an Azure Files target uses its share-specific limits and existing GetShareStats control, not the Azure Blob defaults.

`UpdateJobProactiveLimits` (§2.1) lets the customer replace either or both initialized ceilings while the job runs. The new version is coordinated across participants before becoming effective; adaptive control continues to operate around the updated ceiling (§2.1).

### 8.2 Small scale (≤ ~50 workers per job): membership with epoch acknowledgements
```json
{"id":"membership","jobId":"job-12345","epoch":8,"configVersion":3,
 "active":["w1","w2","w3","w4"],"pending":["w5"],
 "acks":{"w1":{"epoch":8,"configVersion":3},
         "w2":{"epoch":8,"configVersion":3},
         "w3":{"epoch":8,"configVersion":3},
         "w4":{"epoch":8,"configVersion":3}}
```
- **Join/update:** the new worker registers as *pending*. A compare-and-swap promotes it in a new epoch. Existing workers apply new bandwidth/ops shares and acknowledge both the epoch and `configVersion`. A joining worker starts only after **all active workers have acknowledged**. Aggregate FixedShare rates never exceed the active ceilings; under `AdaptiveCap`, Adaptive controllers probing above their shares are the exception (§8.4).
- **Graceful leave:** stop issuing, drain, then leave. The others raise their share only after the epoch that removes it.
- **Crash:** removed after the heartbeat TTL (30 s). Survivors under-use capacity meanwhile but never overshoot.
- This replaces V4 §5.7–5.8 and §12.2, which accepted overshoot during a join.

### 8.3 High scale: rate leases and a per-replica limiter
Per-worker coordination breaks at high worker counts:
- **Cosmos throughput:** each job's documents share one partition key (`/jobId`), and Microsoft documents a **10,000 RU/s** limit per logical partition. Per-worker heartbeats at 400 workers reach about 10,400 RU/s.
- **Acknowledgement fan-out:** one membership change needs every active worker to acknowledge.
- **Join storms:** many simultaneous joins serialize behind epochs.
- **Aggregate burst:** the burst allowance grows with N × range.

**Design:** leases bound the sum of FixedShare shares. Under `AdaptiveCap`, probing above a lease's share is replica-local and isn't covered by the lease sum (§8.4).
```
Job coordinator (leader-elected, sharded by job)
  • Σ live bandwidth leases ≤ active bandwidth ceiling, always
  • Σ live ops leases ≤ active ops ceiling, when configured
  • batches joins/leaves every 2–3 s; demand-aware (max-min fair by backlog)
        │ grants / shrinks                      ▲ renew every 3 s (TTL 10 s)
        ▼                                       │
Replica limiter (in-memory bucket per job) → workers / JPs on that replica
```
```json
{"id":"lease-r07","jobId":"job-12345","replicaId":"r07",
 "grantedBps":1000000000,"targetBps":833000000,
 "grantedOpsRps":4000,"targetOpsRps":3333,"epoch":12,
 "expiresAt":"2026-11-09T23:30:10Z"}
```
- **Grow:** bandwidth and ops grants are made only from unleased capacity.
- **Shrink:** the coordinator lowers the target rates. The replica applies both dimensions before renewing. Freed capacity becomes grantable only after that renewal or after expiry.
- **Self-fencing:** a replica that can't renew before expiry minus clock skew drops to the safe floor (each active ceiling ÷ `MaxReplicas`) or stops.
- **Cosmos load:** about 160 RU/s for 48 replicas, versus thousands of RU/s with per-worker heartbeats.
- **Idle capacity:** demand-aware allocation lets other replicas use it. This fixes the "idle share wasted" trade-off.
- **Autoscaling cap:** `MaxUsefulWorkers = active bandwidth ceiling ÷ MinShare`. Workers beyond that add overhead, not throughput.

| Aspect | Membership (small scale) | Leases (high scale) |
|---|---|---|
| Unit | Worker | Replica |
| Join and leave | Every active worker acknowledges each epoch | Coordinator grants freed capacity, batched |
| Cosmos load | O(workers × poll rate) | O(replicas ÷ renew interval) |
| Burst | N × range | R × range |
| Idle capacity | Wasted | Reassigned by demand |

The lease design also works at small scale, so it can be the single code path.

### 8.4 `throttlePolicy = AdaptiveCap` (default)
Switching is driven entirely by **in-band indicators** (§4): qualifying throttles, or verified quiet at the configured ceiling. The effective rate may exceed the coordinated share when there are no signs of throttling after the worker reaches its configured ceiling.

| Signal | Action |
|---|---|
| `src.egress`, `dst.ingress` | Can trigger Adaptive on the bandwidth controller |
| `src.ops`, `dst.ops` | For copy, grow the range first; Adaptive on ops if throttling continues at maximum range or for whole small blobs. Enumeration drives ops directly (§5.1.2). |
| `*.partition` | Prefix handling; persistent widespread copy throttling may escalate (§5.4) |
| `*.timeout` | Backoff and latency tracking only |
| Verified quiet at the share | Can move the controller to Adaptive to probe above the share (below) |

- **FixedShare → Adaptive on throttling (per worker, per controller):** on a fast trip or the sustained gate (§7.3). Start at `min(share, goodput × 0.95)`.
- **FixedShare → Adaptive on headroom (probing above the ceiling):** only when all of these hold:
  - **Verified quiet:** at least `CeilingProbeQuiet` (default 60 s, plus 0–10 s jitter) of verified quiet (§7.3) while paced at the share. Insufficient, unknown, or idle seconds don't count.
  - **The ceiling is binding:** offered load was at least `CeilingProbeMinUtilization` (default 95%) of the share over that period. If the worker can't fill its share (supply-limited, small backlog), there's no evidence that more rate would be used, and anti-windup would block any increase anyway.
  - **No range-growth window is open** for that controller (§5.3).

  The controller then starts Adaptive with `rate = share`, `wmax = share`, and `quietNeeded = 5 s`, and follows §7.5: one ×1.1 probe per newly verified quiet second. There's no upper bound other than anti-windup (rate ≤ 1.25 × offered).
- **While Adaptive:** effective rate = AIMD rate, with **no share clamp** in either direction. Decrease is probabilistic (§7.4) and may take the rate below the share. Increase and probing follow §7.5, so after recovering to `wmax` the rate can again go above the share once quiet is verified.
- **Adaptive → FixedShare:**
  - A controller below its share returns to FixedShare after the rate has been at the share for 60 s of verified quiet (§7.3), plus jitter. Probing above it then needs the headroom conditions again.
  - A controller above its share stays Adaptive. It tracks what the accounts accept, and a qualifying throttle cuts it as usual.
  - A runtime ceiling update applies the rules in §2.1.
- **Membership changes:**
  - Share decreases: FixedShare controllers drop to the new share immediately. Adaptive controllers keep their AIMD rate.
  - Share increases: FixedShare controllers adopt the new share; Adaptive controllers below it probe up as usual.
  - A joining worker starts Adaptive at `min(share, 10% of the job's median rate)` if the job is mostly Adaptive.
- **Guarantee:** aggregate bandwidth and ops never exceed their active ceilings while all controllers are FixedShare. Once controllers probe above their shares, the aggregate can exceed the ceilings. Customers who need a hard cap must select `AdaptiveBelowCap` (§8.5).

Simulation (§16.1): with `jobRate` set above what the account accepts, a former backoff-only `Strict` policy and the below-cap adaptive behavior (now `AdaptiveBelowCap`) delivered the same throughput. The below-cap behavior throttled 1.6% of requests versus 33.4% for `Strict`, never exceeded `jobRate`, and returned to FixedShare about 57 s after capacity recovered. Probing above the ceiling has not been simulated (§16.3).

### 8.5 `throttlePolicy = AdaptiveBelowCap` (opt-in)
The same in-band signals and throttle response as §8.4, but the job is **never allowed to go beyond the configured ceilings**. This is the hard-cap option: use it when the customer needs a guaranteed maximum (for example, for cost control or to protect other workloads on the account).

- **FixedShare → Adaptive (per worker, per controller):** on a fast trip or the sustained gate (§7.3). Start at `min(share, goodput × 0.95)`. Verified quiet at the share never moves a controller to Adaptive; there is no probing above the ceiling.
- **While Adaptive:** effective rate for each configured dimension = `min(share, AIMD rate)`. Decrease is probabilistic (§7.4). Increase and probing follow §7.5, **capped at the share**.
- **Adaptive → FixedShare:** after the rate has been at the share for 60 s of verified quiet (§7.3), plus jitter.
- **Membership changes:**
  - Share decreases: the ceiling drops immediately, with no overshoot.
  - Share increases: the AIMD rate probes up to it.
  - A joining worker starts Adaptive at `min(share, 10% of the job's median rate)` if the job is mostly Adaptive.
- **Guarantee:** aggregate bandwidth and ops never exceed their active ceilings.

### 8.6 Registration-time checks
Warn (don't reject) when `jobRate` exceeds the approved limit or learned floor (§7.7) for the source egress or target ingress. Warn on small-blob jobs whose `jobRate ÷ blob size` exceeds the account's transaction limit. For `AdaptiveCap`, tell the customer at registration that the job may exceed its configured ceilings when the accounts accept more, and that `AdaptiveBelowCap` is the hard-cap option.

### 8.7 Cosmos outage
- **Membership mode:** use V4 §11.1 (Appendix A.5) for FixedShare controllers. Pessimistic `jobRate ÷ MaxWorkersPerJob` for 30 s, then last-known with a safety margin. `AdaptiveCap` controllers already in Adaptive keep their AIMD rate; `AdaptiveBelowCap` Adaptive controllers keep it clamped to the fallback share.
- **Lease mode:** self-fencing to the safe floor or stop (open decision §16.2).

---

## 9. Orchestrator Role and Mode Transitions

- **Registration:** registers contract and policy.
- **Rate updates:** exposes the versioned Mode A hook in §2.1. The control plane coordinates the new bandwidth/ops ceilings across participants; automatic throttle adaptation remains worker-local and operates around those ceilings (below them, or above them under `AdaptiveCap`). V4 §8.4's orchestrator-driven automatic rate reduction remains **dropped**.
- **Uncapped ↔ FixedShare transitions:** not supported by the Mode A rate-update hook (§2.1). Mode B handles throttling through per-controller CAPPED states.
- **Reporting:** collects throttle events with side, dimension, and prefix. Reports the binding limit, for example "target ingress binding at ~X GB/s". Reports when an `AdaptiveCap` job runs above its ceilings, and by how much (§14). Alerts on persistent throttling. Recommends changes to the runtime Mode A ceilings (§2.1), a storage limit increase, or splitting across accounts.
- **JobPlanner:** dispatch throttling from V4 §8.3 still applies. Count only copy-operation throttles, by dimension. Partition throttles drive re-sequencing, not dispatch pauses.

---

## 10. Storage Account Limits

### 10.1 Default limits (general-purpose v2, Blob Storage)
| Limit | Listed high-capacity regions | Other regions |
|---|---|---|
| Request rate | 40,000 req/s | 20,000 req/s |
| Ingress | 60 Gbps (≈ 7.5 GB/s) | 25 Gbps (≈ 3.1 GB/s) |
| Egress | 200 Gbps (≈ 25 GB/s) | 50 Gbps (≈ 6.25 GB/s) |

- Higher ingress, egress, and capacity limits are available by request through Azure Support.
- Per-blob targets: up to 3,000 req/s per block blob. Block size up to 4,000 MiB, up to 50,000 blocks.
- Units: Gbps are bits. Divide by 8 for bytes.

### 10.2 No API for actual limits
- The Storage resource provider Usages API returns only the per-region storage-account count, e.g., 55 of 250. Its usage names are "currently limited to StorageAccount."
- Azure Quotas covers the same account-count quota.
- Azure Monitor reports usage, not limits. Account properties carry no throughput limits.
- Azure Files is the exception: share APIs report provisioned limits, which is why Files2Files can poll `GetShareStats` on both the source and destination shares (§19).
- If authoritative limits matter, ask Azure Support or the Storage product group. Record the answer in the support case.

### 10.3 Sources of a limit, in priority order
1. **Support-approved limit** (`SupportApproved`), supplied by the customer with the support case number.
2. **Learned floor:** the highest goodput an earlier job sustained without throttling, measured in-band (§7.7).

Neither is derived from account metrics, and both are used only for registration-time warnings (§8.6), never as a control ceiling.

Rules:
- Estimate each dimension separately.
- Never inflate a value by a correction factor.
- Probe upward from it; raise it when traffic above it runs unthrottled.
- Treat missing data as unknown, never as zero.

### 10.4 Probing past stale values
Simulation: stale learned value 1,600 MB/s, actual capacity 3,000 MB/s.

| Strategy | Time to 90% of actual | Utilization |
|---|---|---|
| Stale value as a hard ceiling | Never | 53% |
| Linear probing (5 MB/s per s) | 56 s | 98.5% |
| Fast probing, fixed 5 s quiet | 9 s | 95.0% |
| **Fast probing, adaptive quiet + 30 s reset** (adopted, §7.5) | **9 s** | **98.6%** |

---

## 11. Account Metrics: Not Used

Rate limiting never reads Azure Monitor (or other platform) metrics for the source or target storage account. All throttle detection is in-band (§4).

| Use | Decision |
|---|---|
| Start-of-job throttle check or limit estimate | **Not used** (§6) |
| Per-request or per-second control (AIMD) | **Not used.** Not real time. |
| Continuous ceiling (poller every minute) | **Not used** |
| Post-job learning of a limit | **Not used.** The learned floor comes from in-band goodput (§7.7). |
| Alerts and dashboards | Outside rate limiting. Operators may use native Azure Monitor metric alerts on `Transactions` split by `ResponseType`. |

**Why not a continuous poller (model results):**
- **Limited gain.** In-band control already reached about 96% utilization with fair sharing. Perfect knowledge of capacity reached about 99.7%, so the most a poller could add is about 3 points.
- **Lag.** With 60 s of lag the poller couldn't prevent join bursts. With 120–180 s its steady-state gain mostly vanished.
- **Subtraction errors.** Headroom = account total − our usage. A ±3.8% error erased the gain. A −10% error dropped utilization to 92.5%, below in-band control.
- **The trade-off.** A continuous metrics ceiling (margin 0.95) eliminated steady-state throttling of external workloads. It cost about 12 points of job utilization and still let about 2,000 MB through when external load rose, because of the lag.

**Known limitation (accepted):** in-band AIMD probes to the account's limit, so external workloads on the same account see intermittent throttling. Optional mitigation: a per-job "polite" setting that cuts deterministically on any qualifying throttle and probes less often, trading throughput for fewer throttles. Not designed in detail.

---

## 12. High-Throughput Workers

Workers have been observed sending very large copy volumes using `PutBlockFromURL` ranges; 3–4 Tbps was reported. **Check the units and what's being measured** (issued vs. completed bytes, one account pair vs. many) against account limits: 3–4 Tbps is 375–500 GB/s, far above default egress limits.

That figure applies to the **server-side** path, where bytes don't pass through the worker. In the **client-side** S3→Blob path (S3 `GetObject` → `Put Block`/`Put Blob`), each byte crosses the worker's network twice, so per-worker throughput is bounded by its NIC, memory, and CPU (§5.1.1). Expect much lower per-worker rates there. Reaching account limits takes more workers.

Design constraints:
1. **Inactive rate buckets are bypassed;** their throughput effect must be measured.
2. **Adaptive pacing** starts after qualifying in-band throttling (§7.3); a configured `jobRps` also paces independently.
3. **Utilization is a goal, not a guarantee.** Insufficient samples or unobservable throttles can delay convergence.
4. **Paced admission** checks the applicable byte, parent ops, and prefix limits together (§5.5). Its cost is not necessarily two bucket takes and must be measured (§12.1).

At 500 GB/s, request rate depends on range size:

| Range | Requests/s |
|---|---|
| 4 MiB | ≈ 119,000 |
| 16 MiB | ≈ 30,000 |
| 100 MiB | ≈ 4,800 |
| 1 GiB | ≈ 470 |

Use large ranges (§5.3) to stay below transaction limits.

**Acceptance tests:**
- No-throttle regression: target within 1% throughput with the limiter enabled vs. disabled, both while enumeration is outstanding and after completion; CPU/memory within budget. The dispatcher has not been measured against this target.
- Throttled account: achieved vs. actual limit.
- Raised-limit discovery time.
- Small-range transaction throttling: detected and attributed to the right side.
- Measure completed bytes, not issued bytes.

### 12.1 Rate limiter overhead

The limiter does work once per HTTP **attempt**, not per byte or per enumerated object. An attempt takes milliseconds of latency and tens of microseconds of client CPU (TLS, headers, SDK pipeline); the limiter's target is about 1 µs of CPU per attempt. The estimates below are design targets to be confirmed by the acceptance tests, not measurements.

**Admission scheduler.** Each worker has its own scheduler per job, so no lock is shared across workers.

| Workload (per worker) | Admissions/s | Lock busy time at ~200 ns per admission |
|---|---:|---:|
| Server-side copy, 8 MiB ranges at ~3 GB/s | ~375 | < 0.01% |
| Small blobs at ~20,000 ops/s | ~20,000 | ~0.4% |
| Enumeration, ~5,000 blobs per page at 20,000 blobs/s | ~4 pages/s | negligible |
| Stress case | 200,000 | ~4% |

A single lock starts to queue noticeably only above roughly 1M acquisitions/s. The scheduler must still follow these rules:
- **Lock-free fast path.** When no bucket or prefix limiter is active (Mode B UNCAPPED, or no throttling yet), admission is a single atomic read with no lock (design goal 3).
- **Short critical section when active.** Debit all applicable budgets (bandwidth, parent ops, prefix) together under one short lock. Separate per-bucket compare-and-swap can't make a multi-bucket debit all-or-nothing.
- **One dispatcher, FIFO queue.** Requests that can't be admitted wait in one FIFO queue (listing and copy together, no class priority, §5.1.2), with paced prefixes in their own queues. One dispatcher with a single timer wakes each waiter exactly once. A timer or retry loop per waiting request would wake thousands of goroutines at once and make them fight for the lock.
- **Escape hatch.** If measurements show contention, shard by dimension: bandwidth and parent ops can use per-bucket compare-and-swap with rollback. The lock is then needed only when a prefix limiter is also active.
- **Future high-scale limiter.** A replica-level limiter shared by many workers (§8.3) must re-measure contention and may need per-worker sub-buckets.

**Request tracking.**

| Step | When | Rule |
|---|---|---|
| Attach request metadata | Each attempt | Build it once per range, and resolve stream counters once per transfer, not per request |
| Classify | Each response | Success: status code and headers only, never read the body. Errors: read the small error body once and restore it for the SDK. |
| Pool and work counters | Each response or admission | Atomic counters per stream and per-second slot; no locks or map lookups per response |
| Controller tick | Once per second | Cost proportional to active streams; cap prefix streams (default 4,096, least recently used evicted) |
| Logging | Every 30 s | **No logging per request.** Check the log level before formatting any message. |

At 20,000 attempts/s, about 1 µs per attempt is about 2% of one core: well below the CPU already spent on those requests, and far below their network time.

**Enumeration.** Listing is admitted once per page (up to 5,000 Azure items or 1,000 S3 keys), not per object. With no active ops limit, pages take the fast path and never wait. Rate limiting adds no per-root or enumeration-phase state, so it doesn't change traversal parallelism.

**Throughput effects that come from the design, not overhead:**

| Effect | When it applies | Size |
|---|---|---|
| Pacing at the share | Mode A | `AdaptiveBelowCap`: intended ceiling. `AdaptiveCap`: starting rate, exceeded after verified quiet (§8.4) |
| Empty starting bucket plus 0–1 s stagger | Mode A start or join | ≤ 1 s per participant |
| Listing and copy share the ops rate | Only while an ops rate is finite | No reserved listing share; under copy saturation listing competes equally and can be slowed (§5.1.2) |
| AWS S3 per-prefix GET pacing at its 5,500/s documented baseline, split across workers | Client-side AWS S3→Blob | Rarely limits large ranges; can limit small objects on a hot prefix. This AWS estimate is not a default for other providers. |
| S3 re-read on target retry | Client-side S3→Blob under target throttling | Extra S3 GETs ≈ target retry ratio (§4.4) |
| Range growth | After copy ops throttling | Fewer, larger blocks; bounded by the memory cap |
| Admission before the request instead of while sending the body | Uploads (OnPrem→Blob, client-side S3→Blob) | Neutral to positive: tokens are no longer held while a connection is open |

**Overhead acceptance tests** (in addition to the no-throttle regression above):
- Micro-benchmarks for fast-path admission, active admission, and response observation at 1, 8, and 32 concurrent callers. Targets: fast path < 20 ns per admission; active path < 1 µs per admission at 32 callers.
- Parallel admission with 2,000 concurrent callers at 50,000 admissions/s, with lock profiling: the scheduler lock must not be among the top contended locks.
- End-to-end runs of server-side Blob→Blob, client-side S3→Blob, and OnPrem→Blob, with large-file and small-file datasets, comparing the limiter enabled (Mode B, no throttling) against disabled: throughput and enumeration rate within 1%.

---

## 13. Edge Cases

| Case | Handling |
|---|---|
| All workers throttled at once | Probabilistic decrease (§7.4). In simulation: 99.4% vs. 95.9% utilization, goodput variation 0.7% vs. 3.1%. Retries use full jitter. |
| Single stray 503 counted as throttling | ≥ 3 throttled per interval. In simulation this cut needless cuts from 6.9 to 0. |
| Startup burst with very high supply | Trip at r > 50% after a qualifying pool closes; 1 s when it contains at least 20 eligible responses. Size concurrency for the job, not per worker. |
| Joiners into a CAPPED job | Start at 10% of the median (§7.6) |
| Thundering herd on uncap | 0–30 s jitter (V4 §12.4) |
| Hot partition | Prefix handler (§5.4); no account-level cut for an isolated hotspot |
| Listing blocked behind copy | No reserved share. Listing and copy share the ops bucket in one FIFO queue; throttled prefixes are skipped so they don't block the queue (§5.1.2). Under copy saturation, listing can be slowed; this is an accepted trade-off. |
| Low ops rate | Fewer than 20 listing responses in 5 s remain insufficient for adaptive detection (§5.1.2, §7.3) |
| Asymmetric throttling between workers | Correct by design: each worker reacts to its own counters (V4 §12.5) |
| Stale worker count (capped) | Count only heartbeats newer than a cutoff (V4 §12.1, Appendix A.6); leases make this moot |
| Job completion race | V4 §12.6 (Appendix A.6) |
| Throttled while worker-bound | Not possible by definition; if there's no throttling and backlog remains, scale out (§7.8) |
| Account already saturated at start | No metrics check. The job starts normally and in-band throttling trips the controllers within seconds (§6, §7.3) |
| Message text changes | Unknown messages are classified as partition; logged |

---

## 14. Metrics and Observability

V4 §13 (Appendix A.7) is retained. Additions:

| Metric | Scope | Notes |
|---|---|---|
| `bw.worker.ctrl_state{ctrl}` | Worker | UNCAPPED/CAPPED (Mode B); FixedShare/Adaptive (Mode A) |
| `bw.worker.rate_vs_share{ctrl}`, `bw.job.rate_vs_ceiling{ctrl}` | Worker, Job | Mode A operating rate ÷ share (worker) or ÷ active ceiling (job); > 1 means `AdaptiveCap` is above the ceiling (§8.4) |
| `bw.worker.ceiling_probe_starts_total{ctrl}` | Worker | FixedShare → Adaptive transitions caused by verified headroom at the ceiling, not by throttling |
| `bw.worker.ctrl_rate{ctrl}`, `bw.worker.wmax{ctrl}` | Worker | Per controller |
| `bw.worker.responses_total{endpoint,side,dimension,class,path}` | Worker | Eligible responses per stream, including successes and classified non-throttle failures (§4.3.1); the same response can appear in more than one dimension |
| `bw.worker.successes_total{endpoint,side,dimension,class,path}` | Worker | Successful observations; source-proxy successes refer to outer URL responses |
| `bw.worker.throttles_total{endpoint,side,dimension,class,path}` | Worker | Classified throttles; a wrapped source throttle is not also a target throttle |
| `bw.worker.throttle_ratio{endpoint,side,dimension,class,path}` | Worker | Per-stream pooled ratio; distinguish a source proxy from a directly observed source |
| `bw.worker.ctrl_throttle_ratio{ctrl}` | Worker | Maximum newly qualifying stream ratio, absent when there is none (§4.3.2) |
| `bw.worker.insufficient_pools{endpoint,side,dimension,class,path}`, `bw.worker.unknown_responses{endpoint,side,dimension,class,path}` | Worker | Sample gaps and unclassifiable responses; neither is quiet evidence |
| `bw.worker.range_size_bytes` | Worker | Range-size adapter |
| `bw.worker.range_growth_active` | Worker | 1 while the range-growth window suppresses ops trips (§5.3) |
| `bw.worker.enum_requests{endpoint}`, `bw.worker.enum_throttle_ratio{endpoint,side}` | Worker | Enumeration share of ops traffic and its throttle ratio (§5.1.2) |
| `bw.worker.ops_wait_ms{class}` | Worker | Ops admission wait time; class is `listing` or `copy`. Watch listing wait under copy saturation (§5.1.2). |
| `bw.worker.prefix_hot_count` | Worker | Hot-prefix handler |
| `bw.worker.retry_wait_ms` | Worker | Full-jitter waits |
| `bw.worker.s3_reread_total{bucket,prefix}` | Worker | Client-side S3 `GetObject` re-reads caused by target `Put` retries (§4.4) |
| `bw.worker.admit_fastpath_total`, `bw.worker.admit_wait_ms{class}`, `bw.worker.admit_queue_depth{class}` | Worker | Scheduler overhead and queueing (§12.1) |
| `bw.job.binding_limit` | Job | e.g., `dst.ingress` |
| `bw.job.unclassified_messages` | Job | Classifier drift |
| `bw.job.learned_floor{account,side}` | Account | In-band learned floor for registration-time warnings (§7.7, §8.6) |

Throttle events (V4 §4.2) add `side`, `dimension`, `prefix`, `op`, and `code`.

### Goodput traces

The job log emits `[ratelimit] goodput` at Debug level only. Idle intervals are omitted.

- **Blob/S3:** every 30 seconds, at most one line per active endpoint, side, and copy path. Target ingress uses successful copy bytes (`B/s`); S3 source egress uses successful GET requests (`requests/s`), since receiving a response does not prove its streaming body was fully consumed. Server-side source egress is inferred from successful target copy bytes and labeled `measurement=server_side_proxy`. These diagnostics do not alter controller work accounting.
- **Azure Files:** one line per supported share-stats poll with measurable traffic, reporting `ingress_Bps` and `egress_Bps` from consecutive service counter samples. `scope=share` means the rates include all share traffic, not just this job. Baselines, counter resets/decreases, and invalid intervals are skipped.

---

## 15. Configuration Reference

### 15.1 Contract and policy
| Parameter | Default | Description |
|---|---|---|
| `jobRate` | absent | Bandwidth ceiling for Mode A; if absent, select `ProviderDefaults` to initialize it, or the job is Mode B |
| `jobRps` | absent | Optional ops ceiling; initialized from provider defaults when `ProviderDefaults` is selected and no explicit value is supplied |
| `ModeAInitialRateProfile` | `Explicit` | `ProviderDefaults` initializes missing bandwidth/ops ceilings from §8.1 |
| `throttlePolicy` | `AdaptiveCap` | `AdaptiveCap` (may exceed the ceilings after verified quiet; may go below on throttling) or `AdaptiveBelowCap` (adaptive below the ceilings; never exceeds them) (capped only) |
| `UpdateJobProactiveLimits` | — | Versioned control-plane update of one or both Mode A ceilings; positive rates only; effective after participant application (§2.1) |
| `x-ms-version` | ≥ 2024-02-04 | Required for copy-source error details |

### 15.2 Signals and trip
| Parameter | Default |
|---|---|
| Counted operations | Server-side (Blob→Blob, S3→Blob): `PutBlockFromURL`, `PutBlobFromURL`. Client-side S3→Blob: S3-compatible `GetObject` (source; provider-scoped request-rate limiter only), `Put Block`, `Put Blob` (target). OnPrem→Blob: `Put Block`, `Put Blob` (target). All Blob targets: `Put Block List` (ops only). Enumeration: Azure `List Blobs` / `List Containers` and other enumeration-time Blob requests (properties, tags, container creation), S3-compatible `ListObjectsV2` / `ListObjects` / `ListObjectVersions` / `StatObject` (ops only; shared ops bucket and provider-scoped request-rate handling, §5.1.2). |
| Throttle codes | 503 (all `ServerBusy` messages); 429 treated as 503 if seen |
| Interval | 1 s |
| Minimum samples per pool | 20 |
| Sample pooling | Per stream, pool until ≥ 20 eligible responses or 5 s; fewer than 20 at expiry is insufficient (§7.3) |
| Minimum throttled per pool | 3 |
| Throttle threshold | 1% |
| Controller ratio | Maximum newly qualifying side/traffic-stream ratio; never sum side counts (§4.3.2) |
| Fast trip | > 50% for 1 s, or > 10% for 3 s of closed qualifying coverage (§7.3) |
| Sustained gate | 30 s window, ≥ 24 s of qualifying coverage (§7.3) |

### 15.3 Adaptive control (Mode B, and Mode A Adaptive)
| Parameter | Default |
|---|---|
| `rFull` (probabilistic) | 5% |
| Severe threshold | 10% (always react) |
| β clamp | 0.5–0.9, β = 1 − 2r |
| Severe seed | 0.95 × goodput |
| α₀ / floor | Bandwidth: 40 MB/s / 5 MB/s per s. Ops and per-prefix: 6% / 0.75% × `wmax` per s, at least 1 request/s per s (§7.5) |
| Probe multiplier | × 1.1 per s |
| `quietNeeded` | 5 s, doubles per cut up to 120 s, resets after `probeReset` of quiet |
| `probeReset` | 30 s (favors other workloads); 10 s uses freed capacity ~1.6× better but throttles other workloads ~40% more (§6.1) |
| Anti-windup | rate ≤ 1.25 × offered |
| Joiner seed | 10% of the job median, `Wmax` = median |
| Uncap after (Mode B) | 5 min verified quiet + 0–30 s jitter; insufficient/idle time does not advance it |
| Return to FixedShare (Mode A, `AdaptiveCap`) | From below the share: at the share + 60 s verified quiet + jitter. From above the share: none (stays Adaptive) |
| Return to FixedShare (Mode A, `AdaptiveBelowCap`) | At the share + 60 s verified quiet + jitter |
| `CeilingProbeQuiet` (`AdaptiveCap`) | 60 s verified quiet at the share + 0–10 s jitter before probing above the ceiling (§8.4) |
| `CeilingProbeMinUtilization` (`AdaptiveCap`) | Offered ≥ 95% of the share over the quiet period |
| Upper bound above the ceiling (`AdaptiveCap`) | None; anti-windup (≤ 1.25 × offered) only |
| Retry backoff | full jitter, base 250 ms, cap 10 s; `Retry-After` as minimum |
| `AZCOPY_RATE_LIMIT_ADAPTIVE` (Phase 4) | `enforce`; `off` only observes, `shadow` computes decisions without pacing, `enforce` paces admission |
| Controller floors (Phase 4) | Bandwidth 10 MB/s; Blob ops 10 requests/s; S3 10 requests/s |
| Admission burst (Phase 4) | 0.2 s of the current rate |

### 15.4 Buckets and range size
| Parameter | Default |
|---|---|
| Bucket capacity | Bandwidth: max(0.2 s × rate, one range). Ops parent: max(0.2 s × rate, largest admitted ops weight). |
| Initial bucket fill | empty; first requests staggered 0–1 s |
| Listing ops share | None reserved: listing and copy share the parent ops bucket (§5.1.2) |
| Admission fast path | Single atomic check, no lock, when no bucket or prefix limiter is active (§12.1) |
| Admission wake-up | One dispatcher with a single FIFO queue for listing and copy; no timer per waiting request (§12.1) |
| Prefix stream cap | 4,096 per worker; least recently used evicted (§12.1) |
| Initiators per actively paced source prefix | ≤ ¼ of the transfer-initiation pool (§5.1.1); applies only when prefix pacing is configured |
| Range growth on ops throttling | × 2 up to maximum (× 4 when r > 50%); verify the source range maximum |
| Range-growth window | Suppresses ops trips until the maximum range (API limit or memory cap) is reached or the throttled work is whole small blobs; no time limit (§5.3) |
| `MinOpsRate` | 10 requests/s per worker |
| `MinPrefixRate` | 1 request/s per prefix per worker |

### 15.5 Capped coordination
| Parameter | Default |
|---|---|
| Membership poll | 500 ms |
| Heartbeat TTL | 30 s; count only heartbeats newer than 10 s |
| Lease renew / TTL | 3 s / 10 s; coordinator recompute every 2–3 s |
| Safe floor | Each active bandwidth/ops ceiling divided by `MaxReplicas` |
| Membership → leases threshold | ~50 workers per job (or leases everywhere) |
| `MinShare` | 8 MB/s (autoscaling cap = active bandwidth ceiling ÷ `MinShare`) |

### 15.6 Learned floor
| Parameter | Default |
|---|---|
| Learned floor expiry | 24 h (tunable); in-band only, used for registration-time warnings (§7.7, §8.6) |

### 15.7 S3 source (S3→Blob, §18)
| Parameter | Default |
|---|---|
| Prefix key | Copy engine's grouping, e.g. key up to the first or second `/` |
| Non-AWS starting request rate | No universal baseline; use configured limits or job ops/concurrency bounds |
| Non-AWS request-rate control | Provider-scoped decrease on qualifying 429 or recognized 503 throttle codes (§18.4–§18.5) |
| AWS-specific profile | 5,500 GET/HEAD req/s and 3,500 write-like req/s per prefix are AWS guidance only; do not apply to other providers |
| Scope escalation | Widespread throttles escalate to the documented parent scope; prefix escalation requires provider documentation or verified concentration |
| Pre-signed URL lifetime | Longer than the expected per-object copy time plus margin; regenerate on source 403 |

AzureFiles→AzureFiles settings are unchanged (V4 §14.3.1, Appendix A.8), except for the two-share polling settings in §19.7. V4 §14.4 Mode B settings `DefaultUnmeteredRate`, `AIMDStep`, and `RecoveryQuietPeriod` are replaced by §15.3.

---

## 16. Simulation Results, Open Decisions, and Validation

### 16.1 Simulation results (models, not measurements)
| Change | Result |
|---|---|
| Dynamic β instead of fixed halving | 94% vs. 73% utilization |
| Full-speed start vs. ×1.25 slow start | Knee reached in the first second; ~23% more data in the first 30 s |
| Probabilistic vs. synchronized decrease | 99.4% vs. 95.9% utilization |
| Goodput seed + ≥ 3 throttled per interval | 989 vs. 955 MB/s after trip; needless cuts 6.9 → 0 |
| Adaptive probing past a stale value | 90% of actual in 9 s at 98.6% utilization |
| Joiners at 10% of median | Join-window throttling 7.7% → 2.2% |
| AdaptBelowCap (now `AdaptiveBelowCap`) vs. former backoff-only Strict (cap above account) | Same throughput; 1.6% vs. 33.4% throttled; cap never exceeded. `AdaptiveCap` probing above the ceiling not simulated |
| Seeding every job from a metrics estimate (considered; not adopted) | Startup external throttling −75%; identical after ~30 s |
| Probe reset 10 s vs. 30 s after other load drops (§6.1) | Freed-capacity use 64% vs. 38% for ~30 s; ~40% more throttling of other workloads at 10 s; 30 s adopted |
| Continuous metrics ceiling (considered; not adopted, §11) | External steady-state throttling → 0, at −12 points of job utilization |

Model limits: single bandwidth dimension, fixed per-worker supply, and no latency, retries, partitions, or request-rate limit unless stated. These historical models do not validate the separate-stream maximum, source-proxy denominator, or insufficient-sample behavior (§4.3.2, §7.3).

### 16.2 Open decisions
1. **Ops coordination:** implement and validate dual-dimensional leases/epochs for provider-default and explicit ops ceilings, including enumeration-only participants and runtime updates; the lease figures in §8.3 are a required design extension.
2. **Approved limits on uncapped jobs:** enforce as a ceiling, or only report?
3. **Polite setting:** in-band only (§11)?
4. **Lease mode during a Cosmos outage:** safe floor or stop?
5. **Lease timing:** TTL, renew interval, clock-skew margin (from measured Cosmos p99).
6. **Membership vs. leases:** single code path or a threshold switch?
7. **`AdaptiveCap` probing on shared accounts:** several capped jobs on one account can each probe above their ceilings independently (§8.4). Decide whether an account-level policy (for example, the polite setting in item 3) should govern this.
8. **Ambiguous S3-compatible 503s:** the current rule treats 503 without a recognized throttle code as unknown, not as throttle or quiet evidence. Decide whether sustained ambiguous 503s should ever be a weak signal, and define the evidence threshold before enabling it.
9. **Providers without published scope or request limits:** determine whether persistent throttling should first reduce bucket-level request rate and then endpoint-level rate, and whether prefix-level control is justified by provider documentation or measured concentration. Do not apply AWS's numeric prefix baseline to other providers.
10. **MinIO without configured request limits:** decide whether endpoint concurrency caps or a separately qualified timeout/latency signal is needed when the server does not return explicit throttle responses. Timeouts remain diagnostic unless this decision is made and validated.

### 16.3 To verify on a non-production account pair
1. Exact `ServerBusy` message text for each limit on both server-side copy APIs, and how source messages appear in `CopySourceErrorMessage`. For the client-side S3→Blob path, the same text on `Put Block`/`Put Blob`/`Put Block List` (target).
2. Whether each server-side copy request counts as one transaction against the source account, and whether those reads appear in the source account's `Transactions` and `Egress` metrics.
3. Maximum source range size for `PutBlockFromURL`, the single-request size limits for `Put Blob` and `PutBlobFromURL`, and the throughput effect of larger ranges.
4. Whether 429 is ever returned for Blob.
5. A single uncapped job against an account with a known raised limit: time to saturation, steady utilization, throttle ratio.
6. Two jobs on one account; a job joined by a synthetic external workload; a hot-prefix workload; a small-blob workload bound by request rate.
7. Mode A with explicit and provider-default bandwidth/ops ceilings: confirm aggregate admissions stay within both ceilings under `AdaptiveBelowCap`, and under `AdaptiveCap` while all controllers are FixedShare, including mixed endpoints, retries, and listing. For `AdaptiveCap`, confirm probing above the ceiling starts only after `CeilingProbeQuiet` of verified quiet with the share fully used, never during insufficient or idle periods, and that a qualifying throttle above the ceiling cuts per §7.4, including below the share.
8. High-throughput regression (§12): limiter enabled vs. disabled with no throttling.
9. Client-side S3→Blob path: per-worker throughput limits (NIC in/out, memory, CPU); the extra S3 GETs and egress caused by re-reading on target retries at 2%, 10%, and 25% target throttle ratios; that buffers are always returned to the memory limiter on success, failure, and cancellation; and the throttle ratio compared with the server-side path at the same account load.
10. Already-saturated account at job start (§6): measure how long the job adds load before in-band throttling trips the controllers, and the throttling it causes to existing workloads in that window.
11. S3→Blob items in §18.9.
12. Ops units and growth: recovery time of the ops controller with the relative steps in §7.5 at 8 MiB ranges and with small blobs; how long the range-growth window stays open for mixed workloads (whole small blobs plus large blobs), and the throttling it causes before reaching the maximum range.
13. Enumeration on the shared ops bucket: with listing and copy both backlogged, verify each attempt takes one parent ops token and no bandwidth token, the parent's rate/burst bound holds across `jobRps`, retries, multiple participants, and rate changes, and a throttled listing prefix doesn't block the FIFO queue. Test cancellation and fractional rates, and check whether listing still meets the 20-sample threshold at low ops rates.
14. First-minute binding dimension: for large-range and small-blob jobs, check which dimension (bandwidth or ops) trips first in-band, and that the other controller stays unaffected.
15. Counter and aggregation rules (§4.3.1–§4.3.2): test direct source and target responses, wrapped source errors, retries, non-throttle failures, unknown source status, concurrent side/dimension signals, and listing alongside high copy volume. Assert per-stream numerators and denominators, maximum rather than sum, one controller decision per tick, deterministic tie-breaking, and no double credit for client-side legs (S3-compatible reads credited only to their provider-scoped request-rate limiter, target writes only to the shared buckets).
16. Pool timing (§7.3): test 19 responses with 3 throttles over 5 s (insufficient), 20 responses with 3 throttles over 3 s (15% and 3 s qualifying coverage), overlapping side windows, and idle/unknown windows. Verify trip and quiet timers, low-rate detection limitations, and no duplicate decision from a closed pool.
17. Controller rate accounting: compare measured offered and completed admission units with actual per-side transactions, including retries, delayed completions, source and target in the same account, and server-side copy. Verify behavior when qualifying throttles coincide with zero goodput or in-flight work; the simulation has not established a safe seed for that case.
18. Listing under copy load (§5.1.2): with copy saturating the ops rate, measure listing wait time and enumeration rate, and whether slower listing delays discovering new work enough to idle copy workers.
19. AIMD decrease and recovery (§7.4–§7.5): verify fractional-ratio math and seeded randomness at 2%, 5%, 8%, 10%, and just above 10%; one decision per newly closed pool; independent worker draws; debounce episode boundaries; quiet reset even when a probabilistic cut is not selected; and no increase on a qualifying tick. Verify severe versus non-severe seeds, zero/delayed goodput guards, additive recovery toward `wmax`, probe timing after verified quiet, reset after `probeReset`, additive fallback on insufficient/pending pools, anti-windup under worker-supply limits, the `AdaptiveBelowCap` share ceiling, and no share clamp under `AdaptiveCap`. Confirm bandwidth, ops admission, and per-prefix units use the correct offered/goodput counters.
20. Mode A runtime updates (§2.1): verify compare-and-swap versions, partial-dimension updates, invalid/stale request rejection, all-participant acknowledgement, decrease behavior with in-flight requests and outstanding leases, increase propagation, self-fencing on missed updates, `AdaptiveBelowCap` rates bounded by the updated ceilings, and `AdaptiveCap` controllers with and without a recent throttle (clamp vs. return to FixedShare, §2.1).
21. `AdaptiveCap` probing above the ceiling (§8.4): simulate, then measure on an account pair where the ceiling is well below the account limit. Measure time to reach the account limit, throttling caused to external workloads during the probe, and behavior when several jobs on one account probe at the same time.

---

## 17. V4 Section Mapping

| V4 section | Status | Where |
|---|---|---|
| §1 Problem Statement | Updated | §1 |
| §2 Design Modes | Updated (contract, operating states) | §2 |
| §3 Architecture Overview | Updated | §3 |
| §4 Cosmos DB Data Model | Retained; job-state, membership, and lease documents added | Appendix A.1; §7.6, §8.2–§8.3 |
| §5.1–5.6 Mode A equal share | Retained in concept (FixedShare) | §8.1 |
| §5.7–5.8 Overshoot / join timeline | Superseded: epoch acknowledgements and leases | §8.2–§8.3 |
| §5.9 AzureFiles dual-bucket control | Retained; updated to use `GetShareStats` from source and destination shares | Appendix A.2; §19 |
| §6 Mode B Reactive AIMD | Superseded | §7 |
| §6.3 429 rationale | Corrected: 429 not documented for Blob | §4.2 |
| §7 Active Worker Tracking | Retained (membership mode) | Appendix A.3 |
| §8.1–8.2 Throttle indicators / propagation | Updated: classifier, side and dimension | §4, §14 |
| §8.3 JobPlanner | Updated: copy and enumeration operations, by dimension | §4.1, §9 |
| §8.4 Orchestrator escalation | Updated: automatic escalation dropped; versioned Mode A proactive-limit updates supported | §2.1, §9 |
| §8.5.1 AzureFiles mode switching | Retained; deltas from both shares | Appendix A.4; §19.4 |
| §8.5.2 Blob sustained detector | Superseded | §7.3 |
| §9 Unified rate limiter | Updated: two buckets, two controllers | §5 |
| §10 Scaling walkthroughs | Superseded | §7.9, §8.3 |
| §11 Cosmos failure | Retained (membership); leases added | Appendix A.5; §8.7 |
| §12.1, §12.6 Edge cases | Retained | Appendix A.6 |
| §12.2 Join overshoot | Superseded | §8.2 |
| §12.3 Idle share | Superseded: demand-aware leases | §8.3 |
| §12.4 Thundering herd | Retained and extended | §7.7, §13 |
| §12.5 Asymmetric throttling | Retained | §13 |
| §12.7 Storage throttling on capped jobs | Superseded: AdaptiveCap | §8.4 |
| §13 Metrics | Retained and extended | Appendix A.7; §14 |
| §14.1–14.3, §14.5–14.6 Config | Updated | §15 |
| §14.3.1 AzureFiles config | Retained; two-share settings added | Appendix A.8; §19.7 |
| §14.4 Mode B config | Superseded | §15.3 |
| §15.1–15.3, §15.5–15.6 Go implementation | Retained as baseline | Appendix A.9 |
| §15.4 ReactiveRateLimiter | Superseded | §7, §5 |
| Key Differences from V3 | Historical | Not reproduced |

---

## 18. S3-Compatible→Blob Scenarios

Copy from an S3-compatible source into Azure Blob Storage, using either a server-side or a client-side path. Supported source families include AWS S3, GCS, OCI, IBM COS, Alibaba OSS, MinIO, and custom S3-compatible endpoints. (Blob→Blob uses only the server-side path.) The target side, the job contract, and the controllers are the same as for Blob→Blob (§2–§13). This section covers what differs on the S3-compatible source side. Provider-specific request limits and scaling scopes are not assumed to be interchangeable.

### 18.1 Copy paths

| Path | Data flow | Source call | Target call |
|---|---|---|---|
| **Server-side** (URL APIs) | Azure Storage fetches from S3 using a pre-signed URL; bytes don't pass through the worker | Done by Azure Storage (`GET` with a range on the pre-signed URL) | `PutBlockFromURL` (+ `Put Block List`) or `PutBlobFromURL` |
| **Client-side** (streamed) | The worker downloads from S3 and uploads to Azure | S3 `GetObject` with a `Range` header | `Put Block` (+ `Put Block List`) or `Put Blob` |

- **Precedent:** AzCopy copies S3→Blob with `Put Block From URL` and pre-signed URLs generated from the AWS access key, so data moves directly between S3 and Azure Storage servers.
- **Admission and retries, server-side:** same as Blob→Blob. Each `PutBlockFromURL`/`PutBlobFromURL` attempt, including retries, takes range bytes and one ops unit (§5.1).
- **Admission and retries, client-side:** the S3 read and the Azure write are separate requests admitted to separate limits:

  | Request | Limit | Tokens per attempt |
  |---|---|---|
  | S3-compatible `GetObject` (range) | Provider-scoped source request-rate limiter (§18.5) | 1 source request token; no shared bandwidth or ops |
  | `Put Block` / `Put Blob` | Azure target ingress and transactions | Range bytes + 1 shared ops unit |
  | `Put Block List` | Azure target transactions | 1 shared ops unit |

  There's no double charge: S3 has no bandwidth signal (only `dst.ingress` drives the bandwidth controller, §18.4), and the shared ops bucket covers Azure target transactions. The range buffer is released after the `Put` body is sent; a target retry re-reads the range from S3, admitted as another S3 GET (§4.4). The bandwidth rate therefore governs bytes written into Azure. S3 egress can exceed it by the re-reads and by a one-time read-ahead burst bounded by the memory limiter (§5.1.1).

### 18.2 How S3 limits differ from Azure account limits

| Aspect | Azure Blob account (source in Blob→Blob) | S3-compatible source |
|---|---|---|
| Request-rate limit | Per account (20,000–40,000 req/s by default), plus partition limits | Provider-specific: may be account, namespace, bucket, endpoint, object, or prefix scoped. Do not assume a universal S3-compatible limit or scope. |
| Bandwidth limit | Per-account egress (50–200 Gbps by default) | Provider/deployment-specific; may be governed by network, cluster, region, account, or service limits. |
| Scaling | Fixed account targets (raisable by support) | Provider-specific. Some services scale automatically; self-hosted services may be fixed by deployment capacity. |
| Throttle signal | 503 `ServerBusy` with a message that names the limit | 429 is treated as request-rate throttling. 503 requires a recognized S3 throttle error code (§18.4); other 503 responses are unknown. |
| AWS guidance | — | AWS-specific guidance is retained in §18.5.1 and must not be generalized to other providers. |

AWS-specific factors:
- **SSE-KMS:** reads of KMS-encrypted objects are also subject to AWS KMS request quotas.
- **Cross-region:** AWS notes that 503 Slow Down can occur when requests exceed the bandwidth available for cross-region copy.
- **Cost:** AWS bills data transfer out of S3. That isn't throttling, but a customer who wants to limit egress cost should use a capped job (`jobRate`, §8) with `throttlePolicy = AdaptiveBelowCap`; `AdaptiveCap` can exceed `jobRate` (§8.4).

### 18.3 Resources per S3→Blob job

| Resource | Limit | Controlled by |
|---|---|---|
| S3-compatible read requests | Provider-specific scope and limit; no universal numeric default | Shared ops admission plus observed throttle response; optional provider-specific profile |
| S3-compatible bandwidth | Provider/deployment-specific; no universal default | Nothing directly unless a configured source cap applies. Worker network limits the client-side path. |
| Azure target ingress | Account limit (§10) | Bandwidth controller (§5.1) |
| Azure target transactions | Account limit (§10) | Ops controller (§5.1) |

In the server-side path, Azure Storage issues one ranged `GET` to S3 per `PutBlockFromURL` range (verify, §18.9), so each range costs one S3 read request. In the client-side path, each range costs one S3 read request plus one more for each target retry (§4.4).

### 18.4 Signals and classification (S3-compatible source)

| Path | Response | Key | Drives control? |
|---|---|---|---|
| Client-side / enumeration | Any S3-compatible request 429 | `src.ops` at the applicable provider scope | Yes, request-rate handling (§18.5); enumeration does not trigger bandwidth cut or range growth |
| Client-side / enumeration | 503 with error code in the shared list below | `src.ops` at the applicable provider scope | Yes, request-rate handling (§18.5); enumeration does not trigger bandwidth cut or range growth |
| Client-side / enumeration | 503 with another or missing error code | `src.unknown` | No. Record separately; backoff/retry per SDK/provider behavior. Not a throttle or quiet sample. |
| Enumeration | List API 500 `InternalError` | `src.timeout` | No. Backoff and retry the page. |
| Enumeration | List API 403/404 | — | No. Report auth or missing-resource errors; not a throttle. |
| Client-side | `GetObject` 500 `InternalError` | `src.timeout` | No. Backoff and retry. |
| Client-side | `GetObject` 403 (`AccessDenied`; expired or invalid signature) | — | No. Refresh credentials or URL, then retry. |
| Client-side | `GetObject` 404 `NoSuchKey` | — | No. Report as a missing object. |
| Server-side | 500 `CannotVerifyCopySource`, source status 429 | `src.ops` | Yes, through §18.5 |
| Server-side | 500 `CannotVerifyCopySource`, source status 503 with a recognized source error code | `src.ops` | Yes, through §18.5 |
| Server-side | 500 `CannotVerifyCopySource`, source status 503 with another or missing source error code | `src.unknown` | No. Record separately; not a throttle or quiet sample. |
| Server-side | 500 `CannotVerifyCopySource`, source status 500 | `src.timeout` | No. Backoff and retry. |
| Server-side | 500 `CannotVerifyCopySource`, no usable source status | `src.unknown` | No specific throttle. Record unknown, back off, and retry; it is not quiet evidence. |
| Server-side | 500 `CannotVerifyCopySource`, source status 403 | — | No. Regenerate the pre-signed URL (§18.7), then retry. |
| Server-side | 500 `CannotVerifyCopySource`, source status 404 | — | No. Report as a missing object. |
| Both | Any Azure target error | Unchanged (§4.3) | Unchanged |

- **Error format:**
  - **Client-side:** the S3 error code and message are in the S3 XML error body (`<Code>`, `<Message>`).
  - **Server-side:** Azure returns `CopySourceStatusCode` and, where available, `CopySourceErrorCode` / `CopySourceErrorMessage`. These are documented for Azure sources. For a non-Azure source, whether S3's error code or message is passed through is unverified (§18.9). Use the source status to distinguish 429/503; a source 503 counts as a throttle only if a recognized source error code is available. If not, classify it as unknown.
- **Shared S3 503 throttle-code list:** `SlowDown`, `TooManyRequests`, `RequestLimitExceeded`, `Throttling`, and `ThrottlingException` (case-insensitive). AWS, GCS, OCI, IBM, Alibaba, MinIO, and other S3 endpoints use the same classification profile. Provider-specific exceptions require evidence and a deliberate profile change. A 429 is a throttle regardless of error code. A 503 with any other or missing code is unknown, not a generic throttle.
- **No egress or ingress split:** S3 doesn't report which limit was hit, so there's no `src.egress` signal for S3. The bandwidth controller is driven only by Azure target signals (`dst.ingress`).

### 18.5 Control for S3-compatible sources

**1. Provider-neutral response-driven control**
- Keep the provider, endpoint, bucket, side, traffic class, path, and operation in observation metadata. Never infer a provider's request limit from the fact that its API is S3-compatible.
- Begin with the existing job-level ops admission/concurrency limits. Apply a request-rate decrease only after a qualifying stream of explicit 429s or recognized 503 throttle codes (§4.3.1, §7.3–§7.5).
- For shared or deployment-level limits, escalate from a concentrated bucket stream to the provider endpoint only when evidence spans the relevant buckets. Keep listing and object-read samples separate.
- Prefix-level control is opt-in and provider-specific. Enable it when documented by the provider or when qualified observations show repeatable concentration on that prefix. An absent/unknown prefix must remain endpoint/bucket scoped.
- Do not initialize a limiter from an unpublished provider baseline. Use a configured customer/provider ceiling where available; otherwise use the job's existing bounded ops admission and react to qualifying throttle evidence.

**2. AWS-specific prefix behavior**
- AWS documents scaling by prefix and baseline request rates (at least 5,500 GET/HEAD and 3,500 write-like requests per second per prefix). These are AWS-specific guidance, not defaults for GCS, OCI, IBM, Alibaba, MinIO, or unknown endpoints.
- Only an AWS profile may seed a prefix limiter from those documented values. Use gradual probing and per-prefix AIMD (§7.4–§7.5); treat the provider's internal partition boundaries as opaque.

**3. Provider scope and escalation**
- When a provider documents a bucket or namespace scope, use that scope for the initial controller. If throttles occur across multiple buckets in one endpoint/namespace, apply the corresponding parent controller rather than incorrectly multiplying bucket rates.
- If scope is undocumented, start at bucket/endpoint scope using observed response streams. Add narrower prefix or object scopes only after verified concentration and sufficient samples.
- For MinIO or other self-hosted endpoints, consider deployment-specific concurrency caps separately from service throttle classification; timeout/latency alone is not a throttle signal under the current rules.

**4. Range size**
Larger ranges (§5.3) reduce source read requests per byte. This can help when a provider's request-rate limit binds, but the limit's scope and value must come from its profile or observed evidence.

**Enumeration requests**
List attempts take tokens from the shared ops bucket, with no reserved share (§5.1.2), and use separate enumeration samples (§4.1). Apply the provider's documented scope where known; otherwise use bucket/endpoint scope. Do not use a copy-read baseline to initialize listing pacing. Listing throttles remain separate from GETs and target responses (§4.3.1), never trigger copy range growth, and never cut copy bandwidth.

**5. Unchanged**
The target side, Mode A / Mode B, AdaptiveCap, sample pooling, joins and leaves, and retries.

| S3-compatible throttle pattern | Response |
|---|---|
| Throttles concentrated in one documented/verified scope | Reduce the controller for that scope |
| Throttles spread across buckets sharing a documented endpoint/namespace limit | Reduce the parent endpoint/namespace controller |
| AWS SlowDown concentrated on a prefix | AWS-specific prefix AIMD; do not generalize its baseline to other providers |
| 503 with an unrecognized/missing code | Record unknown; no throttle decrease and no quiet evidence |
| No S3 throttling, Azure target throttling | Normal Blob→Blob handling (§4–§8) |

### 18.6 Start of job (S3-compatible source)
- **Azure target:** no metrics read; the job starts as in §6.
- **S3-compatible source:** no metrics read unless the provider exposes supported metrics and a provider profile explicitly enables them. Do not apply AWS's per-prefix baseline to other providers. Start under the configured job ops/concurrency bounds and react to qualified provider-specific signals.

### 18.7 Pre-signed URLs (server-side path)
- **Generation:** one per object, signed locally (SigV4 query authentication). Signing doesn't send a request to S3, so it costs no S3 request budget.
- **Expiry:** keep it longer than the object's expected copy time, plus margin. Generate lazily per object and regenerate on a source 403. SigV4 pre-signed URLs have a maximum lifetime, and temporary credentials can shorten it (verify, §18.9).
- **Security:** pre-signed URLs grant read access to the object until they expire. Never log them in full; redact the query string.

### 18.8 Mode A and Mode B for S3→Blob
- **Capped (Mode A):** the active bandwidth ceiling (explicit or provider-default) paces the bytes written into Azure; the active ops ceiling paces admitted operations. Under `AdaptiveBelowCap` these are hard caps, with adaptive control below them. Under `AdaptiveCap`, Azure target throttling drives adaptive control below the ceilings, and verified quiet at the ceilings allows probing above them (§8.4). S3-compatible request throttling is handled at the provider's documented or verified scope underneath the job-level rates.
- **Uncapped (Mode B):** Azure target controllers behave as in §7. S3-compatible source request-rate control follows §18.5; only a provider profile with documented scope and baseline may initialize scoped limiters.

### 18.9 To verify
1. How S3 errors appear through `CannotVerifyCopySource`: the source status code, and whether S3's error code or message is passed through.
2. Whether each `PutBlockFromURL` range causes exactly one ranged `GET` to S3. Is the range passed through unchanged?
3. AWS-specific per-prefix behavior: compare the documented 5,500 GET/HEAD baseline with a lower start and measure scale-up. For other providers, verify their documented request scope and whether prefix-level throttling is exposed.
4. SSE-KMS objects: whether KMS quota throttling surfaces as S3 503 SlowDown or as a different error.
5. Pre-signed URL lifetime limits with long-term vs. temporary credentials, and the error returned for an expired URL in both paths.
6. AWS cross-region copies: the SlowDown rate at high bandwidth and its effect on AWS-specific per-prefix control.
7. Client-side throughput per worker when reading from S3 over the internet vs. a private link.

---

## 19. AzureFiles→AzureFiles: Source and Destination Share Stats

> **Implementation status: File-to-File share pacing is enabled by `AZCOPY_AZFILES_STATS_POLL=true`.** Each share with supported `GetShareStats` polls proactively; unsupported shares start uncapped and recover from reactive throttling without polling. Each server-side range charges both shares and the global `--cap-mbps` cap once. Destination create and metadata attempts use the destination IOPS bucket. Source-side response feedback requires explicit copy-source status. Destination-only upload pacing for OnPrem→AzureFiles and end-to-end simulator coverage remain deferred.

The proposed design keeps the proactive/reactive dual-bucket control of V4 §5.9 (Appendix A.2), but uses `GetShareStats` results from **both** the source and destination shares. A copy reads from the source share and writes to the destination share, and either share can be the binding limit. Where this section and Appendix A.2, A.4, or A.8 differ, this section governs the proposed design.

### 19.1 Polling both shares
- Cache an unsupported `GetShareStats` result for the lifetime of the share stats source. Support is fixed by the share's SKU, so the initial probe decides it for the whole job; a supported share is never downgraded by a later poll error, which is treated as transient. Unsupported shares never poll again: controller refreshes skip polling in both uncapped and reactive mode. Transient failures are not cached as unsupported.
- **Recovery without stats:** an unsupported share runs a stats-free recovery tick every `GetShareStatsPollInterval` instead of a poller. While reactive and not currently throttled, each tick raises the IOPS and bandwidth targets by the fixed fallback steps (`IopsStep`, `BandwidthStep`). After `QuietForProactiveReturn` with no throttle on either resource, pacing is removed and the share returns to uncapped. Renewed sustained throttling halves from the observed pacer rate again.
- **Range-sized bandwidth floor:** Azure Files controllers enforce a 4 MiB/s minimum bandwidth target, matching the largest range chunk. This applies to positive proactive allocations as well as reactive AIMD, so a full-size range can acquire tokens. When a reported per-worker allocation is below 4 MiB/s, this floor intentionally permits a higher target; a zero (unlimited) reported bandwidth remains uncapped.
- Probe both shares immediately. Subsequent `GetShareStats` polls run every `GetShareStatsPollInterval` (30 s) on a shared schedule. A destination-only share's slot is offset by half an interval plus up to two seconds of jitter. A share used on both sides keeps one poller.
- Each worker keeps separate previous-counter values per share and computes per-poll deltas per share, as in V4 §5.9.3.
- **Credentials:** each poll uses that share's own credential (source credential for the source share, destination credential for the destination share). Both must allow `GetShareStats`.
- **Snapshots:** if the source is a share snapshot, poll the live source share. `GetShareStats` doesn't accept a snapshot, and the limits belong to the live share.
- **Same share:** if source and destination are the same share, poll it once and use the result for both sides (§19.5).

### 19.2 Which counters drive each controller
A copy uses source-share egress and IOPS, and destination-share ingress and IOPS.

| Share | Throttle counter | Drives |
|---|---|---|
| Source | `IopsThrottledRequestCount` delta | IOPS controller |
| Source | `EgressThrottledBytes` delta | Bandwidth controller |
| Destination | `IopsThrottledRequestCount` delta | IOPS controller |
| Destination | `IngressThrottledBytes` delta | Bandwidth controller |

Only the counter for the share's role drives its bandwidth controller. A share used on both sides uses both deltas; adding a role does not count historical throttling. Both counters are logged for diagnostics.

### 19.3 Proactive mode: limits from both shares
Each share has its own bandwidth and IOPS buckets. Its proactive targets come from its latest limits divided by the active worker count (one in the current wiring), subject to the range-sized bandwidth floor. A zero limit leaves that dimension unlimited. A copy range must pass both budgets, so the tighter share bounds it without imposing its rate on metadata requests to the other share. `BurstIopsAvailable` is transient headroom, not a steady-state baseline (V4 §5.9.3).

**Operation accounting:**

| Operation | Share(s) charged by the service | Bandwidth bucket | IOPS bucket |
|---|---|---|---|
| `PutRangeFromURL` (data) | Source read and destination write | `size` bytes per side | 1 op per side |
| `GetProperties` (source metadata) | Source | 0 | 1 op |
| Destination metadata and create calls (for example create file, set properties, set metadata) | Destination | 0 | 1 op per attempt, including SDK retries |

Each range takes one global bandwidth reservation. Range reservations are made before the SDK call, not repeated on its internal retries. If the source and destination are the same share, its buckets are charged twice. Failure cleanup can still run without waiting for destination metadata admission.

### 19.4 Reactive mode and return to proactive
- **Enter reactive:** a new throttle delta (§19.2) or sustained HTTP throttling lowers the affected share's target for that dimension. IOPS and bandwidth decrease independently; a burst of feedback inside one congestion window is debounced.
- **Seed and recover:** seed at half of that share's reported limit (or its observed reservation rate when there is no limit), subject to the floor. Recovery is additive toward that share's limit. A supported share returns to its proactive targets after both dimensions are quiet for `QuietForProactiveReturn` (60 s). An unsupported share returns to uncapped.
- **Real-time responses:** direct 429/503 responses feed the request share's controller. For `PutRangeFromURL`, an explicit 429/503 `CopySourceStatusCode` from the error body or response header feeds the source share, even if the outer status is not a throttle. An identified copy-source failure without a throttle status is not charged to the destination's throttle detector. A successful range provides a response sample for both shares (one sample for a same-share range).

### 19.5 Edge cases
| Case | Handling |
|---|---|
| Source and destination are the same share | One poll. Each range uses the share twice (one read, one write), so charge 2 × `size` bandwidth bytes and 2 IOPS tokens per `PutRangeFromURL`, or equivalently halve the effective limits. |
| Different shares in the same storage account | Treat the shares independently. Account-level limits aren't reported by `GetShareStats` and stay out of scope. |
| One share's poll fails | Keep that share's last-known limits and counters. Treat missing data as unknown, never as quiet: don't return to proactive on missing data, and don't raise rates based on the other share alone. |
| One share's stats never obtained (for example missing permission) | Pace from the share that is available, log a warning, and report that only one side is controlled. Retry the failing poll with backoff. |
| Destination share resized or limits changed during the job | Picked up on the next poll; the effective limit and shares are recomputed. |

### 19.6 OnPrem→AzureFiles
OnPrem→AzureFiles uses the same mechanism with only the destination share: `IopsThrottledRequestCount` and `IngressThrottledBytes` deltas, and the destination share's limits. The on-prem source is never polled or rate-limited (§1).

### 19.7 Configuration and metrics
| Parameter | Default | Description |
|---|---|---|
| `GetShareStatsPollInterval` | 30 s | Poll interval for each share; the recurring destination-only poller has a half-interval offset plus jitter |
| `AzureFilesShareStatsSides` | Not implemented | Proposed `Both` or `Source` rollout control |

Other AzureFiles settings are unchanged (Appendix A.8).

Metrics: label the existing Azure Files metrics with `side` (`src` or `dst`). Add `bw.worker.files_effective_limit{dimension,binding_side}` (the effective limit and which share set it) and `bw.worker.files_stats_poll_errors{side}`.

### 19.8 To verify
1. That `PutRangeFromURL` throttling on the destination share shows up in the destination share's `IopsThrottledRequestCount` and `IngressThrottledBytes`, and source throttling in the source share's counters.
2. How a source-share throttle appears on the `PutRangeFromURL` response (status, error code, wrapped details).
3. For a copy within one share, whether one range counts as two transactions and twice the bytes against the share's limits.
4. Pacing with a destination share provisioned well below the source: confirm the destination limit binds and the throttle ratio stays low.
5. Behavior when the destination credential lacks permission for `GetShareStats`.

---

## Appendix A — Retained V4 Sections (Verbatim)

The sections below are copied verbatim from `DESIGN_V4_DUAL_MODE.md`, with headings demoted one level. Where they conflict with §1–§19, §1–§19 apply.

### A.1 V4 §4 — Cosmos DB Data Model

#### 4. Cosmos DB Data Model

##### 4.1 Container: `bandwidth-management`

**Partition key:** `/jobId`

All documents for a given job are co-located in the same logical partition, enabling efficient single-partition queries.

##### 4.2 Document Types

###### Job Configuration Document

Written by Orchestrator at job registration. Workers read this to determine mode and rate.

```json
{
    "id": "job-config",
    "jobId": "job-12345",
    "type": "job-config",
    "rate": 104857600,          // bytes/s (0 or absent = uncapped)
    "maxWorkersPerJob": 50,
    "status": "ACTIVE",         // ACTIVE | THROTTLED | PAUSED | COMPLETED
    "createdAt": "2026-05-06T22:00:00Z",
    "updatedAt": "2026-05-06T22:00:00Z",
    "_etag": "..."
}
```

###### Worker Heartbeat Document

Written by each worker on every poll interval. TTL-based auto-expiry handles crash detection.

```json
{
    "id": "worker-{workerID}",
    "jobId": "job-12345",
    "type": "worker-heartbeat",
    "workerId": "worker-abc-001",
    "lastHeartbeat": "2026-05-06T22:30:00.200Z",
    "ttl": 30,                  // Cosmos DB TTL in seconds — auto-deleted after expiry
    "_etag": "..."
}
```

###### Throttle Event Document (Mode B, and Mode A storage throttling)

Written by workers on 429/503. TTL-based auto-expiry.

```json
{
    "id": "throttle-{workerID}-{timestamp}",
    "jobId": "job-12345",
    "type": "throttle-event",
    "workerId": "worker-abc-001",
    "statusCode": 429,
    "retryAfterMs": 1000,
    "timestamp": "2026-05-06T22:30:05.000Z",
    "ttl": 60                   // expires after 60s
}
```

###### Usage Metrics Document

Written by workers periodically for observability. TTL-based rolling window.

```json
{
    "id": "usage-{workerID}-{windowStart}",
    "jobId": "job-12345",
    "type": "usage-metric",
    "workerId": "worker-abc-001",
    "windowStartUtc": "2026-05-06T22:25:00Z",
    "windowDurationSec": 300,
    "bytesTransferred": 52428800000,
    "avgBps": 174762666,
    "ttl": 3600                 // keep for 1 hour
}
```

##### 4.3 Indexing Strategy

| Index | Purpose | RU Impact |
|-------|---------|-----------|
| Partition key (`/jobId`) | All queries scoped to a single job | Optimal — single-partition reads |
| Composite: `type` + `lastHeartbeat` | Count active workers efficiently | Low — partition-scoped |
| TTL policy enabled on container | Auto-cleanup of heartbeats, throttle events, metrics | Zero — system-managed |

##### 4.4 RU Cost Estimation

| Operation | Frequency | Estimated RU | Notes |
|-----------|-----------|-------------|-------|
| Worker heartbeat (upsert) | 1–5/s per worker | ~10 RU each | Point write (1KB doc) |
| Read active worker count | 1–5/s per worker | ~3 RU each | COUNT query, single partition |
| Read job config | Once per reservoir creation | ~1 RU | Point read by ID |
| Write throttle event | On 429/503 only | ~10 RU each | Infrequent in normal operation |
| Write usage metric | Every 5 min per worker | ~10 RU each | Negligible |

**At 50 workers, 1 Hz poll:** ~650 RU/s per job. At 5 Hz: ~3,250 RU/s per job. Configure poll interval based on RU budget.

---


### A.2 V4 §5.9 — AzureFiles→AzureFiles Proactive-Reactive Dual-Bucket Control

##### 5.9 AzureFiles -> AzureFiles: Proactive-Reactive Dual-Bucket Control

For AzureFiles -> AzureFiles copy, the worker maintains **two independent local token buckets** (IOPS and Bandwidth) and switches dynamically between proactive and reactive modes based on throttling signals from `GetShareStats`.

###### 5.9.1 GetShareStats Polling and Structure

Workers poll `GetShareStats` API every 30 seconds to detect throttling at the share level:

```json
{
    "ShareUsageBytes": 1099511627776,
    "ShareQuotaBytes": 1099511627776,
    "IopsLimit": 20000,
    "BurstIopsAvailable": 10000,
    "BandwidthLimitMiBps": 1000,
    "IopsThrottledRequestCount": 0,
    "EgressThrottledBytes": 0,
    "IngressThrottledBytes": 0
}
```

**Key throttle indicators:**
- `IopsThrottledRequestCount > 0`: Share-level IOPS exhaustion detected
- `EgressThrottledBytes > 0`: Egress (download) bandwidth exhaustion detected
- `IngressThrottledBytes > 0`: Ingress (upload) bandwidth exhaustion detected (for completeness, though Data Box Edge typically uploads)

###### 5.9.2 Mode Transition Logic

The worker operates in one of two modes, determined by per-poll throttle counter deltas from `GetShareStats`:

```
┌─────────────────────────────────────┐
│  GetShareStats Poll (every 30s)     │
│  Check deltas:                      │
│    deltaIopsThrottledRequestCount   │
│    deltaEgressThrottledBytes        │
└────────────┬────────────────────────┘
             │
             ├─ Both deltas == 0?
             │  YES → PROACTIVE MODE ────────────┐
             │                                   │
             │  NO → REACTIVE MODE (AIMD)        │
             │  (at least one delta > 0)         │
             │                                   │
             └───────────────────────────────────┘
                          │
                          ▼
                  ┌──────────────────┐
                  │ Token bucket     │
                  │ rates updated    │
                  │ per mode         │
                  └──────────────────┘
```

###### 5.9.3 Proactive Mode: Dual Buckets with Equal-Share

**Condition:** No new throttles in the latest poll window:
- `deltaIopsThrottledRequestCount == 0`
- `deltaEgressThrottledBytes == 0`

Use per-poll deltas (not absolute counters), because `GetShareStats` throttle counters may be cumulative:

$$
deltaIopsThrottledRequestCount = \max(currIopsThrottledRequestCount - prevIopsThrottledRequestCount, 0)
$$

$$
deltaEgressThrottledBytes = \max(currEgressThrottledBytes - prevEgressThrottledBytes, 0)
$$

In proactive mode, compute per-worker shares from `GetShareStats` limits:

$$
workerIopsShare = \frac{IopsLimit}{activeWorkerCount}
$$

$$
workerBandwidthShare = \frac{BandwidthLimitMiBps \times 1024 \times 1024}{activeWorkerCount} \text{ (bytes/s)}
$$

`BurstIopsAvailable` can be used as transient headroom, but should not be assumed as steady-state baseline.

Maintain two independent local token buckets (one per resource):

| Bucket | Rate | Capacity | Refill | Purpose |
|--------|------|----------|--------|---------|
| **IOPS** | `workerIopsShare` ops/s | `workerIopsShare × 0.2s` | Continuous (wall-clock) | Operations/second quota |
| **Bandwidth** | `workerBandwidthShare` bytes/s | `workerBandwidthShare × 0.2s` | Continuous (wall-clock) | Data transfer rate quota |

Operation accounting for AzureFiles -> AzureFiles:

| Operation | API | Bandwidth bucket | IOPS bucket |
|-----------|-----|------------------|-------------|
| Data copy | `PutRangeFromURL` | Consume `size` bytes | Consume 1 op |
| Metadata read | `GetProperties` | 0 | Consume 1 op |

Acquisition rule:
- `PutRangeFromURL(size)` must acquire **both** `size` bandwidth tokens **and** `1` IOPS token before proceeding.
- `GetProperties()` must acquire `1` IOPS token only.

Both buckets must grant tokens for the operation to proceed. If either is exhausted, the operation blocks.

Implementation note: dual-token acquisition should be atomic (reserve both or reserve none), or it must roll back the first reservation if the second fails.

###### 5.9.4 Reactive Mode: AIMD with Dual-Bucket Damping

**Condition:** `deltaIopsThrottledRequestCount > 0 OR deltaEgressThrottledBytes > 0`

On first detection of new throttling deltas, switch to reactive AIMD mode. Maintain separate target rates for IOPS and bandwidth, applying multiplicative decrease independently to each resource when its per-poll delta is non-zero:

**On throttle detection (next `GetShareStats` poll):**

```
If deltaIopsThrottledRequestCount > 0:
    targetIops_new = max(targetIops_old × 0.5, MinIops)
    iopsThrottleStreak++
    lastIopsDecreaseAt = now()

If deltaEgressThrottledBytes > 0:
    targetBandwidth_new = max(targetBandwidth_old × 0.5, MinBandwidth)
    bwThrottleStreak++
    lastBwDecreaseAt = now()

// Apply exponential backoff proportional to streak
backoffIops = BaseBackoff × 2^iopsThrottleStreak (capped at MaxBackoff)
backoffBw = BaseBackoff × 2^bwThrottleStreak (capped at MaxBackoff)
backoff = max(backoffIops, backoffBw)
sleep(backoff + jitter)
```

**On additive increase (no throttles for RecoveryQuietPeriod):**

```
if no IOPS throttles for RecoveryQuietPeriod:
    targetIops_new = min(targetIops_old + IopsStep, IopsLimit)
    iopsThrottleStreak = 0

if no Egress throttles for RecoveryQuietPeriod:
    targetBandwidth_new = min(targetBandwidth_old + BandwidthStep, BandwidthLimitMiBps × 1024 × 1024)
    bwThrottleStreak = 0
```

Backoff and multiplicative decrease are triggered by new server throttle evidence (counter deltas), not by local token exhaustion.

###### 5.9.5 Transition Back to Proactive

For cumulative counters, requiring absolute zero can prevent recovery forever. Instead, switch back to proactive when both resources remain quiet for a configurable window:
- `deltaIopsThrottledRequestCount == 0` **AND**
- `deltaEgressThrottledBytes == 0`
- for `QuietForProactiveReturn` (recommended 60s, i.e., two 30s polls)

On transition, reset AIMD state and immediately adopt the latest proactive equal-share rates from `GetShareStats`.

###### 5.9.6 Token Bucket Implementation

Implement dual buckets as separate objects, each maintaining its own rate and capacity:

```go
type DualResourceLimiter struct {
    // IOPS bucket
    iopsBucket   *LocalTokenBucket  // rate = workerIopsShare (ops/s)
    
    // Bandwidth bucket
    bwBucket     *LocalTokenBucket  // rate = workerBandwidthShare (bytes/s)
    
    // Mode state
    mode         string             // "proactive" | "reactive"
    targetIops   int64
    targetBw     int64
    
    // AIMD state (reactive mode only)
    iopsThrottleStreak    int
    bwThrottleStreak      int
    lastIopsDecreaseAt    time.Time
    lastBwDecreaseAt      time.Time
}

// Acquire both IOPS and bandwidth tokens for a data operation
func (d *DualResourceLimiter) AcquirePutRangeTokens(sizeBytes int64) (granted int64, err error) {
    iopsGrant := d.iopsBucket.Take(1)
    if iopsGrant == 0 {
        // IOPS starved — back off
        return 0, ErrIOPSExhausted
    }
    
    bwGrant := d.bwBucket.Take(sizeBytes)
    // Return the minimum of what we can send
    return bwGrant, nil
}

// Acquire only IOPS token for metadata operation
func (d *DualResourceLimiter) AcquireMetadataTokens() error {
    grant := d.iopsBucket.Take(1)
    if grant == 0 {
        return ErrIOPSExhausted
    }
    return nil
}
```

###### 5.9.7 GetShareStats Poll and Mode Update

Every 30 seconds, poll `GetShareStats` and update mode + bucket rates:

```go
func (d *DualResourceLimiter) refreshFromShareStats() {
    stats := d.getShareStats()  // Call Azure Files API

    deltaIops := max64(stats.IopsThrottledRequestCount-d.prevIopsThrottledCount, 0)
    deltaBw := max64(stats.EgressThrottledBytes-d.prevEgressThrottledBytes, 0)

    d.prevIopsThrottledCount = stats.IopsThrottledRequestCount
    d.prevEgressThrottledBytes = stats.EgressThrottledBytes

    if deltaIops > 0 || deltaBw > 0 {
        d.transitionToReactive(stats, deltaIops, deltaBw)
    } else {
        d.transitionToProactiveIfQuiet(stats)
    }
}

func (d *DualResourceLimiter) transitionToProactive(stats ShareStats) {
    d.mu.Lock()
    defer d.mu.Unlock()
    
    d.mode = "proactive"
    d.iopsThrottleStreak = 0
    d.bwThrottleStreak = 0
    
    // Set bucket rates from GetShareStats limits
    workerIopsShare := stats.IopsLimit / int64(d.activeWorkerCount)
    workerBwShare := (stats.BandwidthLimitMiBps * 1024 * 1024) / int64(d.activeWorkerCount)
    
    d.iopsBucket.SetRate(workerIopsShare)
    d.bwBucket.SetRate(workerBwShare)
}

func (d *DualResourceLimiter) transitionToReactive(stats ShareStats, deltaIops, deltaBw int64) {
    d.mu.Lock()
    defer d.mu.Unlock()
    
    d.mode = "reactive"
    
    // Initialize or apply multiplicative decrease for detected throttles
    if deltaIops > 0 {
        if d.targetIops == 0 {
            // First detection: seed from current proactive envelope
            d.targetIops = max64(stats.IopsLimit/2, MinIops)
        } else if time.Since(d.lastIopsDecreaseAt) >= d.computeDebounceWindow(d.iopsThrottleStreak) {
            d.targetIops = max64(d.targetIops/2, MinIops)
            d.iopsThrottleStreak++
            d.lastIopsDecreaseAt = time.Now()
        }
        d.iopsBucket.SetRate(d.targetIops)
    }
    
    if deltaBw > 0 {
        if d.targetBw == 0 {
            // First detection: seed from limit
            d.targetBw = max64((stats.BandwidthLimitMiBps*1024*1024)/2, MinBandwidth)
        } else if time.Since(d.lastBwDecreaseAt) >= d.computeDebounceWindow(d.bwThrottleStreak) {
            d.targetBw = max64(d.targetBw/2, MinBandwidth)
            d.bwThrottleStreak++
            d.lastBwDecreaseAt = time.Now()
        }
        d.bwBucket.SetRate(d.targetBw)
    }
}
```

---


### A.3 V4 §7 — Active Worker Tracking via Cosmos DB

#### 7. Active Worker Tracking via Cosmos DB

##### 7.1 Heartbeat Document Design

Each worker maintains a heartbeat document per job it's actively working on:

```json
{
    "id": "worker-{workerID}",
    "jobId": "{jobID}",
    "type": "worker-heartbeat",
    "workerId": "{workerID}",
    "lastHeartbeat": "2026-05-06T22:30:00.200Z",
    "ttl": 30
}
```

- **Partition key:** `jobId` — ensures worker count queries are single-partition
- **TTL:** 30 seconds — auto-deleted by Cosmos DB if worker crashes without deregistering
- **Upsert on every poll:** Refreshes `lastHeartbeat` and resets the TTL countdown

##### 7.2 Worker Registration

```go
func (w *Worker) registerForJob(jobID string) error {
    doc := WorkerHeartbeat{
        ID:            "worker-" + w.workerID,
        JobID:         jobID,
        Type:          "worker-heartbeat",
        WorkerID:      w.workerID,
        LastHeartbeat: time.Now().UTC(),
        TTL:           WorkerTTLSeconds, // 30
    }
    // Upsert — creates or replaces
    _, err := w.cosmosContainer.UpsertItem(ctx, jobID, doc, nil)
    return err
}
```

##### 7.3 Worker Deregistration (Graceful)

```go
func (w *Worker) deregisterFromJob(jobID string) error {
    docID := "worker-" + w.workerID
    _, err := w.cosmosContainer.DeleteItem(ctx, jobID, docID, nil)
    return err
}
```

##### 7.4 Query Active Worker Count

```sql
SELECT VALUE COUNT(1)
FROM c
WHERE c.jobId = @jobId
  AND c.type = "worker-heartbeat"
```

This is a single-partition query (partitioned by `jobId`), costing ~3 RU.

**Note:** Cosmos DB TTL cleanup runs asynchronously (typically within seconds of expiry but not guaranteed to be instant). The count may include a recently-crashed worker for a brief period. This is acceptable — it means workers use a slightly larger denominator (smaller share), which is conservative (under-utilization, not overshoot).

##### 7.5 Heartbeat Refresh

On every poll cycle (200ms–1s), the worker upserts its heartbeat doc:

```go
func (p *ProactiveRateLimiter) refreshHeartbeat() {
    doc := WorkerHeartbeat{
        ID:            "worker-" + p.workerID,
        JobID:         p.jobID,
        Type:          "worker-heartbeat",
        WorkerID:      p.workerID,
        LastHeartbeat: time.Now().UTC(),
        TTL:           WorkerTTLSeconds,
    }
    p.cosmosContainer.UpsertItem(ctx, p.jobID, doc, nil)
}
```

##### 7.6 TTL vs Staleness Trade-off

| TTL (seconds) | Crash detection delay | Risk |
|---------------|----------------------|------|
| 10 | 10s under-utilization after crash | Worker misses 1-2 heartbeats during GC → prematurely pruned |
| **30** | **30s under-utilization after crash** | **Safe — worker must miss 30+ heartbeats** |
| 60 | 60s under-utilization | Too slow for dynamic scaling |

**Recommendation:** TTL = 30 seconds. A worker polling every 500ms would need to fail 60 consecutive heartbeats before being pruned. This is robust against transient network issues.

---


### A.4 V4 §8.5.1 — AzureFiles Mode-Switching Details

###### 8.5.1 AzureFiles Mode-Switching Details

For AzureFiles -> AzureFiles copy, mode is determined by per-poll deltas from `GetShareStats` counters:

| Condition | Mode | Action |
|-----------|------|--------|
| `deltaIopsThrottledRequestCount == 0 AND deltaEgressThrottledBytes == 0` | **PROACTIVE** | Use `IopsLimit` and `BandwidthLimitMiBps` to set bucket rates; equal-share across active workers |
| `deltaIopsThrottledRequestCount > 0` | **REACTIVE** | Apply AIMD to IOPS bucket; exponential backoff |
| `deltaEgressThrottledBytes > 0` | **REACTIVE** | Apply AIMD to Bandwidth bucket; exponential backoff |
| Either per-poll delta > 0 | **REACTIVE** | Apply AIMD independently to each throttled resource; backoff = max(iopsBackoff, bwBackoff) |

**Key difference from HTTP-based detection:** No `Retry-After` header parsing. Instead, throttle state is derived from `GetShareStats` counter deltas, enabling:
- Independent per-resource AIMD (IOPS and bandwidth can converge at different rates)
- Deterministic transition back to proactive after a quiet window with no deltas
- No false positives from transient 429s (server-level status is authoritative)


### A.5 V4 §11 — Cosmos DB Failure Mitigation

#### 11. Cosmos DB Failure Mitigation

##### 11.1 Mode A Failure Strategy

When Cosmos DB is unreachable, Mode A workers cannot query the active worker count. Fallback:

```go
func (p *ProactiveRateLimiter) onCosmosFailure() {
    // Use pessimistic cap: assume maximum possible workers
    p.mu.Lock()
    p.currentShare = p.jobRate / int64(MaxWorkersPerJob)
    p.pacer.SetRate(p.currentShare)
    p.mu.Unlock()
}
```

| Strategy | Behavior | Throughput |
|----------|----------|-----------|
| **Pessimistic** (default) | `jobRate / MaxWorkersPerJob` = 2 MB/s per worker | Safe — never exceeds jobRate |
| **Last-known** | Keep last-seen share until Cosmos recovers | Risk of overshoot if workers have left |
| **Fail-closed** | Stop all transfers | For strict compliance scenarios |

**Recommended:** Pessimistic for first 30s, then last-known with safety margin (`lastCount × 2`).

##### 11.2 Mode B Failure Strategy

Cosmos DB failure has **zero impact** on Mode B enforcement:
- AIMD is entirely local — no external dependency
- Only throttle-event propagation and metrics reporting stop
- Workers continue in their current AIMD state
- JobPlanner loses visibility but workers still back off locally

##### 11.3 Configuration

```go
type CosmosFailureConfig struct {
    Mode           string        // "pessimistic" | "last-known" | "fail-closed"
    MaxRetries     int           // 3
    RetryBackoff   time.Duration // 200ms exponential base
    FallbackWindow time.Duration // 30s before switching to last-known
}
```

---


### A.6 V4 §12.1 and §12.6 — Edge Cases

##### 12.1 Mode A: Stale Worker Count (Crash Without Deregistration)

**Problem:** Worker crashes. Its heartbeat doc takes up to `TTL=30s` to expire. Remaining workers under-utilize.

**Mitigation:** Acceptable trade-off. Under-utilization is conservative (safe). The 30s TTL is chosen to balance:
- Too short (5s): Normal GC pauses or network blips cause false deregistration
- Too long (60s): Extended under-utilization after crash

**Alternative:** Workers can also check heartbeat timestamps themselves and only count docs with `lastHeartbeat > now - 2×pollInterval`. This provides faster detection than TTL alone:

```sql
SELECT VALUE COUNT(1)
FROM c
WHERE c.jobId = @jobId
  AND c.type = "worker-heartbeat"
  AND c.lastHeartbeat > @cutoff
```

Where `@cutoff = now - 10s` (configurable). This catches stale workers faster than TTL expiry.


##### 12.6 Job Completion Race

**Orchestrator** updates job-config doc: `status = "COMPLETED"`. Workers check job status on each poll and stop if completed:

```go
func (p *ProactiveRateLimiter) pollLoop() {
    for {
        select {
        case <-ticker.C:
            jobConfig := p.readJobConfig()
            if jobConfig.Status == "COMPLETED" || jobConfig.Status == "PAUSED" {
                p.Stop()
                return
            }
            p.refreshHeartbeat()
            count := p.queryActiveWorkerCount()
            p.updateShare(count)
        case <-p.stopCh:
            return
        }
    }
}
```


### A.7 V4 §13 — Metrics & Observability

#### 13. Metrics & Observability

##### 13.1 Per-Job Metrics

| Metric | Source | Mode A | Mode B |
|--------|--------|--------|--------|
| `bw.job.actual_bps` | Cosmos usage-metric docs | ✓ | ✓ |
| `bw.job.actual_pct` | `bps / jobRate × 100` | ✓ | n/a |
| `bw.job.active_workers` | COUNT query on heartbeat docs | ✓ | ✓ |
| `bw.job.worker_share` | `jobRate / activeWorkers` | ✓ | n/a |
| `bw.job.throttle_events` | COUNT query on throttle-event docs | ✓ | ✓ |
| `bw.job.status` | Job-config doc | ✓ | ✓ |

##### 13.2 Per-Worker Metrics (Local, emitted to telemetry)

| Metric | Source | Mode A | Mode B |
|--------|--------|--------|--------|
| `bw.worker.effective_rate` | local gauge | ✓ | ✓ (when capped) |
| `bw.worker.tokens_available` | local token bucket | ✓ | ✓ (when capped) |
| `bw.worker.consumed_bps` | local counter | ✓ | ✓ |
| `bw.worker.aimd_state` | "uncapped" / "capped" | n/a | ✓ |
| `bw.worker.target_rate` | local gauge | n/a | ✓ |
| `bw.worker.throttle_streak` | local counter | ✓ | ✓ |
| `bw.worker.backoff_ms` | local gauge | ✓ | ✓ |
| `bw.worker.poll_latency_ms` | Cosmos query RTT | ✓ | ✓ |
| `bw.worker.active_count_seen` | from poll | ✓ | ✓ |

##### 13.3 System Metrics

| Metric | Source |
|--------|--------|
| `bw.cosmos.ru_consumed` | Cosmos DB diagnostics |
| `bw.cosmos.query_latency_ms` | Client-side |
| `bw.cosmos.failure_rate` | Client errors |
| `bw.active_jobs` | Job-config doc count where status=ACTIVE |
| `bw.total_active_workers` | Sum of worker counts across jobs |

---


### A.8 V4 §14.3.1 — AzureFiles-AzureFiles Specific Config

##### 14.3.1 AzureFiles-AzureFiles Specific Config

| Parameter | Default | Description |
|-----------|---------|-------------|
| `GetShareStatsPollInterval` | 30s | How frequently to call `GetShareStats` API to refresh limits and detect throttles |
| `BurstWindowBandwidth` | 0.2s | Local token bucket burst capacity for bandwidth = `rate × window` |
| `BurstWindowIops` | 0.2s | Local token bucket burst capacity for IOPS = `rate × window` |
| `EnableDualResourceControl` | true | Enable separate IOPS and Bandwidth token buckets |
| `MinIops` | 100 ops/s | AIMD floor for IOPS in reactive mode |
| `MinBandwidth` | 1 MB/s | AIMD floor for bandwidth in reactive mode |
| `IopsStep` | 100 ops/s | Additive increase step for IOPS per `RecoveryQuietPeriod` |
| `BandwidthStep` | 1 MB/s | Additive increase step for bandwidth per `RecoveryQuietPeriod` |
| `RecoveryQuietPeriodAzureFiles` | 1s | Quiet time without throttle counters before additive increase |
| `BaseBackoffAzureFiles` | 250ms | Exponential backoff base for dual-bucket AIMD |
| `MaxBackoffAzureFiles` | 10s | Exponential backoff ceiling for dual-bucket AIMD |


### A.9 V4 §15.1–15.3, §15.5–15.6 — Go Implementation Baseline

#### 15. Go Implementation

##### 15.1 Constants & Interfaces

```go
package bandwidth

import (
    "math"
    "sync"
    "time"
)

const (
    PollInterval       = 500 * time.Millisecond
    PollsPerSecond     = 2
    MaxGrantCap        = 4 * 1024 * 1024  // 4MB
    MaxConcurrentJPs   = 4
    CleanupDelay       = 30 * time.Second
    WorkerTTLSeconds   = 30
    BurstWindow        = 200 * time.Millisecond
    MaxWorkersPerJob   = 50

    // Mode B defaults
    DefaultUnmeteredRate = 100 * 1024 * 1024  // 100 MB/s
    MinRate              = 1 * 1024 * 1024     // 1 MB/s
    AIMDStep             = 1 * 1024 * 1024     // 1 MB/s
    RecoveryQuietPeriod  = 1 * time.Second
    UncapAfter           = 5 * time.Minute
    UncapJitter          = 30 * time.Second
    BaseBackoff          = 250 * time.Millisecond
    MaxBackoff           = 10 * time.Second
)

type RateLimiter interface {
    AcquireTokens(requested int64) int64
    HandleResponse(statusCode int, responseTime time.Duration, retryAfterSec float64)
    AddRef()
    Release()
    RefCount() int
    Stop()
}
```

##### 15.2 Local Token Bucket (Shared by Both Modes)

```go
type LocalTokenBucket struct {
    mu       sync.Mutex
    tokens   float64
    rate     float64   // bytes/s
    capacity float64   // burst cap
    lastTime time.Time
}

func NewLocalTokenBucket(rate int64, burstWindow time.Duration) *LocalTokenBucket {
    return &LocalTokenBucket{
        tokens:   float64(rate) * burstWindow.Seconds(),
        rate:     float64(rate),
        capacity: float64(rate) * burstWindow.Seconds(),
        lastTime: time.Now(),
    }
}

func (tb *LocalTokenBucket) Take(requested int64) int64 {
    tb.mu.Lock()
    defer tb.mu.Unlock()

    now := time.Now()
    elapsed := now.Sub(tb.lastTime).Seconds()
    tb.lastTime = now

    // Refill
    tb.tokens = math.Min(tb.tokens+tb.rate*elapsed, tb.capacity)

    // Grant
    grant := math.Min(float64(requested), tb.tokens)
    if grant < 0 {
        grant = 0
    }
    tb.tokens -= grant
    return int64(grant)
}

func (tb *LocalTokenBucket) SetRate(rate int64) {
    tb.mu.Lock()
    tb.rate = float64(rate)
    tb.capacity = float64(rate) * BurstWindow.Seconds()
    tb.mu.Unlock()
}

func NewUnlimitedTokenBucket() *LocalTokenBucket {
    return &LocalTokenBucket{
        tokens:   math.MaxFloat64,
        rate:     math.MaxFloat64,
        capacity: math.MaxFloat64,
        lastTime: time.Now(),
    }
}
```

##### 15.3 Mode A — ProactiveRateLimiter

```go
type ProactiveRateLimiter struct {
    mu sync.Mutex

    // State
    jobID              string
    workerID           string
    jobRate            int64
    activeWorkerCount  int64
    currentShare       int64
    localThrottleFactor float64  // 1.0 = no storage throttle, <1 = backed off

    // Local pacing
    pacer *LocalTokenBucket

    // Cosmos DB
    cosmosContainer CosmosContainer

    // Lifecycle
    refCount int
    stopCh   chan struct{}
}

func NewProactiveRateLimiter(jobID, workerID string, jobRate int64, cosmos CosmosContainer) *ProactiveRateLimiter {
    p := &ProactiveRateLimiter{
        jobID:               jobID,
        workerID:            workerID,
        jobRate:             jobRate,
        activeWorkerCount:   1,
        currentShare:        jobRate,
        localThrottleFactor: 1.0,
        pacer:               NewLocalTokenBucket(jobRate, BurstWindow),
        cosmosContainer:     cosmos,
        refCount:            1,
        stopCh:              make(chan struct{}),
    }

    // Initial registration + poll
    p.refreshHeartbeat()
    count := p.queryActiveWorkerCount()
    p.updateShareLocked(count)

    go p.pollLoop()
    return p
}

func (p *ProactiveRateLimiter) AcquireTokens(requested int64) int64 {
    grant := p.pacer.Take(min64(requested, MaxGrantCap))
    return grant
}

func (p *ProactiveRateLimiter) HandleResponse(statusCode int, responseTime time.Duration, retryAfterSec float64) {
    if IsThrottleResponse(statusCode) {
        p.publishThrottleEvent(statusCode, int64(retryAfterSec*1000))

        // Secondary local throttle — reduce below equal share
        p.mu.Lock()
        p.localThrottleFactor = math.Max(p.localThrottleFactor*0.5, 0.1)
        effectiveRate := int64(float64(p.currentShare) * p.localThrottleFactor)
        p.pacer.SetRate(effectiveRate)
        p.mu.Unlock()

        backoff := computeBackoff(1, retryAfterSec)
        time.Sleep(backoff)
    } else if p.localThrottleFactor < 1.0 {
        // Recover throttle factor
        p.mu.Lock()
        p.localThrottleFactor = math.Min(p.localThrottleFactor+0.1, 1.0)
        effectiveRate := int64(float64(p.currentShare) * p.localThrottleFactor)
        p.pacer.SetRate(effectiveRate)
        p.mu.Unlock()
    }
}

func (p *ProactiveRateLimiter) pollLoop() {
    ticker := time.NewTicker(PollInterval)
    defer ticker.Stop()

    for {
        select {
        case <-ticker.C:
            // Check job status
            config, err := p.readJobConfig()
            if err == nil && (config.Status == "COMPLETED" || config.Status == "PAUSED") {
                p.Stop()
                return
            }

            // Heartbeat + count
            p.refreshHeartbeat()
            count := p.queryActiveWorkerCount()
            p.updateShare(count)

        case <-p.stopCh:
            p.deregister()
            return
        }
    }
}

func (p *ProactiveRateLimiter) updateShare(count int64) {
    p.mu.Lock()
    defer p.mu.Unlock()
    p.updateShareLocked(count)
}

func (p *ProactiveRateLimiter) updateShareLocked(count int64) {
    if count < 1 {
        count = 1
    }
    p.activeWorkerCount = count
    p.currentShare = p.jobRate / count
    effectiveRate := int64(float64(p.currentShare) * p.localThrottleFactor)
    p.pacer.SetRate(effectiveRate)
}

func (p *ProactiveRateLimiter) onCosmosFailure() {
    // Pessimistic fallback
    p.mu.Lock()
    p.currentShare = p.jobRate / int64(MaxWorkersPerJob)
    p.pacer.SetRate(p.currentShare)
    p.mu.Unlock()
}

func (p *ProactiveRateLimiter) Stop() {
    close(p.stopCh)
}

func (p *ProactiveRateLimiter) AddRef()      { p.mu.Lock(); p.refCount++; p.mu.Unlock() }
func (p *ProactiveRateLimiter) Release()     { p.mu.Lock(); p.refCount--; p.mu.Unlock() }
func (p *ProactiveRateLimiter) RefCount() int { p.mu.Lock(); defer p.mu.Unlock(); return p.refCount }
```


##### 15.5 Helper Functions

```go
func IsThrottleResponse(statusCode int) bool {
    return statusCode == 429 || statusCode == 503
}

func computeBackoff(streak int, retryAfterSec float64) time.Duration {
    if retryAfterSec > 0 {
        return time.Duration(retryAfterSec * float64(time.Second))
    }
    backoff := BaseBackoff * time.Duration(1<<streak)
    if backoff > MaxBackoff {
        backoff = MaxBackoff
    }
    // Add ±20% jitter
    return addJitter(backoff, 0.2)
}

func addJitter(d time.Duration, fraction float64) time.Duration {
    jitter := time.Duration(float64(d) * fraction * (2*rand.Float64() - 1))
    return d + jitter
}

func randomDuration(min, max time.Duration) time.Duration {
    return min + time.Duration(rand.Int63n(int64(max-min)))
}

func min64(a, b int64) int64 {
    if a < b { return a }
    return b
}

func max64(a, b int64) int64 {
    if a > b { return a }
    return b
}
```

##### 15.6 Worker Integration

```go
type Worker struct {
    mu           sync.Mutex
    workerID     string
    rateLimiters map[string]RateLimiter
    cosmosContainer CosmosContainer
}

func (w *Worker) getOrCreateRateLimiter(jobID string, jobRate int64) RateLimiter {
    w.mu.Lock()
    defer w.mu.Unlock()

    rl, exists := w.rateLimiters[jobID]
    if exists {
        rl.AddRef()
        return rl
    }

    if jobRate > 0 {
        rl = NewProactiveRateLimiter(jobID, w.workerID, jobRate, w.cosmosContainer)
    } else {
        rl = NewReactiveRateLimiter(jobID, w.workerID, w.cosmosContainer)
    }

    w.rateLimiters[jobID] = rl
    return rl
}

func (w *Worker) releaseRateLimiter(jobID string) {
    w.mu.Lock()
    rl := w.rateLimiters[jobID]
    w.mu.Unlock()

    rl.Release()

    if rl.RefCount() == 0 {
        time.AfterFunc(CleanupDelay, func() {
            if rl.RefCount() == 0 {
                rl.Stop()
                w.mu.Lock()
                delete(w.rateLimiters, jobID)
                w.mu.Unlock()
            }
        })
    }
}

func (w *Worker) processLoop(queue <-chan JobPlan) {
    sem := make(chan struct{}, MaxConcurrentJPs)

    for jp := range queue {
        sem <- struct{}{}
        go func(jp JobPlan) {
            defer func() { <-sem }()

            rl := w.getOrCreateRateLimiter(jp.JobID, jp.JobRate)
            defer w.releaseRateLimiter(jp.JobID)

            w.processJobPlan(jp, rl)
        }(jp)
    }
}

func (w *Worker) processJobPlan(jp JobPlan, rl RateLimiter) {
    for _, file := range jp.Files {
        for offset := int64(0); offset < file.Size; {
            size := min64(blockSize, file.Size-offset)

            granted := rl.AcquireTokens(size)
            if granted == 0 {
                time.Sleep(10 * time.Millisecond)
                continue
            }

            statusCode, respTime, retryAfter := transferBlock(file, offset, granted)
            rl.HandleResponse(statusCode, respTime, retryAfter)

            if !IsThrottleResponse(statusCode) {
                offset += granted
            }
        }
    }
}
```

---
