# sandbox-manager

gRPC service that owns all sandbox pods in our k8s cluster. Runtimes submit
**tool calls** and get results — they never see a sandbox. See the design
docs 《沙箱技术方案》(v1) and 《沙箱技术方案 v2》 for rationale and non-goals.

- Sandboxes live in the `pi-sandbox` namespace; the manager runs in `pi-sandbox-system`.
- A **pool controller** keeps `POOL_SIZE` ready sandboxes warm at all times.
- Every `Execute` runs in a **fresh, single-use sandbox** that is destroyed
  right after the call — sandboxes are anonymous and stateless.
- The manager is stateless: pool phase, sandbox ID, creation time and TTL are
  stored as labels/annotations on the Pod itself.
- A built-in reaper deletes v1 sandboxes that outlive their TTL (default 15 min).

## API

Defined in the [`Duke-ECE/protos`](https://github.com/Duke-ECE/protos) repo,
consumed as the Go module `github.com/Duke-ECE/protos`:

**`sandbox.v2.SandboxExecutorService`** — what runtimes call:

- `Execute(tool, input, timeout_seconds?) → (exit_code, stdout, stderr, truncated)`
  - built-in tools: `shell` (`/bin/sh -c`), `python` (`python3 -c`); extend via `TOOLS`

**`sandbox.v1.SandboxManagerService`** — ops/debug only (not for runtimes):

- `CreateSandbox(image?, ttl_seconds?) → sandbox_id`
- `DeleteSandbox(sandbox_id)`

**`sandbox.v3.SessionSandboxService`** — opt-in Cube development pilot (registered only when `CUBE_API_URL` is set):

- `EnsureSessionSandbox(session_id, profile_id?)` creates or reconnects a Cube workspace.
- `ExecuteTool` runs typed `read`, `write`, `edit`, and `bash` operations.
- `PutResource` and `GetResource` stream bounded files under `/workspace`.
- `CloseSessionSandbox` destroys the workspace; `GetSessionSandboxStatus` reports the manager state.

**Internal upload staging** — when `WORKSPACE_UPLOAD_TOKEN` is set, the
workspace lifecycle manager also listens on private port 50054 for
gateway-authenticated `/api/uploads*` batch staging and
`POST /internal/uploads/<batch>/import`. Batch metadata lives under
`WORKSPACE_UPLOAD_STATE_DIR`; bytes live in the workspace OSS bucket's
`incoming/` prefix. It requires one manager replica in this first release.

The pilot uses one manager replica. It recovers session bindings from Cube sandbox metadata at startup, but has no durable compare-and-swap store or service authentication yet. Do not enable it for general production traffic. See the [Cube integration design](https://github.com/Duke-ECE/managed-agents-design/tree/main/requirements/0005-cubesandbox-integration).

Errors use standard gRPC status codes (`INVALID_ARGUMENT`, `RESOURCE_EXHAUSTED`,
`DEADLINE_EXCEEDED`, …). Server reflection is enabled for `grpcurl`.

## Configuration (env vars)

| Var | Default | Meaning |
|---|---|---|
| `SANDBOX_NAMESPACE` | `pi-sandbox` | where sandbox pods are created |
| `DEFAULT_IMAGE` | `busybox:1.36` | pool sandbox image (stand-in until a sandbox-worker image exists) |
| `MAX_SANDBOXES` | `10` | total pool cap (`RESOURCE_EXHAUSTED` beyond) |
| `DEFAULT_TTL_SECONDS` | `900` | v1 sandbox TTL when the request doesn't specify one |
| `POOL_SIZE` | `3` | ready sandboxes kept warm for Execute |
| `EXEC_TIMEOUT_SECONDS` | `60` | default per-call timeout (capped at 300) |
| `MAX_OUTPUT_BYTES` | `1048576` | per-stream output truncation |
| `TOOLS` | `{"shell":["/bin/sh","-c"],"python":["python3","-c"]}` | JSON tool → command-prefix map |
| `CUBE_API_URL` | unset | CubeAPI HTTPS URL; unset disables v3 |
| `CUBE_API_KEY` | unset | CubeAPI key, required by the current test cluster; load from a Kubernetes Secret, never a ConfigMap |
| `CUBE_TEMPLATE_ID` | unset | Cube template ID; required when `CUBE_API_URL` is set |
| `CUBE_PROXY_NODE_IP` | unset | Host to dial for CubeProxy data traffic (current pilot: `cube.weihao.duckdns.org`) |
| `CUBE_PROXY_PORT_HTTP` | `80` | CubeProxy dial port (current pilot: `10443`) |
| `CUBE_PROXY_SCHEME` | `http` for port 80, `https` for port 443 | Data-plane scheme (current pilot: `https`) |
| `CUBE_SANDBOX_DOMAIN` | `cube.app` | Domain used in generated sandbox hosts (current pilot: `weihao.duckdns.org`) |
| `CUBE_MAX_SESSIONS` | `10` | Maximum active v3 session sandboxes in this manager replica |
| `CUBE_TTL_SECONDS` | `1800` | Cube sandbox idle timeout |
| `CUBE_MAX_RESOURCE_BYTES` | `1048576` | Maximum upload or download per file |
| `CUBE_MAX_OUTPUT_BYTES` | `1048576` | Maximum stdout and stderr bytes returned per command |
| `CUBE_MAX_RUN_SECONDS` | `60` | Hard cap on a command timeout |
| `WORKSPACE_UPLOAD_TOKEN` | unset | Dedicated gateway bearer token for the private upload staging service; unset disables it |
| `WORKSPACE_UPLOAD_STATE_DIR` | unset | Persistent directory for per-owner batch metadata; required when `WORKSPACE_UPLOAD_TOKEN` is set |

## Local development

### Alibaba Cloud standalone pilot (local verification only)

An opt-in Alibaba provider implements the existing `sandbox.v3` session port.
Set `SANDBOX_PROVIDER=aliyun` to select a v3-only server; it does not load
Kubernetes configuration, start a pod pool, or contact CubeSandbox. The default
provider remains the existing Kubernetes/Cube path. Invalid provider names fail
startup rather than selecting a fallback.

| Variable | Default | Behavior |
| --- | --- | --- |
| `SANDBOX_PROVIDER` | `kubernetes` | `aliyun` explicitly enables the standalone pilot |
| `POLYAGENT_ALI_SANDBOX` | unset | Required Alibaba sandbox API key; manager only |
| `ALI_SANDBOX_REGION` | `cn-hangzhou` | Region used for API and sandbox domains |
| `ALI_SANDBOX_OWNER` | unset | Required stable deployment identifier, 1–64 alphanumeric, hyphen or underscore characters |
| `ALI_SANDBOX_TEMPLATE_ID` | unset | Required template accessible to the key's Team |
| `SANDBOX_SERVICE_TOKEN` | unset | Required internal bearer token; never the Alibaba key |

The API/domain configuration follows Alibaba's [E2B integration guide](https://help.aliyun.com/zh/agent-sandbox/e2b-sdk-integration-parameter-description).
Data-plane RPCs and file requests use the instance-specific
`49983-<sandbox-id>.<region>.sandbox.aliyuncs.com` hostname. The adapter validates
the ID and pins the regional suffix rather than using E2B's shared gateway.
The adapter pins `github.com/aliyun-fc/e2b-go-sdk` to
`v0.0.0-20260902102031-b539ebd3e79b` for its Alibaba-supported E2B wire protocol.
It overrides ambient E2B settings and refuses redirects. Provider error bodies
are not returned to callers.

Cost guardrails are deliberately fixed for this pilot: one concurrent session
per manager replica, 300-second instance timeout with kill (not pause),
30-second commands, no prewarming, no automatic resume or timeout renewal, and
no injected model/database credentials. Internet access is enabled by default
and can be disabled with `ALI_SANDBOX_INTERNET_ACCESS=0`. Files and returned
stdout/stderr are limited to 1 MiB each. A command timeout or other uncertain
execution failure triggers a bounded attempt to destroy the workspace; TTL
remains the fallback if deletion fails. Initialization failures also attempt
cleanup. An uncertain create blocks further creates until restart and inspection.
These are resource limits, not a currency budget or a promise of free usage.

The SDK's connect operation can renew/resume instances, so the adapter instead
keeps handles only for instances created by this process. Startup performs a
read-only owned-instance listing. If an instance with this deployment owner
exists after a restart, startup fails closed: wait for its TTL/verify cleanup,
then restart. Do not change the owner identifier to bypass this guard. Shutdown
drains gRPC for up to five seconds; remaining cloud resources rely on their
original TTL. Persistent recovery and a cleanup janitor are not implemented.
Use one replica; the concurrency limit is not distributed. Existing process-local
session tombstones do not survive restarts, so use new test sessions after restart.

All RPCs, including resource streams and reflection, require
`authorization: Bearer <SANDBOX_SERVICE_TOKEN>`. The plaintext gRPC listener must
stay on a private local container network with no published host port. The
base deployment's pinned runtime/gateway do not send this token. Compatible
client changes have now been tested in local feature branches. Compatible local
amd64 images have been built and isolated startup checks passed, but no images
are released: **do not enable Compose with the old images**. A bounded live
`base` template test passed in `cn-hangzhou` on 2026-12-28. The compatible
images were subsequently enabled in local Compose under an explicit local-only
CI exception; browser chat executed `pwd` and cleanup was verified. Production
deployment is unchanged. Credentials remain in ignored local environment files.

Default tests use a simulated HTTP cloud boundary and local gRPC TCP listeners.
The separate `TestAlibabaLiveLifecycle` test is skipped unless
`POLYAGENT_ALI_LIVE_TEST=1` is explicitly set. It requires the provider key, owner,
region and template variables above, generates an ephemeral internal token, and
uses production assembly over loopback TCP. It creates one billable instance,
checks bash/write/edit/read, then deletes it and verifies no owned instance
remains. Never enable it in CI or retry automatically after uncertain cleanup.
The standalone live test verifies these operations; separate local browser
verification covered one command. Neither verifies network enforcement,
other templates, or billing amounts.
See requirement [0008](https://github.com/Duke-ECE/managed-agents-design/tree/main/requirements/0008-aliyun-sandbox)
for remaining delivery gates (the record is local until published).

### Lifecycle implementation foundation (not enabled)

Requirement 0009 development has started in `internal/sessioncube/lifecycle*.go`.
The side-effect-free planner distinguishes idle pause, same-instance resume,
archival wake, bounded renewal/retry, and commit-before-destroy decisions. It
never treats model-task waits, queued work, or transfers as idle. Uncertain task
leases require inspection, not replay. A prior saved workspace generation does
not authorize destroying a newer one. Timing policy validation rejects missing
deployment ceilings and infeasible archive/recovery budgets.

This is a tested domain foundation, **not an enabled lifecycle scheduler**.
The timing subset is not yet an administrator API or persisted policy. The
existing pilot still uses its fixed 300-second kill timeout. Durable fenced
operations, revision persistence, task heartbeats, provider pause/resume/renew,
OSS archive/restore, quota scheduling, and the console remain delivery gates.
The planner's `preserve_unsaved` action requires a future bounded preservation
worker and visible error state; it does not promise indefinite retention.
No policy environment variables or public RPCs are introduced by this foundation.

The bounded regular-file archive codec in `internal/sessioncube/archive.go`
checks relative paths, file counts/sizes, file/directory collisions, regular-file
types and a trusted whole-archive SHA-256 digest before returning restore data.
It is not yet a recursive exporter, quiescence mechanism or durable archive
commit service. The caller must restore into a fresh staging tree, not write
over an existing tree containing untrusted symlinks. Empty directories, links,
ownership and special filesystem metadata are not represented in this first
codec. Runtime archive restoration remains disabled.

Two additional opt-in capability tests are available in the Alibaba adapter:

- `POLYAGENT_ALI_LIFECYCLE_LIVE_TEST=1` with
  `go test ./internal/infrastructure/aliyun -run '^TestAlibabaLivePauseResume$' -v -count=1 -timeout=240s`
  creates one paid instance, verifies explicit pause/read-only status,
  same-instance file recovery and timeout renewal, then deletes it. Manual pause
  retains billable storage; do not rely on the original running TTL for cleanup.
- `POLYAGENT_ALI_ARCHIVE_LIVE_TEST=1` with
  `go test ./internal/infrastructure/aliyun -run '^TestAlibabaLiveArchiveRestore$' -v -count=1 -timeout=300s`
  uses two sequential paid instances and one tiny development OSS object to
  verify upload/integrity, source destruction, replacement creation and file
  recovery. It verifies deletion of both instance resources and the test object.
  This test additionally needs `POLYAGENT_OSS_ACCESS_KEY_ID`,
  `POLYAGENT_OSS_ACCESS_KEY_SECRET`, `POLYAGENT_OSS_REGION`,
  `POLYAGENT_OSS_BUCKET`, `POLYAGENT_OSS_PREFIX`, and `POLYAGENT_OSS_ENDPOINT`.
  All are required, without defaults, only when that test is enabled. The probe
  restricts storage to the prepared `polyagent-dev-workspaces` bucket,
  `workspaces/dev/` prefix and Hangzhou HTTPS endpoint.

These tests call the pinned cloud SDKs directly for capabilities not exposed by
the pilot RPCs; they do not validate an automatic scheduler or durable latest
archive pointer. They passed locally on 2026-12-28 (13.70 s and 11.53 s), with
three total serial instances and a 273-byte OSS archive; cleanup was confirmed.
Observed wall time is not a billing measurement. Never enable these gates in CI
or rerun after uncertain cleanup. The additional dependency
`github.com/aliyun/alibabacloud-oss-go-sdk-v2 v1.6.2` is the official OSS SDK,
used for signed upload/download/delete in the opt-in test rather than custom
authentication code. No cloud credentials are copied into the sandbox or Git.

### Workspace metadata persistence (preflight only)

The `sessioncube.WorkspaceStore` port now has memory and Supabase PostgREST
implementations. Documents contain deployment/session/owner identity, a monotonic
revision, provider binding, lifecycle projection, pinned policy snapshot and the
last committed archive manifest. Insert-only creation and revision-filtered
updates reject stale writers. Reads are owner-scoped; reconciliation listing uses
deployment-scoped session-ID keyset pagination. Metadata CAS is not fencing of
already-running provider operations: operation leases and fleet quotas remain
required before enabling the scheduler.

`CommitWorkspaceArchive` records the manifest and matching workspace generation
in one CAS write after the caller has verified the upload. It rejects active or
uncertain writers and mismatched generations. A failed database write does not
mark files saved. The store validates document structure; the lifecycle service
must separately validate timing policy against verified deployment ceilings.
There is no browser access, automatic schema migration, or automatic cloud action.

Migration: `supabase/migrations/20261228180000_sandbox_workspace_states.sql`.
It enables RLS with no browser policies, grants table access only to the service
role, and guards immutable identity/incrementing revisions with a trigger.
`test/workspace_metadata.sql` exercises CAS and role restrictions in a disposable
database after applying that migration; it rolls back test rows. Verified on an
isolated local PostgreSQL 17 container, not yet applied to Supabase.

The binary exposes a read-only deployment preflight:

```sh
SANDBOX_WORKSPACE_STATE_BACKEND=memory ALI_SANDBOX_OWNER=dev \
  go run -buildvcs=false ./cmd/server check-workspace-state
```

| Variable | Default | Preflight behavior |
| --- | --- | --- |
| `SANDBOX_WORKSPACE_STATE_BACKEND` | unset | Required for this command: `memory` or `postgrest`; normal pilot startup ignores it |
| `ALI_SANDBOX_OWNER` | unset | Required deployment identifier for the scoped read |
| `SUPABASE_URL` | unset | Required with `postgrest`; HTTPS project base URL, or loopback HTTP for local tests |
| `SUPABASE_SERVICE_ROLE_KEY` | unset | Required with `postgrest`; server-only, never a browser variable |

The preflight exits without starting gRPC, accessing Alibaba/OSS, or writing
records. It is not an end-to-end health check or write-permission test. Current
chat still uses the old in-memory pilot; this command does not turn on recovery
or a scheduler. A timed-out metadata write has an uncertain outcome: reload the
revision before deciding what to do, never blindly repeat a cloud operation.

### Existing Kubernetes mode

Requires Go 1.25 and a kubeconfig with access to the cluster
(`~/.kube/config` or `$KUBECONFIG`). The proto contract lives in
[`Duke-ECE/protos`](https://github.com/Duke-ECE/protos) — to pick up API
changes, `go get github.com/Duke-ECE/protos@latest`.

```sh
make build test       # standard Makefile; `make gates` before every push
make run              # serves on :50051

grpcurl -plaintext localhost:50051 list
grpcurl -plaintext localhost:50051 sandbox.v2.SandboxExecutorService/Execute \
  -d '{"tool":"shell","input":"echo hello"}'
```

## Deploy

CI builds and pushes `ghcr.io/duke-ece/sandbox-manager` on every push to
main, then applies `k8s.yaml` (requires the `KUBE_CONFIG` repo secret, same as
the other managed-agents repos). Manual deploy:

```sh
kubectl apply -f k8s.yaml
```
