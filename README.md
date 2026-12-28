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
30-second commands, no prewarming, no automatic resume or timeout renewal, no
injected model/database credentials, and Internet access requested off. Files
and returned stdout/stderr are limited to 1 MiB each. A command timeout or other
uncertain execution failure triggers a bounded attempt to destroy the workspace;
TTL remains the fallback if deletion fails. Initialization failures also attempt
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
