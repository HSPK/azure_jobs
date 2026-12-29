# Volcano

Use this before submitting/managing Volcano. `aj` submits; `aj job` does not
manage Volcano resources.

## Target fields
```yaml
target:
  service: volcano
  namespace: <KUBERNETES_NAMESPACE>
  queue: <VOLCANO_QUEUE>
  context: <KUBECTL_CONTEXT>
  gpus_per_node: 8
  cpus_per_node: 96
  memory: 512Gi
  rdma: true
  priority_class: ""
  labels:
    workload: training
```

- Namespace defaults to context namespace, then `default`; queue defaults to
  `default`; context is passed to kubectl.
- `gpus_per_node: 0` is CPU-only. RDMA defaults off for CPU-only and on for GPU
  unless explicit.
- Homogeneous jobs must supply `target.cpus_per_node` and `target.memory`, or
  their legacy `jobs[0].submit_args.container_args.cpus`/`.memory` equivalents.
  Missing resources fail validation; aj does not guess a node size. GPU count
  must come from the template or the current invocation's `-p`.
- `target.name` is not a Kubernetes compute name.
- `target.labels` applies to both the Job and every task's Pod template,
  including heterogeneous tasks. Generated `app` labels take precedence;
  each Pod's `role` is always its task name.

See [templates](templates.md) for a complete leaf.

## Heterogeneous Tasks

When `_extra.volcano.tasks` exists, one Volcano Job contains multiple
role-specific Pod specs. YAML is the only topology source:

```bash
aj --json run -d -t HETEROGENEOUS_TEMPLATE python train.py
```

- Never add `-n`, `-p`, `--ppn`, or `--amlt`.
- Verify every Task's replicas, CPU, memory, GPU, RDMA, process count, image,
  command, and node selector.
- `master` must exist with one replica.
- An omitted Task command inherits the CLI command; an explicit command
  replaces it for that Task.
- Aggregate quota is the sum across Tasks; selector availability is checked
  per Task.

Each Pod receives `AJ_TASK_NAME`, Task-local `AJ_TASK_INDEX`, global
`AJ_NODE_RANK`, aggregate `AJ_NODES`/`AJ_GPU_NODES`/`AJ_TOTAL_GPUS`, and
Task-local GPU/process counts. Volcano supplies `VK_TASK_INDEX`; aj exports
`NODE_RANK` and `RANK` defaults before the command.

Read [templates](templates.md#heterogeneous-volcano-tasks) for the schema.

## Backend controls

Use `config._extra.volcano.annotations` for custom top-level Job
`metadata.annotations`, not Pod annotations. Supply a string-to-string mapping;
quote YAML boolean and numeric values. Omitted or empty mappings leave the
Job's annotations absent.

Private job images can reference existing target-namespace Secrets with
`config._extra.volcano.image_pull_secrets: [registry-pull]`. This emits
`spec.imagePullSecrets` on each homogeneous or heterogeneous task Pod. Use
Secret names only, never credential contents. Omitted or empty lists leave
ServiceAccount defaults unchanged; existing Pods are not retroactively updated.

The workdir has no aj-imposed size cap and shares node-local disk; see
[workdir settings](templates.md#volcano-workdir-and-backend-controls) for
`workdir_mount_path`, `$AJ_WORKDIR`, per-Task overrides, and storage limits.

Optional job-wide controls use `config._extra.volcano`. This example shows
scheduler/runtime/RDMA defaults and illustrative overrides for paths,
version, and deadlines; omit fields to retain their defaults.

```yaml
config:
  _extra:
    volcano:
      annotations:
        example.com/owner: training
      scheduling:
        scheduler_name: volcano
        plugins: {svc: [], env: []}
        min_available: null
        pod_anti_affinity: required
        topology_key: kubernetes.io/hostname
      runtime:
        shell: [/bin/bash, -lc]
        restart_policy: Never
      rdma:
        resource_name: rdma/rdma_shared_device_a
        resource_count: 1
        port: 18515
        taint_key: rdma
      temp_dir: /remote/tmp
      blobfuse:
        cache_dir: /remote/cache
        version: "2.5.4"
      kubectl_timeouts:
        default: 120
        exec: 600
        wait: 300
        wait_grace: 10
```

- Scheduling: omitted/null `min_available` requires all replicas; an explicit
  positive value cannot exceed the Pod count. Placement accepts `required`,
  `preferred`, or `none`; it changes anti-affinity, not excluded-node or Task
  node-selector constraints. Custom schedulers must work with Volcano;
  removing `svc`/`env` plugins requires equivalent DNS/rank discovery.
- Runtime: `shell` is a nonempty **Bash-compatible** argument list; aj appends
  the generated script. Restart policy accepts `Never`, `OnFailure`, or
  `Always`, subject to cluster/Volcano admission. These settings affect task
  Pods, not upload helpers. Keep user startup commands in `environment.setup`
  or job/Task commands.
- RDMA: only Pods with `target.rdma` or Task `rdma` enabled request resources.
  `resource_count` is per enabled Pod: four Pods request four units by default,
  or eight with `resource_count: 2`, subject to available capacity. Shared
  device-plugin units are not necessarily physical NICs or extra bandwidth.
  This does not configure application transports or host networking.
- Paths: `temp_dir` defaults to `/tmp` and controls **remote** code extraction,
  archives, bootstrap binaries, and Blobfuse configs/logs, not daemon-local
  temporary files. Cache defaults to `<temp_dir>/aj-blobfuse-cache`, with a
  subdirectory per storage key. Both roots must be writable, absolute, and
  non-root; neither chooses a different host disk.
- Version: omit `blobfuse.version` to reuse an installed binary, or install
  `2.5.4` if absent. An explicit version pins/checks the binary and fails if
  that version cannot be provided.

Kubectl deadlines are finite positive seconds. `default` overrides operation
deadlines; explicit operation keys win. `wait_grace` is separate and may be
zero: helper readiness uses kubectl `--timeout=<wait>s` and a subprocess
deadline of `wait + wait_grace`.

| `kubectl_timeouts` key | Default seconds |
| --- | --- |
| `apply`, `create`, `delete` | 30 |
| `exec`, `wait` | 120 |
| `namespace`, `describe` | 5 |
| `secret_apply`, `secret_delete` | 60 |
| `wait_grace` | 10 |

These settings cover Volcano submission/upload and failure cleanup, not
every standalone kubectl command. A timeout does not prove a mutation failed;
reconcile remote state before retrying. Use the
[Pod execution guidance](../SKILL.md#kubernetes-pod-command-execution) for
complex commands; increasing deadlines does not fix gateway argument blocking.

## Set up Kubernetes access

`aj k8s` manages client access and Volcano resources; `aj k` is the short
alias. It does not create a Kubernetes cluster.

Preview tool installation:

```bash
aj --json k install --dry-run
```

Preview login with explicit connection settings:

```bash
aj --json k login --dry-run \
  --cluster <CLUSTER_NAME> \
  --server https://<API_SERVER> \
  --issuer-url https://<OIDC_ISSUER>/ \
  --client-id <PUBLIC_OIDC_CLIENT_ID>
```

Install tools once after showing the plan and obtaining confirmation:

```bash
aj k install
```

Then log in using explicit cluster/OIDC settings without repeating apt/Krew
work. aj has no built-in cluster profiles:

```bash
aj k login \
  --cluster <CLUSTER_NAME> \
  --server https://<API_SERVER> \
  --issuer-url https://<OIDC_ISSUER>/ \
  --client-id <PUBLIC_OIDC_CLIENT_ID> \
  --namespace <NAMESPACE>
aj k status --check-cluster
```

Append `--dry-run` to preview login without mutation. Context defaults to the
cluster name, kubeconfig user to `oidc-<CLUSTER_NAME>`, and initial namespace
to `default`. `--profile` is only an optional login-plan label.

Install may use sudo and add the Kubernetes apt repository/key. Login asks for
confirmation before clearing stale OIDC tokens because that may sign out the
current user, atomically merges kubeconfig, preserves the configured namespace,
and restores the prior config if authentication fails. Use `--cached` when
token cleanup is not intended. Never pass install's `--yes`, `--force-repo`,
or `--reinstall` without explicit approval. Repeated install is otherwise a
no-op when the tools already exist.

During login, relay the displayed device-code URL/code to the user and wait
for them to authenticate. aj streams that prompt on stderr and allows up to
ten minutes; it does not silently capture the prompt.

Use optional context/user flags to customize kubeconfig names. Namespace is
never inferred from identity groups; add `--reset-namespace` to replace an
existing context namespace:

```bash
aj k login \
  --cluster <CLUSTER_NAME> \
  --server https://<API_SERVER> \
  --context <CONTEXT> \
  --namespace <NAMESPACE> \
  --issuer-url https://<OIDC_ISSUER>/ \
  --client-id <PUBLIC_OIDC_CLIENT_ID>
```

`aj k setup` is a deprecated alias for login and no longer installs tools.

## Code strategies
Default PVC/`kubectl-exec`:
```yaml
jobs:
  - name: train
    sku: "{nodes}xG{processes}"
    submit_args:
      env:
        AMLT_PERSISTENT_VOLUME_NAME: <PVC_NAME>
        AMLT_PERSISTENT_VOLUME_MOUNT_DIR: /mnt/shared
```

The daemon creates a helper pod, streams selected files through
`tar | kubectl exec`, removes the helper, and copies the PVC tree into a
per-job work directory. Without both variables, it transfers no code.

Blob archive:
```yaml
_extra:
  code_upload:
    strategy: blob
    blob:
      storage_account: <STORAGE_ACCOUNT>
      container: <BLOB_CONTAINER>
      upload_dir: aj-code
      sas_expiry_days: 1
      pod_download_retries: 5
```

The daemon archives code, mints blob-scoped user-delegation SAS values, uploads,
and injects bootstrap that force-installs `azcopy`, downloads, verifies
SHA-256, and extracts. Never print the generated URL/SAS.

## Nested container runtime

For rootful Podman or Docker, mount a dedicated node-backed graph root instead
of nesting overlayfs on the job container's overlay filesystem:

```yaml
jobs:
  - name: nested
    sku: "{nodes}xG{processes}"
    submit_args:
      container_args:
        capabilities: [SYS_ADMIN]
        scratch_mount_path: /var/lib/containers
        scratch_size: 200Gi
```

- `capabilities` is an explicit, deduplicated Linux capability list. `CAP_`
  prefixes are accepted and removed; `ALL` is rejected.
- `scratch_mount_path` must be absolute, non-root, and cannot overlap aj,
  PVC, Blob Secret, code, or storage mounts.
- `scratch_size` is optional. It becomes `emptyDir.sizeLimit` plus the
  container's `ephemeral-storage` request and limit.
- Every master/worker replica gets independent ephemeral scratch. Pod deletion
  deletes images, layers, and nested containers stored there.
- Blob/FUSE privilege and requested capabilities are merged into one
  `securityContext`; neither silently replaces the other.

`SYS_ADMIN` is a broad privilege and must never be added speculatively. Confirm
the user's nested-runtime requirement and inspect cluster policy first:

```bash
kubectl auth can-i create pods -n "$NS" --context "$CTX"
kubectl get resourcequota -n "$NS" --context "$CTX"
```

Rootless Podman may require `fuse-overlayfs` and `/dev/fuse`; this feature does
not mount host devices or bypass Pod Security admission. Verify the actual
runtime in a non-production queue before scaling out.

## Preflight
```bash
CTX=<KUBECTL_CONTEXT>
NS=<KUBERNETES_NAMESPACE>
QUEUE=<VOLCANO_QUEUE>
PVC=<PVC_NAME>
kubectl config current-context
kubectl config get-contexts "$CTX"
kubectl config view --minify --context "$CTX" \
  -o jsonpath='{.contexts[0].context.namespace}'; echo
```

Verify Volcano/queue:

```bash
kubectl get crd jobs.batch.volcano.sh --context "$CTX"
kubectl get queues.scheduling.volcano.sh "$QUEUE" --context "$CTX"
kubectl get jobs.batch.volcano.sh -n "$NS" --context "$CTX"
kubectl auth can-i create jobs.batch.volcano.sh -n "$NS" --context "$CTX"
kubectl auth can-i get pods -n "$NS" --context "$CTX"
kubectl auth can-i get pods/log -n "$NS" --context "$CTX"
```

PVC strategy:

```bash
kubectl get pvc "$PVC" -n "$NS" --context "$CTX"
kubectl auth can-i create pods -n "$NS" --context "$CTX"
kubectl auth can-i create pods/exec -n "$NS" --context "$CTX"
kubectl auth can-i delete pods -n "$NS" --context "$CTX"
```

Blob strategy: verify login/container access without requesting a SAS:

```bash
aj --json auth status
az storage container show \
  --account-name <STORAGE_ACCOUNT> \
  --name <BLOB_CONTAINER> \
  --auth-mode login --only-show-errors \
  --query '{name:name,publicAccess:properties.publicAccess}'
```

Stop if context, namespace, queue, PVC, CRD, or authorization is unexpected.

## Submit and capture the generated name
```bash
aj --json template validate TEMPLATE_NAME
aj --json code stats -t TEMPLATE_NAME
```

Use the dry-run procedure from
[job operations](job-operations.md#run-flags). After confirmation, capture the
structured submission result:

Homogeneous template:

```bash
AJ_RESULT="$(
  aj --json run -t TEMPLATE_NAME -n 2 -p 8 --ppn 1 \
    python train.py
)"
printf '%s\n' "$AJ_RESULT"
JOB="$(
  printf '%s' "$AJ_RESULT" |
    python3 -c 'import json,sys; print(json.load(sys.stdin)["azure_name"])'
)"
```

Heterogeneous template:

```bash
AJ_RESULT="$(
  aj --json run -t HETEROGENEOUS_TEMPLATE \
    python train.py
)"
```

The manifest uses `metadata.generateName`; the actual name has a suffix.
`aj` returns that generated resource name as `azure_name`. Underlying kubectl
output has this form:

```text
job.batch.volcano.sh/<GENERATED_JOB_NAME> created
```

That name is authoritative; the normalized aj stem is not the full resource.

## Inspect and read logs
```bash
JOB=<GENERATED_JOB_NAME>
kubectl get jobs.batch.volcano.sh "$JOB" -n "$NS" --context "$CTX" -o wide
```

Do not use `describe` or `get -o yaml/json` on Jobs or pods. Blob command
arguments contain a short-lived read SAS, and PVC jobs can still contain
sensitive environment or command values. Query only narrow metadata/status
fields:

```bash
kubectl get jobs.batch.volcano.sh "$JOB" -n "$NS" --context "$CTX" \
  -o custom-columns='NAME:.metadata.name,STATE:.status.state.phase'
```

Jobs/pods use `app=<normalized-job-stem>`. Read it rather than guessing:

```bash
STEM="$(kubectl get jobs.batch.volcano.sh "$JOB" \
  -n "$NS" --context "$CTX" \
  -o jsonpath='{.metadata.labels.app}')"
kubectl get pods -n "$NS" --context "$CTX" -l "app=$STEM" \
  -o custom-columns='NAME:.metadata.name,PHASE:.status.phase,NODE:.spec.nodeName,RESTARTS:.status.containerStatuses[*].restartCount'
```

Use [Kubernetes analysis](kubernetes-analysis.md) for conditions, events,
resources, PVC state, logs, and layered diagnosis.

```bash
kubectl logs -n "$NS" --context "$CTX" \
  -l "app=$STEM" --all-containers --prefix --tail=200
```

Do not use `aj job status/logs/cancel` for Volcano.

Prefer these bounded operations:

```bash
aj k queues
aj k jobs
aj k jobs "$JOB"
aj k pods --job "$JOB"
aj k logs "$POD" -c "$CONTAINER" --tail 200 --raw
aj k events "$POD" --raw
```

Deletion is exact and confirmation-gated:

```bash
aj k delete "$JOB"
```

The wrapper rejects broad flags/selectors and removes the exact aj Blob
credential Secret referenced by the Job after deletion.

## Cancel/delete

Re-state context, namespace, and generated name; obtain confirmation unless
deletion was explicitly requested:

```bash
kubectl delete jobs.batch.volcano.sh "$JOB" -n "$NS" --context "$CTX"
```

Never delete by broad selector or remove a namespace/queue as cleanup.

## Storage/blobfuse security

Public runtime scripts are mounted read-only at `/mnt/aj-scripts` from an
immutable, namespace-local `aj-scripts-<version>-<content-hash>` ConfigMap.
Submitting requires ConfigMap `get`/`create` permissions; matching ConfigMaps
are reused and retained across Jobs. The `kubectl_timeouts.apply` deadline
also covers ConfigMap setup. Job parameters and credentials are not stored in
this shared ConfigMap. Shell entrypoints, user setup, and job commands remain
in the Job, so WAF policy can still block a Job or the initial ConfigMap upload.

`config.storage` uses blobfuse2 inside the container:

- daemon mints short-lived SAS values;
- Kubernetes receives a mounted Secret, not environment variables;
- storage pods are privileged for `/dev/fuse`;
- bootstrap installs blobfuse2 or fails;
- the daemon renews tracked Jobs 24 hours before expiry; blobfuse2 reloads
  the projected credentials hourly, not immediately.

Inspect `aj --json k renewals list` for deadlines and errors. New Volcano
Jobs with storage enroll automatically. For an existing Job, verify the
original storage keys and targets, context, namespace and generated Job name.
Only register, renew early or remove tracking when explicitly authorized:

```bash
aj k renewals add --context CONTEXT -n NAMESPACE --mount KEY=ACCOUNT/CONTAINER JOB
aj k renewals run --context CONTEXT -n NAMESPACE JOB
aj k renewals remove --context CONTEXT -n NAMESPACE JOB
```

`run` updates the mounted Secret. `remove` only stops tracking. Keep the
daemon running with valid Azure and Kubernetes logins. Check actual storage
reads independently of upload status after rotation.

Never run `kubectl get secret ... -o yaml/json`, describe/decode a Secret, or
copy SAS-bearing manifests, raw Blob job/pod descriptions, or raw bootstrap
logs into Git, issues, or chat.
