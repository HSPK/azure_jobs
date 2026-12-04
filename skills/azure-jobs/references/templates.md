# Templates

Use this to create, review, or modify Azure Jobs YAML.

## Layout, base, and merge
```text
.azure_jobs/
├── template/       # leaf templates selected with -t
├── account/        # reusable components
├── environment/
├── storage/
└── scripts/        # setup scripts intentionally shipped with code
```
```yaml
base:
config:
  target: {}
  environment: {}
  code: {}
  storage: {}
  jobs: []
  _extra: {}
```

Only resolved `config` becomes the template. `base` may be null/string/list.
`base: common` resolves beside the file; `base: storage.default` resolves to
`.azure_jobs/storage/default.yaml`. Bases merge left-to-right, then child
`config`; missing bases/cycles fail.

| Values | Result |
| --- | --- |
| dictionaries | recursive merge |
| lists containing dictionaries | merge by index; retain unmatched items |
| scalar-only lists | concatenate |
| scalars/mixed types | last value wins |

Replacements are deep-copied. Raw merged config may contain environment
values; inspect it with `aj --json template show TEMPLATE_NAME`.

## Homogeneous shape

Resolve nodes from current `-n` or `jobs[0].instance_count`; resolve per-node
SKU processes from current `-p` or `target.gpus_per_node`. Missing either is
an error. GPU `G` SKUs interpret `-p` as GPU count; CPU `C` SKUs use it as an
ordered CPU size tier. It is not the launcher count.
`--ppn` falls back to `jobs[0].process_count_per_node`, then `1`. `aj run`
never saves shape values or silently assumes `1x1`.

## Complete AML
```yaml
base:
config:
  target:
    service: aml
    name: <AML_COMPUTE>
    gpus_per_node: 1
  environment:
    image: mcr.microsoft.com/azureml/openmpi4.1.0-ubuntu20.04:latest
    setup: [python -m pip install -e .]
  code:
    ignore: [data/, outputs/, checkpoints/]
  storage: {}
  jobs:
    - name: train
      sku: G1
      instance_count: 1
      identity: managed
      tags: [purpose:training]
      submit_args:
        env: {NCCL_DEBUG: WARN}
        container_args: {shm_size: 64g}
```
AML requires `target.name` as compute. Native scheduling uses that compute and
node count; the first job still requires `sku`.

## Complete Sing auto
```yaml
base:
config:
  target:
    service: sing
    workspace_name: <AML_WORKSPACE>
    gpus_per_node: 1
    # name: <VC_NAME>                    # omit/empty for auto
    # subscription_id: <VC_SUBSCRIPTION> # optional VC filter
    # resource_group: <VC_RESOURCE_GROUP>
  environment:
    image: amlt-sing/<IMAGE_ALIAS>
    setup: [python -m pip install -e .]
  code:
    ignore: [data/, outputs/]
  storage: {}
  jobs:
    - name: train
      sku: "1x40G1-A100"
      instance_count: 1
      sla_tier: Premium
      priority: high
      submit_args:
        env: {}
```
Use `-n 1 -p 1`. Without `target.name`, the daemon discovers VCs and matches
the CPU/GPU family. GPU SKUs require an exact GPU count; CPU SKUs use `-p` as
an ordered CPU size tier. It applies exact accelerator/per-GPU-memory filters
when present, checks user/tier quota, then ranks tier, NVLink, remaining quota,
and stable coordinates. If accelerator is omitted and both vendors match
within one VC, NVIDIA is preferred over AMD before quota tie-breaking.
Explicit VCs use the same matching/tier fallback.

## Complete Volcano
```yaml
base:
config:
  target:
    service: volcano
    namespace: <KUBERNETES_NAMESPACE>
    queue: <VOLCANO_QUEUE>
    context: <KUBECTL_CONTEXT>
    gpus_per_node: 8
    cpus_per_node: 96
    memory: 512Gi
    rdma: true
    labels: {workload: training}
  environment:
    image: <CONTAINER_IMAGE>
    setup: [python -m pip install -e .]
  code:
    ignore: [data/, outputs/]
  storage: {}
  jobs:
    - name: train
      sku: "{nodes}xG{processes}"
      instance_count: 2
      submit_args:
        env:
          AMLT_PERSISTENT_VOLUME_NAME: <PVC_NAME>
          AMLT_PERSISTENT_VOLUME_MOUNT_DIR: /mnt/shared
        container_args: {shm_size: 64Gi}
```
Volcano does not use `target.name` as compute. Default code transfer uses the
PVC. Homogeneous jobs require explicit CPU and memory requests via
`target.cpus_per_node`/`target.memory` or the legacy
`jobs[0].submit_args.container_args.cpus`/`.memory` fields. There is no implicit
node resource size; heterogeneous jobs declare resources on each Task.
Blob archive alternative:

```yaml
config:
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
Remove PVC variables if unnecessary. Read [Volcano](volcano.md).

### Volcano workdir and backend controls

The per-Pod workdir uses disk-backed `emptyDir: {}` with no aj-imposed size
limit. It shares node-local capacity; ephemeral-storage limits, cluster policy,
and node disk pressure still apply. Pod deletion removes its contents.

```yaml
config:
  jobs:
    - submit_args:
        container_args:
          workdir_mount_path: /workspace
```

Default mount: `/mnt/aj-workdir`. `$AJ_WORKDIR` is the copied-code directory,
`<mount>/<job-code-name>/wd`, not the mount root. Heterogeneous Tasks inherit
this setting and may override `container_args.workdir_mount_path`.
The path must be absolute, non-root, and must not overlap shm, scratch, PVC,
Blob Secret, code staging, or storage mounts. It does not choose a host disk.

Scheduling, shell/restart policy, multi-Pod placement, RDMA allocation,
remote temporary storage, Blobfuse cache/version, and kubectl timeouts are
configurable under `config._extra.volcano`. See
[backend controls](volcano.md#backend-controls) for the schema, defaults, and
safety constraints. These controls are job-wide, including heterogeneous
Tasks; the workdir override above is per Task.

## Heterogeneous Volcano Tasks

Use one typed mapping when roles need different resources, images, setup, or
commands:

```yaml
config:
  target:
    service: volcano
    namespace: <KUBERNETES_NAMESPACE>
    queue: <VOLCANO_QUEUE>
    context: <KUBECTL_CONTEXT>
  environment:
    image: <COMMON_IMAGE>
    setup: [python -m pip install -e .]
  jobs:
    - name: train
      sku: heterogeneous
  _extra:
    volcano:
      tasks:
        master:
          replicas: 1
          cpus_per_node: 16
          memory: 64Gi
          gpus_per_node: 0
          rdma: false
          processes_per_node: 1
          command: [python coordinator.py]
        a100-worker:
          replicas: 2
          cpus_per_node: 96
          memory: 512Gi
          gpus_per_node: 8
          rdma: true
          processes_per_node: 8
          node_selector:
            nvidia.com/gpu.product: A100-SXM4-80GB
        h100-worker:
          replicas: 4
          cpus_per_node: 96
          memory: 1Ti
          gpus_per_node: 8
          rdma: true
          processes_per_node: 8
          node_selector:
            nvidia.com/gpu.product: H100-80GB-HBM3
          environment: {image: <H100_IMAGE>}
          command: [python h100_train.py]
```

`master` is required with one replica. Every Task requires replicas, CPU,
memory, GPUs, RDMA, and processes per node. Image/setup inherit top-level
environment; omitted command inherits template plus CLI command; env and
container args merge with Task values winning.

Submit without `-n`, `-p`, or `--ppn`:

```bash
aj run -t HETEROGENEOUS_TEMPLATE python train.py
```

Do not use global target resources, SKU shape placeholders, or `--amlt`.
Dry-run JSON reports the expanded Task list and aggregate resources.

Nested container runtime opt-in:

```yaml
config:
  jobs:
    - name: nested
      sku: "{nodes}xG{processes}"
      submit_args:
        container_args:
          capabilities: [SYS_ADMIN]
          scratch_mount_path: /var/lib/containers
          scratch_size: 200Gi
```

This creates one node-backed scratch `emptyDir` per replica, mounts it at the
runtime graph root, and applies `scratch_size` as both volume size limit and
ephemeral-storage request/limit. Scratch is not shared or persistent.
`SYS_ADMIN` is high privilege; enable it only when the nested runtime requires
it. See [Volcano](volcano.md#nested-container-runtime).

## SKU
```yaml
sku: "{nodes}x80G{processes}-A100-NvLink"
```
`{nodes}` is `-n`; `{processes}` is the `-p` SKU selector, not `--ppn`. It is
GPU count for `G` SKUs and an ordered CPU size tier for `C` SKUs.
```yaml
sku:
  "1": "1x40G{processes}-A100"
  "2-4": "{nodes}x80G{processes}-A100"
  "8+": "{nodes}x80G{processes}-A100-NvLink"
```
The first matching node range wins.

## Storage, code, setup, `_extra`
```yaml
storage:
  shared: {storage_account_name: <STORAGE_ACCOUNT>, container_name: <BLOB_CONTAINER>, mount_dir: /mnt/shared}
```
AML/Sing creates/reuses a datastore and requests read-write mount. Volcano
storage uses blobfuse2, a mounted short-lived SAS Secret, and privileged pod.

Code selection combines built-ins, `code.ignore`, then root `.codeignore` or
`.amltignore`. `.azure_jobs/` is excluded except `.azure_jobs/scripts/`.
Patterns support gitignore wildcards/negation. Native submission archives cwd;
`code.local_dir` remains amlt compatibility data.

`environment.setup` runs before the user command. `.py` shorthand requires
`uv`; otherwise use `python file.py`. `_extra` is opaque aj-only consumer data
and is stripped before raw YAML reaches amlt.

Do not set job naming through `jobs[0].submit_args.env.AJ_NAME`. aj injects and
overwrites the stable `AJ_*` runtime contract. Set the local name base when
submitting instead:

```bash
AJ_NAME=pretrain aj run -t TEMPLATE_NAME python train.py
```

## Inspect
```bash
aj --json template validate TEMPLATE_NAME
aj --json code stats -t TEMPLATE_NAME
aj --json code stats -t TEMPLATE_NAME --list-all
```
Validation checks inheritance/core structure, not permissions, quota, images,
Kubernetes resources, or storage access.

When adding README or YAML comments, use complete commands rather than
combined shorthand. For example, document `aj job status JOB --ws WORKSPACE`
and `aj job logs JOB --ws WORKSPACE` as separate commands; never write an
invalid form such as `status/logs`.
