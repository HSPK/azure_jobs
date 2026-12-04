from __future__ import annotations

import json
import subprocess
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

from azure_jobs.server.submit.volcano import entry, runtime_scripts
from azure_jobs.server.submit.volcano.config import VolcanoConfig, build_volcano_job
from azure_jobs.server.submit.volcano.storage import BlobMount, BlobMountPlan
from azure_jobs.server.submit.volcano.uploaders.blob import _build_pod_setup
from azure_jobs.shared.errors import ConfigError
from azure_jobs.shared.job.spec import JobSpec
from azure_jobs.shared.opts import VolcanoOpts


def _result(stdout="", stderr="", code=0):
    return subprocess.CompletedProcess(["kubectl"], code, stdout, stderr)


def test_job_references_shared_scripts_without_embedding_them() -> None:
    plan = BlobMountPlan(mounts=[
        BlobMount("data", "account", "container", "/mnt/data", "mount-secret"),
    ])
    cfg = VolcanoConfig(
        name="scripts", nodes=2, gpus_per_node=0, cpus_per_node=4, memory="8Gi",
        setup_commands=["echo setup"], command=["python train.py"],
    )
    manifest = runtime_scripts.build_scripts_config_map("training")
    job = build_volcano_job(
        cfg, namespace="training", blob_plan=plan,
        code_setup_lines=_build_pod_setup(
            "https://example.invalid/code.tgz", "read-secret", "/tmp/code", 3, "abc",
        ),
    )
    for task in job["spec"]["tasks"]:
        pod = task["template"]["spec"]
        volume = next(v for v in pod["volumes"] if v["name"] == "aj-scripts")
        assert volume["configMap"]["name"] == manifest["metadata"]["name"]
        container = pod["containers"][0]
        assert {
            "name": "aj-scripts", "mountPath": "/mnt/aj-scripts", "readOnly": True,
        } in container["volumeMounts"]
        script = container["args"][0]
        assert len(script.encode()) < 1500
        assert "mount_blobfuse.sh" in script
        assert "install_azcopy.sh" in script
        assert "blob_download.sh" in script
        assert "distributed_preamble.sh 2" in script
        assert "echo setup" in script and "python train.py" in script
        assert script.index("mount_blobfuse.sh") < script.index("blob_download.sh")
        assert script.index("install_azcopy.sh") < script.index("blob_download.sh")
        assert "read-secret" in script
        assert "mount-secret" not in script
        assert "_aj_fetch()" not in script
        assert "downloadazcopy-v10-linux" not in script
    assert "read-secret" not in json.dumps(manifest)
    assert "mount-secret" not in json.dumps(manifest)


def test_config_map_identity_tracks_script_content_and_version(monkeypatch, tmp_path) -> None:
    path = tmp_path / "runtime.sh"
    path.write_text("echo first\n", encoding="utf-8")
    monkeypatch.setattr(runtime_scripts, "_FILES", {"runtime.sh": path})
    first = runtime_scripts.build_scripts_config_map("a")
    assert runtime_scripts.build_scripts_config_map("b")["metadata"]["name"] == first["metadata"]["name"]
    path.write_text("echo second\n", encoding="utf-8")
    second = runtime_scripts.build_scripts_config_map("a")
    assert second["metadata"]["name"] != first["metadata"]["name"]
    monkeypatch.setattr(runtime_scripts, "__version__", "99.0.0")
    assert runtime_scripts.build_scripts_config_map("a")["metadata"]["name"] != second["metadata"]["name"]


@pytest.mark.parametrize("existing", [False, True])
def test_ensure_creates_missing_scripts_or_reuses_matching_scripts(existing) -> None:
    manifest = runtime_scripts.build_scripts_config_map("training")
    replies = [_result(json.dumps(manifest))] if existing else [_result(), _result()]
    with patch.object(runtime_scripts.subprocess, "run", side_effect=replies) as run:
        runtime_scripts.ensure_runtime_scripts("training", "example-context", timeout=17)
    assert run.call_count == (1 if existing else 2)
    for recorded in run.call_args_list:
        assert recorded.kwargs["timeout"] == 17
        assert recorded.args[0][-2:] == ["--context", "example-context"]
    get_cmd = run.call_args_list[0].args[0]
    assert get_cmd[get_cmd.index("--namespace") + 1] == "training"
    if not existing:
        create = run.call_args_list[1]
        assert create.args[0][:4] == ["kubectl", "create", "-f", "-"]
        assert yaml.safe_load(create.kwargs["input"]) == manifest
        assert manifest["immutable"] is True


def test_concurrent_config_map_creation_is_reconciled_without_replaying_create() -> None:
    manifest = runtime_scripts.build_scripts_config_map("training")
    with patch.object(runtime_scripts.subprocess, "run", side_effect=[
        _result(), _result(stderr="Error from server (AlreadyExists)", code=1),
        _result(json.dumps(manifest)),
    ]) as run:
        runtime_scripts.ensure_runtime_scripts("training")
    assert [c.args[0][1] for c in run.call_args_list] == ["get", "create", "get"]


@pytest.mark.parametrize("response", [
    "not-json", "[]", '{"data": {}, "immutable": true}',
])
def test_invalid_or_mismatched_config_map_is_not_overwritten(response) -> None:
    with patch.object(runtime_scripts.subprocess, "run", return_value=_result(response)) as run:
        with pytest.raises(runtime_scripts.RuntimeScriptsError):
            runtime_scripts.ensure_runtime_scripts("training")
    assert run.call_count == 1


@pytest.mark.parametrize("operation", ["get", "create"])
def test_config_map_errors_surface_both_output_streams(operation) -> None:
    replies = [_result()] if operation == "create" else []
    replies.append(_result("output detail", "permission denied", 1))
    with patch.object(runtime_scripts.subprocess, "run", side_effect=replies):
        with pytest.raises(runtime_scripts.RuntimeScriptsError) as error:
            runtime_scripts.ensure_runtime_scripts("training")
    assert f"kubectl {operation}" in str(error.value)
    assert "output detail" in str(error.value)
    assert "permission denied" in str(error.value)
    assert "AJ_DEBUG=1" in str(error.value)


@pytest.mark.parametrize("failure", [
    FileNotFoundError("kubectl"),
    subprocess.TimeoutExpired(["kubectl"], 7, output="partial", stderr="timeout detail"),
])
def test_config_map_process_failures_are_actionable(failure) -> None:
    with patch.object(runtime_scripts.subprocess, "run", side_effect=failure):
        with pytest.raises(runtime_scripts.RuntimeScriptsError) as error:
            runtime_scripts.ensure_runtime_scripts("training")
    assert type(failure).__name__ in str(error.value)
    assert "kubectl get configmap" in str(error.value)
    if isinstance(failure, subprocess.TimeoutExpired):
        assert "partial" in str(error.value) and "timeout detail" in str(error.value)


@pytest.mark.parametrize("overrides", [
    {"workdir_mount_path": "/mnt"},
    {"scratch_mount_path": "/mnt/aj-scripts/cache"},
    {"pvc_name": "example-pvc", "pvc_mount_dir": "/mnt/aj-scripts"},
])
def test_runtime_script_mount_cannot_be_hidden(overrides) -> None:
    cfg = VolcanoConfig(
        name="overlap", gpus_per_node=0, cpus_per_node=4, memory="8Gi", **overrides,
    )
    with pytest.raises(ConfigError, match="runtime scripts mount conflicts"):
        build_volcano_job(cfg, namespace="training")


def test_config_map_failure_prevents_job_creation_and_never_falls_back_to_inline() -> None:
    request = JobSpec(
        name="scripts", service="volcano", command=["true"],
        backend_spec=VolcanoOpts(namespace="training", cpus_per_node=4, memory="8Gi"),
    )
    with (
        patch.object(entry.shutil, "which", return_value="/usr/bin/kubectl"),
        patch.object(entry, "ensure_runtime_scripts", side_effect=runtime_scripts.RuntimeScriptsError("forbidden")),
        patch.object(entry.subprocess, "run") as run,
    ):
        result = entry.submit_via_volcano(request)
    assert result.status == "failed"
    assert "RuntimeScriptsError" in result.error and "forbidden" in result.error
    run.assert_not_called()


def test_submission_creates_shared_scripts_before_the_job() -> None:
    request = JobSpec(
        name="scripts", service="volcano", command=["true"],
        backend_spec=VolcanoOpts(
            namespace="training", context="example-context",
            cpus_per_node=4, memory="8Gi",
        ),
    )
    manifests = []

    def run(command, **kwargs):
        if command[1] == "get":
            return _result()
        text = kwargs["input"] if command[3] == "-" else Path(command[3]).read_text()
        manifest = yaml.safe_load(text)
        manifests.append(manifest)
        return _result(
            "configmap created" if manifest["kind"] == "ConfigMap"
            else "job.batch.volcano.sh/scripts-abc created",
        )

    with (
        patch.object(entry.shutil, "which", return_value="/usr/bin/kubectl"),
        patch.object(entry.subprocess, "run", side_effect=run),
    ):
        result = entry.submit_via_volcano(request)
    assert result.status == "submitted"
    assert result.azure_name == "scripts-abc"
    assert [manifest["kind"] for manifest in manifests] == ["ConfigMap", "Job"]
    config_map, job = manifests
    volume = next(
        v for v in job["spec"]["tasks"][0]["template"]["spec"]["volumes"]
        if v["name"] == "aj-scripts"
    )
    assert volume["configMap"]["name"] == config_map["metadata"]["name"]
