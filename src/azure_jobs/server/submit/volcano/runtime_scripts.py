"""Shared, immutable ConfigMaps for Volcano's public runtime scripts."""

from __future__ import annotations

import hashlib
import json
import shlex
import subprocess
from pathlib import Path
from typing import Any

import yaml

from azure_jobs import __version__
from azure_jobs.shared.errors import AJError
from azure_jobs.shared.utils.naming import sanitize_dns1035

VOLUME_NAME = "aj-scripts"
MOUNT_PATH = "/mnt/aj-scripts"
_ROOT = Path(__file__).parent
_FILES = {
    "mount_blobfuse.sh": _ROOT / "scripts/mount_blobfuse.sh",
    "install_azcopy.sh": _ROOT / "uploaders/scripts/install_azcopy.sh",
    "blob_download.sh": _ROOT / "uploaders/scripts/blob_download.sh",
    "distributed_preamble.sh": _ROOT / "distributed_preamble.sh",
    "heterogeneous_preamble.sh": _ROOT / "scripts/heterogeneous_preamble.sh",
}


class RuntimeScriptsError(AJError):
    """The shared runtime scripts could not be made available."""


def source_script(name: str, *args: object) -> str:
    """Source a mounted script without embedding its contents in the Job."""
    return ". " + shlex.join([f"{MOUNT_PATH}/{name}", *map(str, args)])


def build_scripts_config_map(namespace: str) -> dict[str, Any]:
    """Build public scripts only; job parameters and credentials stay outside."""
    data = {
        name: path.read_text(encoding="utf-8")
        for name, path in _FILES.items()
    }
    digest = hashlib.sha256(
        json.dumps(data, sort_keys=True).encode("utf-8")
    ).hexdigest()[:16]
    prefix = sanitize_dns1035(f"aj-scripts-{__version__}", max_length=46)
    return {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {
            "name": f"{prefix}-{digest}",
            "namespace": namespace,
        },
        "immutable": True,
        "data": data,
    }


def _failure(
    cmd: list[str], reason: str, stdout: str | bytes | None, stderr: str | bytes | None,
) -> RuntimeScriptsError:
    return RuntimeScriptsError(
        f"Volcano runtime scripts ConfigMap: {reason}\n"
        f"command: {shlex.join(cmd)}\n"
        f"stdout: {stdout or '(empty)'}\n"
        f"stderr: {stderr or '(empty)'}\n"
        "Check ConfigMap get/create permissions and gateway policy. "
        "Set AJ_DEBUG=1 for a full traceback."
    )


def _run(
    cmd: list[str], timeout: float, *, manifest: str | None = None,
) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(
            cmd, input=manifest, capture_output=True, text=True, timeout=timeout,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise _failure(
            cmd, f"{type(exc).__name__}: {exc}",
            getattr(exc, "stdout", None), getattr(exc, "stderr", None),
        ) from exc


def ensure_runtime_scripts(
    namespace: str, context: str = "", *, timeout: float = 30,
) -> None:
    """Reuse matching scripts, or create them once, reconciling create races."""
    manifest = build_scripts_config_map(namespace)
    name = manifest["metadata"]["name"]
    get_cmd = [
        "kubectl", "get", "configmap", name, "--namespace", namespace,
        "--ignore-not-found", "-o", "json",
    ]
    create_cmd = ["kubectl", "create", "-f", "-"]
    if context:
        get_cmd.extend(["--context", context])
        create_cmd.extend(["--context", context])

    def exists() -> bool:
        result = _run(get_cmd, timeout)
        if result.returncode:
            raise _failure(
                get_cmd, f"kubectl exited with {result.returncode}",
                result.stdout, result.stderr,
            )
        if not result.stdout.strip():
            return False
        try:
            existing = json.loads(result.stdout)
        except ValueError as exc:
            raise _failure(
                get_cmd, f"invalid ConfigMap response ({type(exc).__name__}: {exc})",
                result.stdout, result.stderr,
            ) from exc
        if (
            not isinstance(existing, dict)
            or existing.get("data") != manifest["data"]
            or existing.get("immutable") is not True
        ):
            raise RuntimeScriptsError(
                f"Runtime scripts ConfigMap {namespace}/{name} does not match "
                "this AJ runtime. It was not overwritten. Check the existing "
                "ConfigMap with your cluster administrator. "
                "Set AJ_DEBUG=1 for a full traceback."
            )
        return True

    if exists():
        return
    result = _run(create_cmd, timeout, manifest=yaml.safe_dump(manifest))
    if result.returncode:
        if "AlreadyExists" in result.stderr and exists():
            return
        raise _failure(
            create_cmd, f"kubectl exited with {result.returncode}",
            result.stdout, result.stderr,
        )
