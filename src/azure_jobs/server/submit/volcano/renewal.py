"""Renew only the mounted credentials of explicitly tracked Volcano jobs."""

from __future__ import annotations

import base64
import datetime as dt
import json
import logging
import os
import re
import subprocess
import tempfile
import threading
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from urllib.parse import parse_qs

from azure_jobs.shared.errors import K8sError
from azure_jobs.shared.job.spec import JobResult, JobSpec, StorageMount

from .config import build_volcano_config_from_request, resolve_namespace
from .storage import (
    SAS_PERMISSIONS,
    SECRET_VOLUME_NAME,
    BlobMountError,
    refresh_secret_manifest,
)

log = logging.getLogger(__name__)
LEAD = 24 * 3600
CHECK = 3600
RETRY = 300
TERMINAL = {"Completed", "Terminated", "Failed", "Aborted"}


def _utc(timestamp: float) -> str:
    return dt.datetime.fromtimestamp(timestamp, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _kubectl(*args: str, body: str | None = None) -> str:
    # Neither error streams nor exception payloads from Secret operations are
    # suitable for the journal, log or daemon API.
    try:
        result = subprocess.run(
            ["kubectl", *args], input=body, capture_output=True, text=True,
            timeout=45, check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise K8sError(f"kubectl {args[0]}: {type(exc).__name__}") from None
    if result.returncode:
        reason = next((s for s in ("Forbidden", "Unauthorized", "Conflict", "NotFound")
                       if s in result.stderr), f"exit {result.returncode}")
        raise K8sError(f"kubectl {args[0]}: {reason}; check context, login and permissions")
    return result.stdout.strip()


def _policy(token: str) -> tuple[float, str, str]:
    """Refuse to replace restricted or non-AJ credentials with broader ones."""
    fields = parse_qs(token.lstrip("?"), keep_blank_values=True)
    allowed = {"sv", "se", "st", "sp", "spr", "sr", "sig", "skoid", "sktid",
               "skt", "ske", "sks", "skv"}
    if (fields.keys() - allowed or any(len(v) != 1 or not v[0] for v in fields.values())
            or fields.get("sp") != [SAS_PERMISSIONS] or fields.get("sr") != ["c"]
            or fields.get("spr", ["https"]) != ["https"] or "sig" not in fields):
        raise K8sError("Not a supported AJ container SAS; refusing to change its scope")
    try:
        def timestamp(key: str) -> float:
            value = dt.datetime.fromisoformat(fields[key][0].replace("Z", "+00:00"))
            if value.tzinfo is None:
                raise ValueError
            return value.timestamp()

        if "st" in fields and timestamp("st") > time.time():
            raise K8sError("SAS not yet valid; refusing early replacement")
        return min(timestamp("se"), timestamp("ske")), fields["skoid"][0], fields["sktid"][0]
    except (KeyError, ValueError, OverflowError):
        raise K8sError("Invalid user-delegation SAS metadata") from None


@dataclass(frozen=True)
class Renewal:
    context: str
    namespace: str
    job: str
    mounts: dict[str, str]
    job_uid: str = ""
    secret_uid: str = ""
    expires: float = 0
    check_at: float = 0
    error: str = ""

    @property
    def key(self) -> tuple[str, str, str]:
        return self.context, self.namespace, self.job

    def status(self) -> dict[str, str]:
        return dict(context=self.context, namespace=self.namespace, job=self.job,
                    expires=_utc(self.expires) if self.expires else "",
                    renew_at=_utc(self.expires - LEAD) if self.expires else "",
                    next_check=_utc(self.check_at), error=self.error)

    def _job(self) -> tuple[str, str] | None:
        query = (
            '{.metadata.uid}{"|"}{.status.state.phase}{"|"}{.metadata.generateName}{"|"}'
            '{.spec.tasks[*].template.spec.volumes[?(@.name=="'
            + SECRET_VOLUME_NAME + '")].secret.secretName}'
        )
        text = _kubectl(
            "get", "jobs.batch.volcano.sh", self.job, "--context", self.context,
            "-n", self.namespace, "--ignore-not-found", "-o", "jsonpath=" + query,
        )
        if not text:
            return None
        uid, phase, prefix, secrets = text.split("|")
        if phase in TERMINAL or (self.job_uid and uid != self.job_uid):
            return None
        name = prefix.removesuffix("-")
        if (not uid or not name or not self.job.startswith(name + "-")
                or set(secrets.split()) != {name + "-blob"}):
            raise K8sError("Job does not reference the expected AJ mount Secret")
        return uid, name

    def check(
        self, *, can_renew: Callable[[], bool] | None = None, early: bool = False,
    ) -> Renewal | None:
        binding = self._job()
        if binding is None:
            return None
        uid, name = binding
        target = ["secret", name + "-blob", "--context", self.context, "-n", self.namespace]
        raw = _kubectl(
            "get", *target, "-o",
            'jsonpath={.metadata.uid}{"|"}{.metadata.resourceVersion}{"|"}{.data}',
        )
        try:
            secret_uid, version, encoded = raw.split("|", 2)
            data = json.loads(encoded)
            if not secret_uid or not version or set(data) != self.mounts.keys():
                raise K8sError("Secret keys do not match the registered mounts")
            if self.secret_uid and secret_uid != self.secret_uid:
                raise K8sError("Secret replaced; remove and re-register after verification")
            policies = {k: _policy(base64.b64decode(v, validate=True).decode())
                        for k, v in data.items()}
        except (ValueError, TypeError, AttributeError):
            raise K8sError("Invalid mount Secret response") from None
        expires = min(p[0] for p in policies.values())
        due = expires <= time.time() + LEAD or (early and expires <= self.expires)
        if can_renew and due and can_renew():
            storage = {key: StorageMount(*value.split("/")) for key, value in self.mounts.items()}
            try:
                manifest = refresh_secret_manifest(storage, name, self.namespace)
            except BlobMountError:
                raise K8sError("SAS mint failed; check az login and storage permissions") from None
            fresh = manifest["stringData"]
            new = {k: _policy(v) for k, v in fresh.items()}
            if (new.keys() != policies.keys() or any(
                p[1:] != policies[k][1:] or p[0] <= max(time.time() + LEAD, policies[k][0])
                for k, p in new.items()
            )):
                raise K8sError("SAS issuer changed or expiry did not advance")
            if self._job() != binding or not can_renew():
                return None
            patch = {"metadata": {"uid": secret_uid, "resourceVersion": version},
                     "stringData": fresh}
            _kubectl("patch", *target, "--type=merge", "--patch-file=/dev/stdin",
                     "-o", "name", body=json.dumps(patch))
            expires = min(p[0] for p in new.values())
            log.info("Renewed %s/%s until %s", self.namespace, self.job, _utc(expires))
        return replace(self, job_uid=uid, secret_uid=secret_uid, expires=expires,
                       check_at=min(time.time() + CHECK, expires - LEAD), error="")


class RenewalQueue:
    """One private, credential-free journal per daemon, independent of project cwd."""

    def __init__(self, path: Path | None = None) -> None:
        state = Path(os.getenv("XDG_STATE_HOME") or Path.home() / ".local/state") / "aj"
        self.path = path or Path(os.getenv("AJ_RUNTIME_DIR") or state) / "renewals.json"
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._entries: dict[tuple[str, str, str], Renewal] = {}
        if self.path.exists():
            for record in json.loads(self.path.read_text()):
                entry = Renewal(**record)
                self._entries[entry.key] = entry

    def _save(self, key: tuple[str, str, str], entry: Renewal | None) -> None:
        entries = self._entries.copy()
        if entry is None:
            entries.pop(key, None)
        else:
            entries[key] = entry
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode="w", dir=self.path.parent, delete=False) as f:
            tmp = Path(f.name)
            try:
                json.dump([asdict(row) for row in entries.values()], f)
                f.flush()
                os.fsync(f.fileno())
                tmp.replace(self.path)
            finally:
                tmp.unlink(missing_ok=True)
        self._entries = entries

    def entries(self) -> list[Renewal]:
        with self._lock:
            return list(self._entries.values())

    def add(self, context: str, namespace: str, job: str, mounts: dict[str, str]) -> Renewal:
        if (not context or not namespace or not re.fullmatch(r"[a-z0-9][a-z0-9.-]*", job)
                or not mounts or any(not re.fullmatch(r"[\w.-]+", k)
                                     or not re.fullmatch(r"[a-z0-9]+/[a-z0-9-]+", v)
                                     for k, v in mounts.items())):
            raise K8sError("Provide context, namespace, generated Job and KEY=ACCOUNT/CONTAINER")
        entry = Renewal(context, namespace, job, mounts).check()
        if entry is None:
            raise K8sError("Volcano Job is missing or terminal")
        with self._lock:
            old = self._entries.get(entry.key)
            if old and (old.mounts, old.job_uid, old.secret_uid) != (
                mounts, entry.job_uid, entry.secret_uid
            ):
                raise K8sError("Different registration exists; remove it first")
            self._save(entry.key, entry)
        return entry

    def submitted(self, spec: JobSpec, result: JobResult) -> None:
        if spec.service != "volcano" or not spec.storage or result.status != "submitted":
            return
        cfg = build_volcano_config_from_request(spec)
        context = cfg.context or _kubectl("config", "current-context")
        self.add(context, resolve_namespace(cfg), result.azure_name, {
            k: f"{m.storage_account_name}/{m.container_name}" for k, m in spec.storage.items()
        })

    def remove(self, context: str, namespace: str, job: str) -> None:
        with self._lock:
            self._save((context, namespace, job), None)

    def _current(self, entry: Renewal) -> bool:
        with self._lock:
            return not self._stop.is_set() and self._entries.get(entry.key) is entry

    def renew_now(self, context: str, namespace: str, job: str) -> Renewal:
        """Run one early renewal through the normal binding and policy checks."""
        with self._lock:
            entry = self._entries.get((context, namespace, job))
        if entry is None:
            raise K8sError("Job is not registered for mount renewal")
        updated = entry.check(can_renew=lambda: self._current(entry), early=True)
        with self._lock:
            if self._entries.get(entry.key) is not entry or self._stop.is_set():
                raise K8sError("Registration changed; check aj k8s renewals list")
            self._save(entry.key, updated)
        if updated is None:
            raise K8sError("Job is missing, replaced or terminal; stopped tracking")
        return updated

    def poll(self) -> None:
        for entry in self.entries():
            if self._stop.is_set() or entry.check_at > time.time():
                continue
            try:
                updated = entry.check(can_renew=lambda: self._current(entry))
            except Exception as exc:
                # Unexpected exceptions can contain raw Secret response data.
                reason = str(exc) if isinstance(exc, K8sError) else type(exc).__name__
                log.error("Mount renewal for %s failed: %s; retry in %ss", entry.job, reason, RETRY)
                updated = replace(entry, error=reason, check_at=time.time() + RETRY)
            with self._lock:
                if self._entries.get(entry.key) is entry:
                    self._save(entry.key, updated)

    def run(self) -> None:
        while not self._stop.is_set():
            try:
                self.poll()
            except OSError:
                log.exception("Cannot save AJ mount renewal journal; retrying")
            self._stop.wait(60)

    def stop(self) -> None:
        self._stop.set()
