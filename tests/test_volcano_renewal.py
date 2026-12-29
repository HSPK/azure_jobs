from __future__ import annotations

import base64
import json
from types import SimpleNamespace

import pytest
from click.testing import CliRunner

from azure_jobs.client.cli import main
from azure_jobs.server.submit.volcano import renewal as r
from azure_jobs.shared.errors import K8sError
from azure_jobs.shared.job.spec import JobResult


def sas(expiry, issuer="owner"):
    return (f"sr=c&sp=racwdl&spr=https&se={r._utc(expiry)}&ske={r._utc(expiry)}"
            f"&skoid={issuer}&sktid=tenant&sig=synthetic-only")


@pytest.fixture
def cluster(monkeypatch):
    state = SimpleNamespace(
        now=1800000000, binding="uid|Running|demo-|demo-blob",
        secret_uid="secret-uid", patches=[], issuer="owner", fail=False,
    )
    state.token = sas(state.now + 2 * r.LEAD)
    monkeypatch.setattr(r, "time", SimpleNamespace(time=lambda: state.now))

    def kubectl(action, resource, *args, body=None):
        assert "--context" in args and "example" in args and "team" in args
        if resource == "jobs.batch.volcano.sh":
            return state.binding
        assert resource == "secret" and args[0] == "demo-blob"
        if action == "get":
            encoded = base64.b64encode(state.token.encode()).decode()
            return f"{state.secret_uid}|42|" + json.dumps({"data": encoded})
        assert action == "patch" and "--patch-file=/dev/stdin" in args
        assert "sig=" not in str(args)
        patch = json.loads(body)
        assert patch["metadata"] == {"resourceVersion": "42", "uid": "secret-uid"}
        state.patches.append(patch)
        state.token = patch["stringData"]["data"]

    def mint(account, container, hours):
        assert (account, container) == ("exampleacct", "dataset")
        if state.fail:
            raise r.BlobMountError("synthetic-only")
        return sas(state.now + hours * 3600, state.issuer)

    monkeypatch.setattr(r, "_kubectl", kubectl)
    monkeypatch.setattr("azure_jobs.server.submit.volcano.storage._mint_sas", mint)
    return state


def add(queue):
    return queue.add("example", "team", "demo-ab123", {"data": "exampleacct/dataset"})


def test_renew_after_restart_with_retry_and_no_credentials(cluster, tmp_path, caplog):
    path = tmp_path / "renewals.json"
    q = r.RenewalQueue(path)
    add(q)
    add(q)
    assert len(q.entries()) == 1 and not cluster.patches
    assert path.stat().st_mode & 0o777 == 0o600
    cluster.now += r.LEAD
    cluster.fail = True
    q = r.RenewalQueue(path)
    q.poll()
    assert "az login" in q.entries()[0].error
    cluster.fail = False
    q.poll()
    assert not cluster.patches
    cluster.now += r.RETRY
    q.poll()
    assert len(cluster.patches) == 1
    assert not q.entries()[0].error
    assert q.entries()[0].expires > cluster.now + 6 * r.LEAD
    assert "synthetic-only" not in path.read_text() + caplog.text
    cluster.now += r.CHECK
    cluster.binding = "uid|Completed|demo-|demo-blob"
    q.poll()
    assert not r.RenewalQueue(path).entries()


@pytest.mark.parametrize("change", ["job", "secret", "issuer", "scope", "external"])
def test_no_write_after_binding_or_permission_change(cluster, tmp_path, change):
    q = r.RenewalQueue(tmp_path / "state.json")
    add(q)
    cluster.now += r.LEAD
    if change == "job":
        cluster.binding = "new|Running|demo-|demo-blob"
    elif change == "secret":
        cluster.secret_uid = "replacement"
    elif change == "scope":
        cluster.token += "&sip=192.0.2.1"
    elif change == "issuer":
        cluster.issuer = "different"
    else:
        cluster.token = sas(cluster.now + 5 * r.LEAD)
    q.poll()
    assert not cluster.patches
    if change == "job":
        assert not q.entries()
    elif change == "external":
        assert q.entries()[0].expires == cluster.now + 5 * r.LEAD
    else:
        assert q.entries()[0].error


def test_untrack_during_mint_prevents_patch(cluster, tmp_path, monkeypatch):
    q = r.RenewalQueue(tmp_path / "state.json")
    entry = add(q)
    cluster.now += r.LEAD
    original = r.refresh_secret_manifest

    def untrack(*args):
        q.remove(*entry.key)
        return original(*args)

    monkeypatch.setattr(r, "refresh_secret_manifest", untrack)
    q.poll()
    assert not cluster.patches and not q.entries()


def test_cli_renewals(cluster, local_daemon):
    runner = CliRunner()
    args = ["--json", "k", "renewals"]
    target = ["--context", "example", "-n", "team", "demo-ab123"]
    result = runner.invoke(main, args + ["add", "--mount", "data=exampleacct/dataset", *target])
    assert result.exit_code == 0, result.output
    local_daemon.state.started_at = 0
    assert not local_daemon.idle_expired()
    result = runner.invoke(main, args + ["list"])
    assert result.exit_code == 0 and "demo-ab123" in result.output
    assert "synthetic-only" not in result.output
    result = runner.invoke(main, args + ["remove", *target])
    assert result.exit_code == 0, result.output
    assert local_daemon.idle_expired()
    assert not cluster.patches


def test_cli_renew_now(cluster, local_daemon):
    runner = CliRunner()
    args = ["--json", "k8s", "renewals", "run", "--context", "example", "-n", "team"]
    q = local_daemon.state.contexts.renewals
    entry = add(q)
    assert runner.invoke(main, args + ["unknown"]).exit_code != 0
    assert not cluster.patches
    result = runner.invoke(main, args + [entry.job])
    assert result.exit_code == 0, result.output
    assert len(cluster.patches) == 1
    assert q.entries()[0].expires > entry.expires
    assert json.loads(result.output)["rows"] == [q.entries()[0].status()]


def test_submit_renewals(cluster, local_daemon, monkeypatch):
    calls = []

    def submit(spec, **kwargs):
        calls.append(spec.name)
        return JobResult(spec.name, azure_name="demo-ab123", status="submitted")

    monkeypatch.setattr("azure_jobs.server.submit.get_backend", lambda name: SimpleNamespace(fn=submit))
    payload = dict(
        service="volcano", name="demo",
        backend_spec=dict(context="example", namespace="team", cpus_per_node=2, memory="4Gi"),
        storage={"data": dict(storage_account_name="exampleacct", container_name="dataset")},
    )
    registry = local_daemon.state.contexts
    assert registry.submit_project(payload).status == "submitted"
    assert registry.renewals.entries()[0].job == "demo-ab123"
    cluster.binding = "other|Running|demo-|other-blob"
    with pytest.raises(K8sError):
        add(registry.renewals)
    outcome = registry.submit_project(payload)
    assert outcome.status == "submitted" and "registration failed" in outcome.note
    assert calls == ["demo", "demo"]
