"""Tests for the parallel code-upload strategy abstraction (volcano backend)."""

from __future__ import annotations

import subprocess
import os
import shlex
import tarfile
from pathlib import Path
from unittest.mock import MagicMock, call, patch

import pytest

from azure_jobs.server.submit.volcano import (
    BlobUploader,
    BlobUploadOpts,
    CodeUploadResult,
    KubectlExecUploader,
    VolcanoOpts,
    build_volcano_job,
    pick_uploader,
    resolve_namespace,
)
from azure_jobs.server.submit.volcano.config import STARTUP_SCRIPT_DIR, VolcanoConfig
from azure_jobs.server.submit.volcano.entry import submit_via_volcano
from azure_jobs.server.submit.volcano.uploaders import blob as blob_mod
from azure_jobs.server.submit.volcano.runtime_scripts import (
    build_scripts_config_map,
    source_script,
)
from azure_jobs.shared.errors import ConfigError
from azure_jobs.shared.job.spec import (
    JobResult,
    JobSpec,
)
from azure_jobs.shared.template.models import Template


def _blob_extra(**blob: object) -> dict:
    """Shortcut: build the JobSpec.extra dict for the blob strategy."""
    return {"code_upload": {"strategy": "blob", "blob": dict(blob)}}


class TestExtraField:
    """_extra in the YAML round-trips into Template + JobSpec.extra."""

    def test_template_keeps_extra_unparsed(self):
        t = Template.from_dict({"_extra": {"code_upload": {"strategy": "blob"}}})
        assert t._extra == {"code_upload": {"strategy": "blob"}}

    def test_template_without_extra_defaults_to_empty(self):
        t = Template.from_dict({})
        assert t._extra == {}

    def test_build_job_spec_passes_extra_through_untouched(self, tmp_path: Path):
        """build_job_spec must passthrough _extra opaquely; backend refines add their own slot."""
        from azure_jobs.shared.job import build_job_spec

        extra = {
            "code_upload": {
                "strategy": "blob",
                "blob": {
                    "storage_account": "mysa",
                    "container": "aj-code",
                    "upload_dir": "snap",
                    "sas_expiry_days": 3,
                    "pod_download_retries": 9,
                },
            },
            # forward-compat: unknown keys must survive the build untouched
            "future_feature": {"foo": "bar"},
        }
        tmpl = Template.from_dict(
            {
                "jobs": [{"name": "j", "sku": "x"}],
                "target": {
                    "service": "volcano", "cpus_per_node": 4, "memory": "8Gi",
                },
                "_extra": extra,
            }
        )
        spec = build_job_spec(
            tmpl,
            name="j",
            sid="sid",
            sku="x",
            user_command="echo",
            user_args=(),
            nodes=1,
            gpus_per_node=1,
            code_dir=str(tmp_path),
        )
        # All template _extra entries survive verbatim.
        assert spec.extra["code_upload"] == extra["code_upload"]
        assert spec.extra["future_feature"] == extra["future_feature"]
        # The Volcano backend's typed config lives in the dedicated
        # backend_spec slot, NOT in extra (extra is _extra passthrough).
        from azure_jobs.shared.opts.volcano import VolcanoOpts

        assert isinstance(spec.backend_spec, VolcanoOpts)
        assert "volcano" not in spec.extra
        # JobSpec must NOT grow strategy-specific top-level fields.
        assert not hasattr(spec, "code_upload")

    def test_default_backend_spec_is_typed(self, tmp_path: Path):
        from azure_jobs.shared.job import build_job_spec

        tmpl = Template.from_dict({"jobs": [{"name": "j", "sku": "x"}]})
        spec = build_job_spec(
            tmpl,
            name="j",
            sid="sid",
            sku="x",
            user_command="echo",
            user_args=(),
            nodes=1,
            gpus_per_node=1,
            code_dir=str(tmp_path),
        )
        # Default service is "aml" → AML build_spec_backend produces a
        # typed AmlOpts in the dedicated backend_spec slot.
        from azure_jobs.shared.opts.aml import AmlOpts

        assert isinstance(spec.backend_spec, AmlOpts)
        assert spec.backend_spec.identity == "managed"
        # extra is reserved for template _extra passthrough — empty by default.
        assert spec.extra == {}


class TestPickUploader:
    """``pick_uploader`` is the single dispatch entry point."""

    def test_defaults_to_kubectl_exec(self):
        assert isinstance(pick_uploader({}), KubectlExecUploader)
        assert isinstance(pick_uploader(None), KubectlExecUploader)
        assert isinstance(pick_uploader({"code_upload": {}}), KubectlExecUploader)
        assert isinstance(
            pick_uploader({"code_upload": {"strategy": ""}}), KubectlExecUploader
        )

    def test_picks_blob(self):
        assert isinstance(
            pick_uploader({"code_upload": {"strategy": "blob"}}), BlobUploader
        )

    def test_ignores_unrelated_extras(self):
        assert isinstance(
            pick_uploader({"other": {"strategy": "blob"}}), KubectlExecUploader
        )

    def test_returns_fresh_instance(self):
        a = pick_uploader({"code_upload": {"strategy": "blob"}})
        b = pick_uploader({"code_upload": {"strategy": "blob"}})
        assert a is not b

    def test_unknown_strategy_raises_config_error(self):
        with pytest.raises(ConfigError, match="Unknown code-upload strategy"):
            pick_uploader({"code_upload": {"strategy": "nope"}})

    def test_register_uploader_is_gone(self):
        """Two-strategy if/else dispatch — no register_uploader to misuse."""
        import azure_jobs.server.submit.volcano as _vol
        import azure_jobs.server.submit.volcano.uploaders as _up

        assert not hasattr(_vol, "register_uploader")
        assert not hasattr(_up, "register_uploader")
        assert not hasattr(_up, "_STRATEGIES")


class TestBlobUploadOptsParser:
    """BlobUploadOpts.from_extra owns the blob schema, not job/build.py."""

    def test_parses_full_blob_section(self):
        opts = BlobUploadOpts.from_extra(
            {
                "code_upload": {
                    "blob": {
                        "storage_account": "mysa",
                        "container": "c",
                        "upload_dir": "snap",
                        "sas_expiry_days": 3,
                        "pod_download_retries": 9,
                    }
                }
            }
        )
        assert opts.storage_account == "mysa"
        assert opts.container == "c"
        assert opts.upload_dir == "snap"
        assert opts.sas_expiry_days == 3
        assert opts.pod_download_retries == 9

    def test_missing_blob_yields_defaults(self):
        opts = BlobUploadOpts.from_extra({})
        assert opts == BlobUploadOpts()
        opts = BlobUploadOpts.from_extra(None)
        assert opts == BlobUploadOpts()

    def test_defaults(self):
        opts = BlobUploadOpts()
        assert opts.sas_expiry_days == 1
        assert opts.upload_dir == "aj-code"
        assert opts.pod_download_retries == 5


class TestUploaderDispatchRemoved:
    """Sanity: the old registry-like API has been deleted."""

    def test_no_register_or_strategies_dict(self):
        import azure_jobs.server.submit.volcano.uploaders as _up

        for gone in ("_STRATEGIES", "register_uploader", "available_strategies",
                     "get_code_uploader", "strategy_from_extra"):
            assert not hasattr(_up, gone), f"unexpected symbol still present: {gone}"


def _vol_cfg(**over) -> VolcanoConfig:
    base = dict(
        name="j-abc",
        nodes=1,
        gpus_per_node=1,
        cpus_per_node=4,
        memory="8Gi",
        image="img:latest",
        command=["echo hi"],
        code_dir="/some/code",
        pvc_name="pvc",
        pvc_mount_dir="/mnt/pvc",
    )
    base.update(over)
    return VolcanoConfig(**base)


class TestKubectlExecUploader:
    def test_returns_pvc_code_path_and_no_setup(self, tmp_path: Path):
        cfg = _vol_cfg(code_dir=str(tmp_path))
        spec = JobSpec(name="j-abc", service="volcano")
        u = KubectlExecUploader()
        with patch(
            "azure_jobs.server.submit.volcano.uploaders.kubectl_exec.upload_code_to_pvc",
            return_value=(True, ""),
        ) as m:
            r = u.prepare(cfg, spec, namespace="ns")
        assert m.called
        assert r.ok is True
        assert r.pod_setup_lines == []
        assert r.code_path == "/mnt/pvc/aj_code/j-abc"

    def test_propagates_underlying_error(self):
        cfg = _vol_cfg()
        spec = JobSpec(name="j-abc", service="volcano")
        u = KubectlExecUploader()
        with patch(
            "azure_jobs.server.submit.volcano.uploaders.kubectl_exec.upload_code_to_pvc",
            return_value=(False, "kubectl apply exit=1\nstderr: Forbidden"),
        ):
            r = u.prepare(cfg, spec, namespace="ns")
        assert r.ok is False
        assert "Forbidden" in r.error

    def test_no_pvc_is_a_silent_noop(self, tmp_path: Path):
        cfg = _vol_cfg(code_dir=str(tmp_path), pvc_name="", pvc_mount_dir="")
        spec = JobSpec(name="j-abc", service="volcano")
        with patch(
            "azure_jobs.server.submit.volcano.uploaders.kubectl_exec.upload_code_to_pvc"
        ) as m:
            r = KubectlExecUploader().prepare(cfg, spec, namespace="ns")
        assert m.called is False
        assert r.ok is True
        assert r.code_path == ""


class TestBlobUploader:
    @pytest.mark.parametrize("setup_fails", [False, True])
    def test_archived_startup_preserves_setup_environment_and_failure(
        self, tmp_path: Path, volcano_runtime_dir: Path, setup_fails: bool,
    ):
        code = tmp_path / "source code"
        code.mkdir()
        (code / "input.txt").write_text("input", encoding="utf-8")
        cfg = _vol_cfg(
            name="archive-startup", nodes=2, code_dir=str(code),
            workdir_mount_path=str(tmp_path / "work dir"),
            setup_commands=[
                "export AJ_TEST_SETTING='configured value'",
                *(["false"] if setup_fails else []),
            ],
            command=['printf "%s" "$AJ_TEST_SETTING" > receipt.txt'],
        )
        request = JobSpec(name=cfg.name, service="volcano", extra=_blob_extra(
            storage_account="account", container="code",
        ))
        files: dict[str, bytes] = {}

        def capture(_url, _sas, archive_path, _emit):
            with tarfile.open(archive_path, "r:gz") as archive:
                for member in archive.getmembers():
                    handle = archive.extractfile(member)
                    assert handle is not None
                    files[member.name] = handle.read()

        with (
            patch.object(blob_mod, "_generate_sas_token", return_value="test-credential"),
            patch.object(blob_mod, "_put_blob", side_effect=capture),
        ):
            result = BlobUploader().prepare(cfg, request, namespace="training")
        assert result.ok, result.error
        assert set(result.startup_scripts) == {"master", "worker"}
        job = build_volcano_job(
            cfg, namespace="training", code_path=result.code_path,
            code_setup_lines=result.pod_setup_lines,
            startup_scripts=result.startup_scripts,
        )
        for task in job["spec"]["tasks"]:
            script = task["template"]["spec"]["containers"][0]["args"][0]
            assert "AJ_TEST_SETTING" not in script
            assert "receipt.txt" not in script
            assert result.startup_scripts[task["name"]] in script
            assert script.index("blob_download.sh") < script.index(STARTUP_SCRIPT_DIR)
        assert all(b"test-credential" not in content for content in files.values())

        extracted = tmp_path / "downloaded code"
        for name, content in files.items():
            path = extracted / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
        startup = extracted / STARTUP_SCRIPT_DIR / "master.sh"
        startup.write_text(
            startup.read_text().replace("/mnt/aj-scripts", str(volcano_runtime_dir)),
            encoding="utf-8",
        )
        completed = subprocess.run(
            ["bash", "-lc", ". " + shlex.quote(str(startup))],
            env={**os.environ, "_aj_code_dir": str(extracted), "HOSTNAME": "job-master-0"},
            capture_output=True, text=True,
        )
        receipts = list((tmp_path / "work dir").rglob("receipt.txt"))
        if setup_fails:
            assert completed.returncode != 0
            assert not receipts
        else:
            assert completed.returncode == 0, completed.stderr
            assert len(receipts) == 1
            assert receipts[0].read_text() == "configured value"
            assert (receipts[0].parent / "input.txt").read_text() == "input"

    def test_reserved_startup_directory_is_not_overwritten(self, tmp_path: Path):
        (tmp_path / STARTUP_SCRIPT_DIR).mkdir()
        cfg = _vol_cfg(code_dir=str(tmp_path))
        request = JobSpec(name=cfg.name, service="volcano", extra=_blob_extra(
            storage_account="account", container="code",
        ))
        with patch.object(blob_mod, "_put_blob") as upload:
            result = BlobUploader().prepare(cfg, request, namespace="training")
        assert not result.ok
        assert "reserved" in result.error
        upload.assert_not_called()

    def test_rejects_missing_required_fields(self):
        cfg = _vol_cfg()
        spec = JobSpec(name="j", service="volcano", extra={**(_blob_extra())})
        r = BlobUploader().prepare(cfg, spec, namespace="ns")
        assert r.ok is False
        assert "storage_account" in r.error and "container" in r.error

    def test_rejects_missing_code_dir(self):
        cfg = _vol_cfg(code_dir="")
        spec = JobSpec(name="j", service="volcano", extra={**(_blob_extra(storage_account="sa", container="c"))})
        r = BlobUploader().prepare(cfg, spec, namespace="ns")
        assert r.ok is False
        assert "code_dir" in r.error

    def test_rejects_nonexistent_code_dir(self, tmp_path: Path):
        cfg = _vol_cfg(code_dir=str(tmp_path / "does-not-exist"))
        spec = JobSpec(name="j", service="volcano", extra={**(_blob_extra(storage_account="sa", container="c"))})
        r = BlobUploader().prepare(cfg, spec, namespace="ns")
        assert r.ok is False
        assert "not a directory" in r.error

    def test_happy_path_uploads_and_emits_pod_setup(self, tmp_path: Path):
        # Create a tiny code tree
        (tmp_path / "main.py").write_text("print('hi')\n")
        (tmp_path / "data").mkdir()
        (tmp_path / "data" / "x.txt").write_text("x\n")

        cfg = _vol_cfg(name="j-xyz", code_dir=str(tmp_path), code_ignore=[])
        spec = JobSpec(name="j-xyz", service="volcano", extra={**(_blob_extra(
                storage_account="mysa",
                container="aj-code",
                upload_dir="snap",
                sas_expiry_days=2,
                pod_download_retries=7,
            ))})

        upload_sas = "sv=2024-01-01&sp=cw&sig=upload"
        download_sas = "sv=2024-01-01&sp=r&sig=download"
        with patch.object(
            blob_mod,
            "_generate_sas_token",
            side_effect=[upload_sas, download_sas],
        ) as m_sas, patch.object(blob_mod.requests, "put") as m_put:
            m_put.return_value = MagicMock(status_code=201, text="")
            events: list = []
            r = BlobUploader().prepare(
                cfg, spec, namespace="ns", on_event=events.append
            )

        assert r.ok is True, r.error
        assert m_put.called
        put_url = m_put.call_args.args[0]
        assert put_url.startswith(
            "https://mysa.blob.core.windows.net/aj-code/snap/"
        )
        archive_hash = put_url.split("/snap/", 1)[1].split(".tgz", 1)[0]
        assert len(archive_hash) == 64
        assert all(char in "0123456789abcdef" for char in archive_hash)
        assert m_sas.call_args_list == [
            call("mysa", "aj-code", f"snap/{archive_hash}.tgz", "cw", 2),
            call("mysa", "aj-code", f"snap/{archive_hash}.tgz", "r", 2),
        ]
        assert put_url.endswith(f".tgz?{upload_sas}")

        # Per-job inputs stay in the Job; public implementation stays in ConfigMap.
        lines = "\n".join(r.pod_setup_lines)
        assert download_sas in lines
        assert upload_sas not in lines
        assert "blob_download.sh" in lines
        assert archive_hash in lines
        # azcopy bootstrap is wired to the configured retry count
        assert "install_azcopy.sh 7 /tmp" in lines
        assert "downloadazcopy-v10-linux" not in lines
        assert r.code_path == f"/tmp/aj-code/{archive_hash}"
        # extract_dir is referenced in tar xzf
        assert r.code_path in lines

    def test_az_cli_missing_yields_clean_error(self, tmp_path: Path):
        (tmp_path / "main.py").write_text("print('x')\n", encoding="utf-8")
        cfg = _vol_cfg(code_dir=str(tmp_path))
        spec = JobSpec(name="j", service="volcano", extra={**(_blob_extra(storage_account="sa", container="c"))})
        with patch.object(
            blob_mod.subprocess, "run", side_effect=FileNotFoundError("az")
        ):
            r = BlobUploader().prepare(cfg, spec, namespace="ns")
        assert r.ok is False
        assert "Azure CLI" in r.error and "kubectl-exec" in r.error

    def test_az_cli_nonzero_exit_surfaces_stderr(self, tmp_path: Path):
        (tmp_path / "main.py").write_text("print('x')\n", encoding="utf-8")
        cfg = _vol_cfg(code_dir=str(tmp_path))
        spec = JobSpec(name="j", service="volcano", extra={**(_blob_extra(storage_account="sa", container="c"))})
        fake = subprocess.CompletedProcess(
            args=["az"], returncode=2, stdout="", stderr="AADSTS50076: MFA required"
        )
        with patch.object(blob_mod.subprocess, "run", return_value=fake):
            r = BlobUploader().prepare(cfg, spec, namespace="ns")
        assert r.ok is False
        assert "MFA required" in r.error
        assert "Storage Blob Delegator" in r.error

    def test_blob_put_403_no_retry_storm(self, tmp_path: Path):
        (tmp_path / "f.txt").write_text("x")
        cfg = _vol_cfg(code_dir=str(tmp_path))
        spec = JobSpec(name="j", service="volcano", extra={**(_blob_extra(storage_account="sa", container="c"))})
        with patch.object(
            blob_mod, "_generate_sas_token", return_value="sas"
        ), patch.object(blob_mod.requests, "put") as m_put:
            m_put.return_value = MagicMock(status_code=403, text="Forbidden")
            r = BlobUploader().prepare(cfg, spec, namespace="ns")
        assert r.ok is False
        assert "403" in r.error
        # 401/403/404 should break out immediately, not retry 3x
        assert m_put.call_count == 1


class TestBuildVolcanoJobInjection:
    def test_default_layout_preserves_legacy_script(self):
        cfg = _vol_cfg()
        spec = build_volcano_job(cfg, namespace="ns")
        args = spec["spec"]["tasks"][0]["template"]["spec"]["containers"][0]["args"][0]
        # Legacy PVC path
        assert "/mnt/pvc/aj_code/j-abc" in args
        # No curl/blob script
        assert "curl" not in args

    def test_custom_code_path_and_setup_lines(self):
        cfg = _vol_cfg()
        spec = build_volcano_job(
            cfg,
            namespace="ns",
            code_setup_lines=[
                "echo before",
                "curl -fL -o /tmp/code.tgz 'https://blob/x'",
                "tar xzf /tmp/code.tgz -C /tmp/extract",
            ],
            code_path="/tmp/extract",
        )
        args = spec["spec"]["tasks"][0]["template"]["spec"]["containers"][0]["args"][0]
        assert "echo before" in args
        assert "curl -fL -o /tmp/code.tgz" in args
        # cp -a copies from custom code_path
        assert "cp -a /tmp/extract/. " in args
        # legacy PVC path is no longer baked in
        assert "/mnt/pvc/aj_code/j-abc" not in args


class TestSubmitViaVolcanoStrategyDispatch:
    """End-to-end: submit_via_volcano picks the right uploader per request."""

    @pytest.fixture(autouse=True)
    def _kubectl_present(self):
        with patch(
            "azure_jobs.server.submit.volcano.entry.shutil.which",
            return_value="/usr/bin/kubectl",
        ):
            yield

    def _run(self, strategy: str, uploader_result: CodeUploadResult) -> JobResult:
        spec = JobSpec(
            name="j-abc", service="volcano", code_dir="/some/code",
            extra={"code_upload": {"strategy": strategy}},
            backend_spec=VolcanoOpts(namespace="ns-x", cpus_per_node=4, memory="8Gi"),
        )
        fake_uploader = MagicMock()
        fake_uploader.name = strategy
        fake_uploader.prepare.return_value = uploader_result

        with patch(
            "azure_jobs.server.submit.volcano.entry.pick_uploader",
            return_value=fake_uploader,
        ), patch(
            "azure_jobs.server.submit.volcano.entry.ensure_runtime_scripts",
        ), patch(
            "azure_jobs.server.submit.volcano.entry.subprocess.run"
        ) as m_run:
            m_run.return_value = subprocess.CompletedProcess(
                args=["kubectl"], returncode=0, stdout="job created", stderr=""
            )
            return submit_via_volcano(spec)

    def test_dispatches_to_configured_strategy(self):
        r = self._run(
            "blob",
            CodeUploadResult(
                ok=True,
                pod_setup_lines=["curl ..."],
                code_path="/tmp/extract",
            ),
        )
        assert r.status == "submitted"

    def test_failure_includes_strategy_name_and_detail(self):
        r = self._run(
            "blob",
            CodeUploadResult(
                ok=False,
                error="Blob upload failed: az not logged in",
            ),
        )
        assert r.status == "failed"
        assert "blob" in r.error
        assert "az not logged in" in r.error
        # short note also includes strategy
        assert "blob" in r.note

    def test_unknown_strategy_returns_clean_error_not_crash(self):
        spec = JobSpec(
            name="j-abc", service="volcano", code_dir="/some/code",
            extra={"code_upload": {"strategy": "hocus-pocus"}},
            backend_spec=VolcanoOpts(namespace="ns-x", cpus_per_node=4, memory="8Gi"),
        )
        r = submit_via_volcano(spec)
        assert r.status == "failed"
        assert "hocus-pocus" in r.error
        assert "Available" in r.error


class TestResolveNamespace:
    def test_explicit_namespace_wins(self):
        cfg = _vol_cfg()
        cfg.namespace = "my-ns"
        assert resolve_namespace(cfg) == "my-ns"

    def test_falls_back_to_kubectl_default_when_lookup_fails(self):
        cfg = _vol_cfg()
        cfg.namespace = ""
        with patch(
            "azure_jobs.server.submit.volcano.config.subprocess.run",
            side_effect=FileNotFoundError("kubectl"),
        ):
            assert resolve_namespace(cfg) == "default"


class TestMountedUploaderScripts:
    """Run the same script files mounted by Kubernetes."""

    def test_install_azcopy_round_trip(self):
        text = build_scripts_config_map("ns")["data"]["install_azcopy.sh"]
        assert 'seq 1 "$_aj_bootstrap_retries"' in text
        assert "downloadazcopy-v10-linux" in text
        assert "{RETRIES}" not in text
        assert "exit 0" not in text

    def test_preinstalled_azcopy_does_not_exit_the_combined_script(
        self, tmp_path: Path, volcano_runtime_dir: Path,
    ):
        bin_dir = tmp_path / "bin"
        bin_dir.mkdir()
        azcopy = bin_dir / "azcopy"
        azcopy.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
        azcopy.chmod(0o755)
        marker = tmp_path / "continued"
        script = source_script("install_azcopy.sh", 1, str(tmp_path))
        script = script.replace("/mnt/aj-scripts", str(volcano_runtime_dir))
        result = subprocess.run(
            [
                "bash",
                "-c",
                f"{script}\nprintf continued > {marker}",
            ],
            env={"PATH": f"{bin_dir}:/usr/bin:/bin"},
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, result.stderr
        assert marker.read_text(encoding="utf-8") == "continued"

    def test_blob_download_round_trip(self):
        text = build_scripts_config_map("ns")["data"]["blob_download.sh"]
        assert "azcopy copy" in text
        assert '_aj_url_with_sas="$3"' in text
        assert '_aj_expected_sha256="$4"' in text
        assert "SHA-256 mismatch" in text
        assert "{EXTRACT_DIR}" not in text
        assert "{URL_WITH_SAS}" not in text
        assert "{EXPECTED_SHA256}" not in text

    def test_bash_constructs_are_left_alone(self):
        """Mounting scripts must preserve their Bash constructs."""
        text = build_scripts_config_map("ns")["data"]["install_azcopy.sh"]
        assert "$(uname -m)" in text
        assert "$(mktemp" in text
        # bash command grouping `{ ... }` (with spaces) is not a {KEY} match
        assert 'mkdir -p "$_aj_temp_dir/aj-bin"' in text


class TestRenderAmltDoesNotLeakExtra:
    """JobSpec.extra is aj-only — it must never reach the amlt-bound YAML."""

    def test_extra_does_not_appear_in_rendered_yaml(self, tmp_path: Path):
        from azure_jobs.shared.job import build_job_spec, render_amlt_yaml

        tmpl = Template.from_dict(
            {
                "jobs": [{"name": "j", "sku": "x", "command": ["echo"]}],
                "target": {
                    "service": "volcano", "cpus_per_node": 4, "memory": "8Gi",
                },
                "environment": {"image": "img"},
                "_extra": {
                    "code_upload": {
                        "strategy": "blob",
                        "blob": {"storage_account": "secret", "container": "c"},
                    },
                    "future_feature": {"foo": "bar"},
                },
            }
        )
        spec = build_job_spec(
            tmpl,
            name="j",
            sid="sid",
            sku="x",
            user_command="echo",
            user_args=(),
            nodes=1,
            gpus_per_node=1,
            code_dir=str(tmp_path),
        )
        rendered = render_amlt_yaml(spec)
        import yaml as _yaml

        y = _yaml.safe_dump(rendered, sort_keys=False)
        for needle in ("_extra", "code_upload", "future_feature", "secret"):
            assert needle not in y, f"{needle!r} leaked into amlt YAML"
