"""Tests for core/submit.py — the Azure ML submission engine."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from azure_jobs.server.submit.archive import ArchiveMetadata
from azure_jobs.shared.config import AJWorkspace
from azure_jobs.shared.errors import parse_exception_message
from azure_jobs.shared.job import (
    StorageMount,
    JobSpec,
    build_job_spec,
    render_amlt_yaml,
)
from azure_jobs.shared.job.command import build_user_command
from azure_jobs.shared.opts.aml import AmlOpts
from azure_jobs.server.submit.azureml.image import (
    _SING_DUMMY_IMAGE,
    _build_environment,
)
from azure_jobs.server.submit.azureml.storage import _build_storage_mounts
from azure_jobs.server.submit.azureml.target import (
    _build_identity,
    _build_resources,
    _resolve_compute,
    _resolve_sing_identity,
)
from azure_jobs.shared.sku import MatchedInstances
from azure_jobs.shared.template import Template


def _make_request(
    conf: dict,
    *,
    name: str = "test-job",
    sku: str | None = None,
    workspace: AJWorkspace | None = None,  # accepted but ignored — kept so older test sites keep compiling
    **kwargs,
) -> JobSpec:
    """Helper to build JobSpec from dict config for testing.

    Calls build_job_spec and returns the request object.
    """
    del workspace  # build_job_spec no longer takes a workspace
    if sku is None:
        sku = conf.get("jobs", [{}])[0].get("sku", "default")

    template_obj = Template.from_dict(conf)
    return build_job_spec(
        template_obj,
        name=name,
        sid="test123",
        sku=sku,
        user_command="echo test",
        user_args=(),
        nodes=1,
        processes_per_node=1,
        **kwargs,
    )


class TestSubmitRequest:
    def test_defaults(self):
        r = JobSpec(name="test", backend_spec=AmlOpts())
        assert r.name == "test"
        assert r.nodes == 1
        assert r.processes_per_node == 1
        assert r.service == "aml"
        assert r.backend_spec.identity == "managed"

    def test_all_fields(self):
        r = JobSpec(name="job1", nodes=4, processes_per_node=8, image="pytorch:latest", service="sing", backend_spec=AmlOpts(compute="gpu-cluster"))
        assert r.backend_spec.compute == "gpu-cluster"
        assert r.nodes == 4
        assert r.service == "sing"


class TestBuildUserCommand:
    def test_non_file_arguments_keep_shell_boundaries(self):
        command = build_user_command(
            "python",
            ("-c", 'print("a b")', "$HOME", "a;b"),
        )

        assert command == (
            "python -c 'print(\"a b\")' '$HOME' 'a;b'"
        )

    def test_python_file_path_and_arguments_are_quoted(
        self, tmp_path, monkeypatch
    ):
        script = tmp_path / "train file.py"
        script.write_text("print('ok')\n", encoding="utf-8")
        monkeypatch.chdir(tmp_path)

        command = build_user_command(
            script.name,
            ("--label", "two words"),
        )

        assert command == "uv run 'train file.py' --label 'two words'"


class TestBuildRequestFromConfig:
    def test_basic_config(self):
        conf = {
            "target": {
                "name": "gpu01",
                "service": "aml",
                "subscription_id": "sub1",
                "resource_group": "rg1",
                "workspace_name": "ws1",
            },
            "environment": {"image": "pytorch:2.0", "registry": "docker.io"},
            "jobs": [{"sku": "G1", "identity": "managed", "command": ["echo hi"]}],
            "code": {"local_dir": "."},
        }
        ws = AJWorkspace()
        r = _make_request(conf, name="test-job", workspace=ws)
        assert r.backend_spec.compute == "gpu01"
        assert r.image == "pytorch:2.0"
        assert r.image_registry == "docker.io"
        assert r.backend_spec.subscription_id == "sub1"
        assert r.backend_spec.workspace_name == "ws1"
        assert r.backend_spec.identity == "managed"

    def test_storage_passthrough(self):
        conf = {
            "target": {"name": "c1", "service": "aml"},
            "environment": {"image": "img"},
            "jobs": [{"sku": "G1"}],
            "storage": {
                "fast": StorageMount(
                    storage_account_name="acct",
                    container_name="c",
                    mount_dir="/mnt/fast",
                )
            },
        }
        ws = AJWorkspace(subscription_id="s", resource_group="r", workspace_name="w")
        r = _make_request(conf, name="j", workspace=ws)
        assert "fast" in r.storage
        assert r.storage["fast"].storage_account_name == "acct"

    def test_workspace_name_from_target(self):
        """target.workspace_name overrides config workspace."""
        conf = {
            "target": {"name": "c1", "service": "sing", "workspace_name": "FastAML"},
            "environment": {"image": "img"},
            "jobs": [{"sku": "G1"}],
        }
        ws = AJWorkspace(
            subscription_id="s", resource_group="r", workspace_name="default_ws"
        )
        r = _make_request(conf, name="j", workspace=ws)
        assert r.backend_spec.workspace_name == "FastAML"

    def test_config_dir_preserved(self):
        conf = {
            "target": {"name": "c1", "service": "aml"},
            "environment": {"image": "img"},
            "jobs": [{"sku": "G1"}],
            "code": {"local_dir": "$CONFIG_DIR/../../"},
        }
        ws = AJWorkspace(subscription_id="s", resource_group="r", workspace_name="w")
        r = _make_request(conf, name="j", workspace=ws)
        assert r.backend_spec.amlt_code_dir == "$CONFIG_DIR/../../"

    def test_env_vars_from_submit_args(self):
        conf = {
            "target": {"name": "c1", "service": "aml"},
            "environment": {"image": "img"},
            "jobs": [{"sku": "G1", "submit_args": {"env": {"FOO": "bar"}}}],
        }
        ws = AJWorkspace(subscription_id="s", resource_group="r", workspace_name="w")
        r = _make_request(conf, name="j", workspace=ws)
        assert r.env_vars.get("FOO") == "bar"

    def test_container_args_from_submit_args(self):
        conf = {
            "target": {"name": "c1", "service": "aml"},
            "environment": {"image": "img"},
            "jobs": [
                {
                    "sku": "G1",
                    "submit_args": {
                        "container_args": {
                            "cpus": 104,
                            "memory": "2808Gi",
                            "shm_size": "1024g",
                        }
                    },
                }
            ],
        }
        ws = AJWorkspace(subscription_id="s", resource_group="r", workspace_name="w")
        r = _make_request(conf, name="j", workspace=ws)
        assert r.backend_spec.container_args.get("cpus") == 104
        assert r.backend_spec.container_args.get("memory") == "2808Gi"
        assert r.backend_spec.shm_size == "1024g"


class TestRenderAmltConfig:
    def test_escapes_dollar_signs(self):
        tmpl = Template.from_dict(
            {
                "description": "run $HOME",
                "jobs": [
                    {
                        "name": "j",
                        "command": ["echo $HOME"],
                        "submit_args": {"env": {"PATH_APPEND": "$HOME/.local/bin"}},
                    }
                ],
                "code": {"local_dir": "$CONFIG_DIR/project"},
            }
        )
        request = JobSpec(name="j", template=tmpl)

        conf = render_amlt_yaml(request)
        assert conf["description"] == "run $$HOME"
        assert conf["jobs"][0]["command"][0] == "echo $$HOME"
        assert (
            conf["jobs"][0]["submit_args"]["env"]["PATH_APPEND"] == "$$HOME/.local/bin"
        )
        # Keep AMLT-resolved path token unchanged
        assert conf["code"]["local_dir"] == "$CONFIG_DIR/project"

    def test_no_container_args_when_user_omitted(self):
        """Raw passthrough — when the user's template carries no
        container_args, the rendered yaml carries none either. Each
        backend then falls back to its platform default (docker ~64MB,
        amlt-volcano 100Gi, native volcano omits emptyDir sizeLimit)."""
        tmpl = Template.from_dict(
            {"target": {"service": "volcano"}, "jobs": [{"name": "j"}]}
        )
        request = JobSpec(name="j", service="volcano", template=tmpl)
        conf = render_amlt_yaml(request)
        assert "container_args" not in (conf["jobs"][0].get("submit_args") or {})

    def test_container_args_passes_through(self):
        """Whatever the user wrote under container_args round-trips
        verbatim — render does not interpret or normalise shm_size."""
        tmpl = Template.from_dict(
            {
                "target": {"service": "volcano"},
                "jobs": [
                    {
                        "name": "j",
                        "submit_args": {"container_args": {"shm_size": "2048Gi"}},
                    }
                ],
            }
        )
        request = JobSpec(name="j", service="volcano", template=tmpl)
        conf = render_amlt_yaml(request)
        assert (
            conf["jobs"][0]["submit_args"]["container_args"]["shm_size"] == "2048Gi"
        )

    def test_raises_without_template(self):
        """Direct JobSpec(...) callers must attach a Template."""
        request = JobSpec(name="j")
        with pytest.raises(ValueError, match="template"):
            render_amlt_yaml(request)


class TestBuildVolcanoJobNameSanitisation:
    """Volcano dispatches to k8s; the Job/Service names must satisfy
    RFC 1035. build_job_spec normalises the name in-place when the
    target service is ``volcano`` so every downstream consumer (render,
    native volcano backend, AJ_NAME env var, record.jsonl) sees the
    same canonical value."""

    def _conf(self, service: str) -> dict:
        target_extra: dict = {}
        if service == "volcano":
            target_extra = {
                "namespace": "ns", "queue": "q", "context": "",
                "cpus_per_node": 4, "memory": "8Gi",
            }
        return {
            "description": "d",
            "target": {"name": "", "service": service, **target_extra},
            "environment": {"image": "alpine"},
            "jobs": [{"sku": "1xG1"}],
        }

    def test_volcano_name_underscores_and_dots_normalised(self):
        r = _make_request(
            self._conf("volcano"),
            name="ml_group_v2.0-t2-vq-dyn-brss-rds-b200_d173cf2a",
        )
        assert r.name == "ml-group-v2-0-t2-vq-dyn-brss-rds-b200-d173cf2a"
        # AJ_NAME env reflects the canonical (sanitised) name.
        assert r.env_vars["AJ_NAME"] == r.name

    def test_volcano_name_starting_with_digit_gets_letter_prefix(self):
        r = _make_request(self._conf("volcano"), name="9foo")
        assert r.name.startswith("j-")

    def test_volcano_name_truncated_with_room_for_amlt_suffix(self):
        # amlt appends "-<8hex>" (9 chars) to the Job stem before the
        # k8s Service name is composed; we cap at 63-9=54 to keep the
        # final Service name within k8s's 63-char limit.
        long_name = "a" * 100
        r = _make_request(self._conf("volcano"), name=long_name)
        assert len(r.name) <= 54
        assert r.name == "a" * 54

    def test_non_volcano_service_preserves_name_for_portal_display(self):
        for svc in ("aml", "sing"):
            r = _make_request(self._conf(svc), name="ml_group_v2.0_abc")
            assert r.name == "ml_group_v2.0_abc", svc


class TestRenderTargetSection:
    """The rendered ``target:`` block must round-trip the user's template
    verbatim under the raw-passthrough path."""

    def _spec(self, raw: dict) -> JobSpec:
        tmpl = Template.from_dict(raw)
        service = (raw.get("target") or {}).get("service", "aml")
        return JobSpec(name="j", service=service, template=tmpl)

    def test_volcano_target_carries_queue(self):
        conf = render_amlt_yaml(
            self._spec(
                {
                    "target": {"service": "volcano", "queue": "team-b"},
                    "jobs": [{"name": "j"}],
                }
            )
        )
        assert conf["target"] == {"service": "volcano", "queue": "team-b"}

    def test_volcano_target_omits_name_when_user_omitted(self):
        conf = render_amlt_yaml(
            self._spec(
                {"target": {"service": "volcano"}, "jobs": [{"name": "j"}]}
            )
        )
        assert "name" not in conf["target"]

    def test_volcano_target_includes_namespace_and_context_when_set(self):
        conf = render_amlt_yaml(
            self._spec(
                {
                    "target": {
                        "service": "volcano",
                        "queue": "q",
                        "namespace": "ns",
                        "context": "ctx",
                    },
                    "jobs": [{"name": "j"}],
                }
            )
        )
        assert conf["target"] == {
            "service": "volcano",
            "queue": "q",
            "namespace": "ns",
            "context": "ctx",
        }

    def test_aml_target_keeps_name(self):
        conf = render_amlt_yaml(
            self._spec(
                {
                    "target": {"service": "aml", "name": "gpu-cluster"},
                    "jobs": [{"name": "j"}],
                }
            )
        )
        assert conf["target"] == {"service": "aml", "name": "gpu-cluster"}

    def test_sing_target_keeps_workspace_name(self):
        conf = render_amlt_yaml(
            self._spec(
                {
                    "target": {
                        "service": "sing",
                        "name": "vc-name",
                        "workspace_name": "FastAML",
                    },
                    "jobs": [{"name": "j"}],
                }
            )
        )
        assert conf["target"] == {
            "service": "sing",
            "name": "vc-name",
            "workspace_name": "FastAML",
        }

    def test_non_volcano_does_not_leak_queue(self):
        """User's ``aml`` target with no ``queue`` field never gains one."""
        conf = render_amlt_yaml(
            self._spec(
                {
                    "target": {"service": "aml", "name": "gpu01"},
                    "jobs": [{"name": "j"}],
                }
            )
        )
        assert "queue" not in conf["target"]


class TestSubmitMocked:
    """Test the submit function with mocked Azure SDK."""

    def test_submit_success(self):
        from azure_jobs.server.submit.azureml.entry import submit

        request = JobSpec(name="test-job", image="pytorch:2.0", command=["echo hello"], backend_spec=AmlOpts(compute="gpu01", subscription_id="sub", resource_group="rg", workspace_name="ws"))

        mock_returned = {
            "name": "test-job-abc",
            "properties": {
                "services": {"Studio": {"endpoint": "https://portal.azure.com/job/123"}}
            },
        }

        with patch(
            "azure_jobs.server.submit.azureml.entry._get_rest_client"
        ) as mock_factory, patch(
            "azure_jobs.server.submit.azureml.entry.create_code_archive",
            return_value=ArchiveMetadata("hash", 1, 1),
        ):
            mock_client = mock_factory.return_value
            mock_client.__enter__.return_value = mock_client
            mock_client.env.get.return_value = SimpleNamespace(id="env-id-1")
            mock_client.blob.upload_archive.return_value = "archive-uri"
            mock_client.blob.upload_file.return_value = "bootstrap-uri"
            mock_client.job.create_or_update.return_value = mock_returned
            result = submit(request)

        assert result.status == "submitted"
        assert result.job_name == "test-job"  # our display name
        assert result.azure_name == "test-job-abc"  # Azure-assigned name
        assert "portal" in result.portal_url

    def test_submit_auth_failure(self):
        from azure_jobs.shared.errors import AuthError
        from azure_jobs.server.submit.azureml.entry import submit

        request = JobSpec(name="test-job", backend_spec=AmlOpts(subscription_id="sub", resource_group="rg", workspace_name="ws"))

        with patch(
            "azure_jobs.server.submit.azureml.entry._get_rest_client",
            side_effect=AuthError("Azure CLI not logged in"),
        ):
            result = submit(request)

        assert result.status == "failed"
        assert "not logged in" in result.error

    def test_submit_status_callback(self):
        from azure_jobs.server.submit.azureml.entry import submit

        request = JobSpec(name="test-job", image="img", backend_spec=AmlOpts(compute="c1", subscription_id="s", resource_group="r", workspace_name="w"))

        mock_returned = {"name": "j1", "properties": {"services": {}}}

        steps = []

        def on_event(ev):
            steps.append(ev.kind)

        with patch(
            "azure_jobs.server.submit.azureml.entry._get_rest_client"
        ) as mock_factory, patch(
            "azure_jobs.server.submit.azureml.entry.create_code_archive",
            return_value=ArchiveMetadata("hash", 1, 1),
        ):
            mock_client = mock_factory.return_value
            mock_client.__enter__.return_value = mock_client
            mock_client.env.get.return_value = SimpleNamespace(id="env-id")
            mock_client.blob.upload_archive.return_value = "archive-uri"
            mock_client.blob.upload_file.return_value = "bootstrap-uri"
            mock_client.job.create_or_update.return_value = mock_returned
            submit(request, on_event=on_event)

        assert "auth" in steps
        assert "submit" in steps
        assert "done" in steps


class TestExtractErrorMessage:
    def test_azure_error_with_code(self):
        msg = (
            "(UserError) Unknown compute target 'foo'.\n"
            "Code: UserError\n"
            "Message: Unknown compute target 'foo'."
        )
        assert (
            parse_exception_message(Exception(msg)) == "Unknown compute target 'foo'."
        )

    def test_simple_error(self):
        assert (
            parse_exception_message(Exception("something broke")) == "something broke"
        )

    def test_multiline_without_code(self):
        msg = "First line\nSecond line\nThird line"
        assert parse_exception_message(Exception(msg)) == "First line"


class TestResolveCompute:
    def test_aml_returns_name(self):
        r = JobSpec(name="j", service="aml", backend_spec=AmlOpts(compute="gpu01", subscription_id="sub-123", resource_group="rg-1", workspace_name="ws-1"))
        arm = _resolve_compute(r)
        assert arm == (
            "/subscriptions/sub-123/resourceGroups/rg-1"
            "/providers/Microsoft.MachineLearningServices"
            "/workspaces/ws-1/computes/gpu01"
        )

    def test_sing_returns_arm_id(self):
        r = JobSpec(name="j", service="sing", backend_spec=AmlOpts(compute="msrresrchvc", vc_subscription_id="sub-123", vc_resource_group="rg-1"))
        arm = _resolve_compute(r)
        assert arm.startswith("/subscriptions/sub-123/")
        assert "virtualclusters/msrresrchvc" in arm

    def test_sing_uses_vc_overrides(self):
        r = JobSpec(name="j", service="sing", backend_spec=AmlOpts(compute="vc1", subscription_id="ws-sub", resource_group="ws-rg", vc_subscription_id="vc-sub", vc_resource_group="vc-rg"))
        arm = _resolve_compute(r)
        assert "/subscriptions/vc-sub/" in arm
        assert "/resourceGroups/vc-rg/" in arm


def _info(name: str, series: str = ""):
    from azure_jobs.server.az_client.arm import InstanceTypeInfo

    return InstanceTypeInfo(name=f"Singularity.{name}", series_id=series)


class TestBuildResources:
    def test_aml_returns_none(self):
        r = JobSpec(name="j", service="aml")
        assert _build_resources(r, "", None, None) is None

    @patch(
        "azure_jobs.server.submit.azureml.sku_match.match_instance_type",
        return_value=MatchedInstances([_info("ND40rs_v2"), _info("ND40s_v3")], "Premium"),
    )
    def test_sing_returns_aisupercomputer(self, mock_resolve):
        r = JobSpec(name="j", service="sing", nodes=2, sku="2xG1", backend_spec=AmlOpts(compute="vc1", vc_subscription_id="s", vc_resource_group="r", sla_tier="Premium", priority="high"))
        res = _build_resources(r, "/subscriptions/s/virtualclusters/vc1", None, None)
        assert "AISuperComputer" in res["properties"]
        aisc = res["properties"]["AISuperComputer"]
        assert aisc["instanceType"] == "Singularity.ND40rs_v2,Singularity.ND40s_v3"
        assert aisc["instanceTypes"] == [
            "Singularity.ND40rs_v2",
            "Singularity.ND40s_v3",
        ]
        assert aisc["instanceCount"] == 2
        assert aisc["slaTier"] == "Premium"
        assert "virtualclusters/vc1" in aisc["VirtualClusterArmId"]
        assert mock_resolve.called

    @patch("azure_jobs.server.submit.azureml.sku_match.match_instance_type", return_value=MatchedInstances([_info("D2_v3")], "Premium"))
    def test_sing_image_version_from_amlt_sing_prefix(self, mock_resolve):
        r = JobSpec(name="j", service="sing", image="amlt-sing/acpt-torch2.7.1-py3.10-cuda12.6-ubuntu22.04", sku="1xC1", backend_spec=AmlOpts(compute="vc1", vc_subscription_id="s", vc_resource_group="r"))
        res = _build_resources(r, "", None, None)
        aisc = res["properties"]["AISuperComputer"]
        assert aisc["imageVersion"] == "acpt-torch2.7.1-py3.10-cuda12.6-ubuntu22.04"

    @patch("azure_jobs.server.submit.azureml.sku_match.match_instance_type", return_value=MatchedInstances([_info("D2_v3")], "Premium"))
    def test_sing_image_version_empty_for_non_sing_image(self, mock_resolve):
        r = JobSpec(name="j", service="sing", image="pytorch:2.0", sku="1xC1", backend_spec=AmlOpts(compute="vc1", vc_subscription_id="s", vc_resource_group="r"))
        res = _build_resources(r, "", None, None)
        aisc = res["properties"]["AISuperComputer"]
        assert aisc["imageVersion"] == ""

    @patch(
        "azure_jobs.server.submit.azureml.sku_match.match_instance_type",
        side_effect=__import__(
            "azure_jobs.shared.errors", fromlist=["SkuResolveError"]
        ).SkuResolveError("no match"),
    )
    def test_sing_no_match_raises(self, mock_resolve):
        """match_instance_type raising propagates out of _build_resources."""
        import pytest

        from azure_jobs.shared.errors import SkuResolveError

        r = JobSpec(name="j", service="sing", sku="2xC1", backend_spec=AmlOpts(compute="vc1", vc_subscription_id="s", vc_resource_group="r"))
        with pytest.raises(SkuResolveError, match="no match"):
            _build_resources(r, "", None, None)


class TestBuildRequestSingularity:
    def test_sing_config_populates_vc_fields(self):
        conf = {
            "target": {
                "name": "msrresrchvc",
                "service": "sing",
                "workspace_name": "FastAML",
                "subscription_id": "vc-sub",
                "resource_group": "vc-rg",
            },
            "environment": {"image": "img"},
            "jobs": [{"sku": "2xC1"}],
        }
        ws = AJWorkspace(subscription_id="ws-sub", resource_group="ws-rg")
        r = _make_request(conf, name="j", workspace=ws)
        assert r.service == "sing"
        assert r.backend_spec.vc_subscription_id == "vc-sub"
        assert r.backend_spec.vc_resource_group == "vc-rg"
        assert r.sku == "2xC1"

    def test_aml_config_no_sku_internal_key(self):
        conf = {
            "target": {"name": "c1", "service": "aml"},
            "environment": {"image": "img"},
            "jobs": [{"sku": "G1"}],
        }
        ws = AJWorkspace(subscription_id="s", resource_group="r", workspace_name="w")
        r = _make_request(conf, name="j", workspace=ws)
        assert "_sku_raw" not in r.env_vars


class TestBuildIdentity:
    def test_sing_returns_none(self):
        r = JobSpec(name="j", service="sing", backend_spec=AmlOpts(identity="managed"))
        assert _build_identity(r) is None

    def test_aml_managed(self):
        r = JobSpec(name="j", service="aml", backend_spec=AmlOpts(identity="managed"))
        result = _build_identity(r)
        assert result is not None
        assert result["identityType"] == "Managed"

    def test_aml_user(self):
        r = JobSpec(name="j", service="aml", backend_spec=AmlOpts(identity="user"))
        result = _build_identity(r)
        assert result is not None
        assert result["identityType"] == "UserIdentity"


class TestBuildEnvironment:
    def test_sing_curated_image_uses_dummy(self):
        """amlt-sing/ images should register with dummy MCR image."""
        r = JobSpec(name="j", service="sing", image="amlt-sing/acpt-torch2.7.1-py3.10-cuda12.6-ubuntu22.04")
        client = MagicMock()
        # Simulate no cached environment
        client.env.get.return_value = None
        client.env.create_or_update.return_value = SimpleNamespace(id="env-arm-id")
        env_id = _build_environment(r, client)
        assert env_id == "env-arm-id"
        # Check that the dummy image was passed
        call_args = client.env.create_or_update.call_args
        assert call_args.args[2] == _SING_DUMMY_IMAGE  # image arg

    def test_regular_image_unchanged(self):
        """Non-sing images should be used as-is."""
        r = JobSpec(name="j", service="aml", image="pytorch:2.0")
        client = MagicMock()
        client.env.get.return_value = None
        client.env.create_or_update.return_value = SimpleNamespace(id="env-id")
        env_id = _build_environment(r, client)
        assert env_id == "env-id"
        call_args = client.env.create_or_update.call_args
        assert call_args.args[2] == "pytorch:2.0"

    def test_registry_prepended(self):
        r = JobSpec(name="j", service="aml", image="pytorch:2.0", image_registry="docker.io")
        client = MagicMock()
        client.env.get.return_value = None
        client.env.create_or_update.return_value = SimpleNamespace(id="env-id")
        _build_environment(r, client)
        call_args = client.env.create_or_update.call_args
        assert call_args.args[2] == "docker.io/pytorch:2.0"


class TestResolveSingIdentity:
    def test_non_sing_returns_none(self):
        r = JobSpec(name="j", service="aml")
        assert _resolve_sing_identity(r, MagicMock()) is None

    def test_no_uai_env_returns_none(self):
        r = JobSpec(name="j", service="sing", env_vars={})
        assert _resolve_sing_identity(r, MagicMock()) is None

    def test_matches_workspace_uai(self):
        r = JobSpec(name="j", service="sing", env_vars={
                "_AZUREML_SINGULARITY_JOB_UAI": "/subs/1/rg/Identity/providers/ManagedIdentity/uai/RL"
            }, backend_spec=AmlOpts(workspace_name="ws"))
        client = MagicMock()
        client.info.return_value = {
            "identity": {
                "userAssignedIdentities": {
                    "/subs/1/rg/Identity/providers/ManagedIdentity/uai/RL": {
                        "clientId": "abc-123"
                    },
                }
            }
        }
        assert _resolve_sing_identity(r, client) == "abc-123"

    def test_case_insensitive_match(self):
        r = JobSpec(name="j", service="sing", env_vars={"_AZUREML_SINGULARITY_JOB_UAI": "/SUBS/1/RG/IDENTITY"}, backend_spec=AmlOpts(workspace_name="ws"))
        client = MagicMock()
        client.info.return_value = {
            "identity": {
                "userAssignedIdentities": {
                    "/subs/1/rg/identity": {"clientId": "found-it"},
                }
            }
        }
        assert _resolve_sing_identity(r, client) == "found-it"

    def test_no_match_raises_config_error(self):
        from azure_jobs.shared.errors import ConfigError

        r = JobSpec(name="j", service="sing", env_vars={"_AZUREML_SINGULARITY_JOB_UAI": "/subs/other/uai/missing"}, backend_spec=AmlOpts(workspace_name="ws"))
        client = MagicMock()
        client.info.return_value = {
            "identity": {
                "userAssignedIdentities": {
                    "/subs/1/rg/Identity/providers/ManagedIdentity/uai/RL": {
                        "clientId": "cid"
                    },
                }
            }
        }
        with pytest.raises(ConfigError, match="does not have the user-assigned identity 'missing'"):
            _resolve_sing_identity(r, client)

    def test_no_uais_attached_raises_config_error(self):
        from azure_jobs.shared.errors import ConfigError

        r = JobSpec(name="j", service="sing", env_vars={"_AZUREML_SINGULARITY_JOB_UAI": "/subs/1/uai/missing"}, backend_spec=AmlOpts(workspace_name="ws"))
        client = MagicMock()
        client.info.return_value = {"identity": {}}
        with pytest.raises(ConfigError, match=r"Available UAIs: \(none\)"):
            _resolve_sing_identity(r, client)


class TestBuildStorageMounts:
    def test_empty_storage_returns_empty(self):
        r = JobSpec(name="j")
        outputs, poc, env = _build_storage_mounts(r, MagicMock())
        assert outputs == {}
        assert poc == {}
        assert env == {}

    def test_creates_datastore_and_output(self):
        r = JobSpec(name="j", storage={
                "fast_shared": StorageMount(
                    storage_account_name="fastaml123",
                    container_name="shared",
                    mount_dir="/mnt/fast_shared",
                ),
            }, backend_spec=AmlOpts(subscription_id="sub1", resource_group="rg1", workspace_name="ws1"))
        client = MagicMock()
        client.ds.get.return_value = None  # not found
        outputs, poc, env = _build_storage_mounts(r, client)

        # Datastore should have been created with deterministic hash-based name
        client.ds.get_or_create.assert_called_once()
        call_kwargs = client.ds.get_or_create.call_args
        from azure_jobs.server.submit.azureml.storage import _datastore_name

        expected_ds = _datastore_name(
            "fastaml123", "shared", "fast_shared", "/mnt/fast_shared"
        )
        assert call_kwargs.kwargs["name"] == expected_ds
        assert expected_ds.startswith("ds_")
        assert call_kwargs.kwargs["account_name"] == "fastaml123"

        # Output dict created
        assert "fast_shared" in outputs
        assert f"/datastores/{expected_ds}/" in outputs["fast_shared"]["uri"]

        # PathOnCompute property set
        assert poc["AZURE_ML_OUTPUT_PathOnCompute_fast_shared"] == "/mnt/fast_shared/"

        # DATAREFERENCE env var set
        assert env["AZUREML_DATAREFERENCE_fast_shared"] == "/mnt/fast_shared"

    def test_reuses_existing_datastore(self):
        r = JobSpec(name="j", storage={
                "data": StorageMount(
                    storage_account_name="acct",
                    container_name="container",
                    mount_dir="/mnt/data",
                ),
            }, backend_spec=AmlOpts(subscription_id="s", resource_group="r", workspace_name="w"))
        client = MagicMock()
        client.ds.get.return_value = {
            "name": "ds_deadbeef"
        }  # already exists
        outputs, poc, env = _build_storage_mounts(r, client)

        # get_or_create_datastore is called (it handles get/create internally)
        client.ds.get_or_create.assert_called_once()
        assert "data" in outputs


class TestInternalEnvKeys:
    def test_no_internal_env_keys_leaked(self):
        """All keys in env_vars should be passed through to the job verbatim."""
        from azure_jobs.server.submit.azureml.entry import _build_env_vars

        r = JobSpec(name="j", env_vars={"FOO": "bar"}, backend_spec=AmlOpts(shm_size=""))
        assert _build_env_vars(r, {}) == {"FOO": "bar"}
