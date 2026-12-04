"""Synthetic Kubernetes connection data for offline tests."""

from azure_jobs.client.k8s_manager import K8sProfile

TEST_PROFILE = K8sProfile(
    name="example-cluster",
    cluster="example-cluster",
    server="https://k8s.example.invalid",
    context="oidc@example-cluster",
    namespace="team-a",
    user="oidc-example-cluster",
    issuer_url="https://auth.example.invalid",
    client_id="test-client-id",
)

LOGIN_ARGS = [
    "--cluster", TEST_PROFILE.cluster,
    "--server", TEST_PROFILE.server,
    "--issuer-url", TEST_PROFILE.issuer_url,
    "--client-id", TEST_PROFILE.client_id,
]
