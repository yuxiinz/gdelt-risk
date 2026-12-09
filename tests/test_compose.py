"""Check the ports and initialization dependencies of the Compose entry points."""

import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("preset", ["atlas", "live", "red-sea", None])
def test_compose_published_ports(preset):
    if not shutil.which("docker") or subprocess.run(
        ["docker", "compose", "version"], capture_output=True
    ).returncode:
        pytest.skip("Docker Compose is required")

    env = {key: value for key, value in os.environ.items() if not key.startswith(("COMPOSE_", "RISK_"))}
    command = ["docker", "compose", "--env-file", ".env.example"]
    if preset:
        command += ["--env-file", f"compose/{preset}.env"]
    else:
        command += ["--profile", "local-mongo"]
    result = subprocess.run(
        command + ["config", "--format", "json"],
        cwd=ROOT, env=env, check=True, capture_output=True, text=True,
    )
    services = json.loads(result.stdout)["services"]
    published_ports = {
        name: [port["published"] for port in service["ports"]]
        for name, service in services.items()
        if service.get("ports")
    }
    if preset:
        assert published_ports == {"web": ["8000"]}
        assert ("mongo" in services) == (preset != "atlas")
        for name in ("producer", "scorer", "web"):
            assert services[name]["depends_on"]["init-local"]["condition"] == "service_completed_successfully"
    else:
        assert published_ports == {"kafka": ["9092"], "redis": ["6379"], "mongo": ["27017"]}
