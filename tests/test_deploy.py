import plistlib
import shutil
import subprocess
from pathlib import Path

import pytest

DEPLOY = Path(__file__).resolve().parents[1] / "deploy"


def test_plist_template_is_valid_and_has_no_secrets():
    text = (DEPLOY / "launchd" / "com.orca.oanda-listener.plist.template").read_text()
    plist = plistlib.loads(text.replace("__HOME__", "/Users/example").encode())
    assert plist["KeepAlive"] is True and plist["RunAtLoad"] is True
    assert plist["StandardErrorPath"].startswith("/Users/example/Library/Logs/oanda-listener/")
    env = plist["EnvironmentVariables"]
    assert env["OANDA_ENV"] == "practice"
    assert env["ORCA_CLI_COMMAND"] == "/Applications/Orca.app/Contents/Resources/bin/orca"
    assert env["PATH"] == "/usr/bin:/bin"
    assert not any("TOKEN" in key or "ACCOUNT" in key for key in env)
    assert plist["ProgramArguments"][-1].endswith("/.local/share/oanda-mcp/bin/launch-listener")


@pytest.mark.parametrize("name", ["launch-listener", "launch-mcp", "check-stale"])
def test_launchers_parse_and_point_at_stable_install(name):
    path = DEPLOY / "bin" / name
    subprocess.run(["/bin/sh", "-n", str(path)], check=True)
    text = path.read_text()
    assert "$home_dir/current/venv/bin/" in text and "workspaces" not in text
    if name != "check-stale":
        assert "export OANDA_ENV=practice" in text and "unset OANDA_ALLOW_LIVE" in text


@pytest.mark.parametrize("arg", ["", "abc123", "g" * 40, "-rf"])
def test_install_requires_a_full_pinned_sha(arg, tmp_path):
    if not shutil.which("git"):
        pytest.skip("git unavailable")
    result = subprocess.run(
        ["/bin/sh", str(DEPLOY / "install.sh"), arg],
        capture_output=True,
        text=True,
        env={"HOME": str(tmp_path), "PATH": "/usr/bin:/bin", "OANDA_MCP_HOME": str(tmp_path)},
    )
    assert result.returncode == 64
    assert not (tmp_path / "releases").exists()
