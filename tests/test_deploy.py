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


@pytest.mark.parametrize("name", ["launch-listener", "launch-mcp", "check-stale", "skip-gap"])
def test_launchers_parse_and_point_at_stable_install(name):
    path = DEPLOY / "bin" / name
    subprocess.run(["/bin/sh", "-n", str(path)], check=True)
    text = path.read_text()
    assert "$home_dir/current/venv/bin/" in text and "workspaces" not in text
    if name != "check-stale":
        assert "export OANDA_ENV=practice" in text and "unset OANDA_ALLOW_LIVE" in text
    if name == "skip-gap":
        assert "export OANDA_TRADING_DISABLED=1" in text
        assert "OANDA_LISTENER_DB" in text
        assert 'oanda-listener" skip-gap "$@"' in text
    if name == "launch-mcp":
        assert "OANDA_AUTONOMY" in text
        assert "OANDA_ACTION_JOURNAL_PATH" in text


def test_guardrails_example_exists_and_keeps_v3_limits_off_by_default():
    text = (DEPLOY / "guardrails.env.example").read_text()
    assert "MAX_TOTAL_OPEN_RISK=" in text
    assert "MAX_TOTAL_OPEN_RISK_PCT_NAV=" in text
    assert "OANDA_AUTONOMY" in text
    # Every optional cap must ship unset/empty by default.
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("MAX_TOTAL_OPEN_RISK="):
            assert stripped == "MAX_TOTAL_OPEN_RISK="
        if stripped.startswith("MAX_TOTAL_OPEN_RISK_PCT_NAV="):
            assert stripped == "MAX_TOTAL_OPEN_RISK_PCT_NAV="
        assert not stripped.startswith("OANDA_AUTONOMY=protective")


def test_install_includes_skip_gap_and_refuses_symlink(tmp_path):
    if not shutil.which("git"):
        pytest.skip("git unavailable")
    script = (DEPLOY / "install.sh").read_text()
    assert '"$home_dir/bin/skip-gap"' in script.split('refuse "$target is a symlink')[0]
    assert "skip-gap" in script.split("for launcher in ")[1].splitlines()[0]

    repo = DEPLOY.parent
    sha = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    home = tmp_path / "home"
    bin_dir = home / ".local" / "share" / "oanda-mcp" / "bin"
    bin_dir.mkdir(parents=True)
    (bin_dir / "skip-gap").symlink_to(tmp_path / "outside")
    result = subprocess.run(
        ["/bin/sh", str(DEPLOY / "install.sh"), sha],
        capture_output=True,
        text=True,
        env={
            "HOME": str(home),
            "PATH": "/usr/bin:/bin",
            "OANDA_MCP_INSTALL_DRY_RUN": "1",
        },
    )
    assert result.returncode == 64, result.stdout + result.stderr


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
