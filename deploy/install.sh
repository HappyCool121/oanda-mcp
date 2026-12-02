#!/bin/sh
# Install oanda-mcp (MCP server + oanda-listener) from ONE pinned commit into a
# stable location that does not change when workspaces are edited or deleted.
#
#   deploy/install.sh <full-40-char-commit-sha>
#
# Layout (OANDA_MCP_HOME defaults to ~/.local/share/oanda-mcp):
#   $OANDA_MCP_HOME/releases/<sha>/src     exported source at that commit (git archive)
#   $OANDA_MCP_HOME/releases/<sha>/venv    its own virtualenv (non-editable install)
#   $OANDA_MCP_HOME/current -> releases/<sha>   switched only after a successful install
#   $OANDA_MCP_HOME/bin/                   launchers (launch-listener, launch-mcp, check-stale)
#   $OANDA_MCP_HOME/listener.sqlite3       listener state (created by the listener)
#
# OANDA_MCP_HOME must stay inside ~/.local/share/; uv/pip caches, config and any Python
# uv downloads stay inside it too. It never reads or writes credentials, never touches
# ~/.config/oanda-mcp, and never loads anything into launchd. Rollback: re-run with the previous sha (kept on disk).
set -eu

sha="${1:-}"
case "$sha" in
    *[!0-9a-f]*|"") echo "usage: $0 <full 40-character commit sha>" >&2; exit 64 ;;
esac
if [ "${#sha}" -ne 40 ]; then
    echo "Pin a full 40-character commit sha (got ${#sha} characters)." >&2
    exit 64
fi

repo="$(cd "$(dirname "$0")/.." && pwd)"
home_dir="${OANDA_MCP_HOME:-$HOME/.local/share/oanda-mcp}"
# Only install under ~/.local/share/: never a system path, a workspace, or ~/.config.
case "$home_dir" in
    *..*|*//*) echo "OANDA_MCP_HOME must be a plain path (no '..')." >&2; exit 64 ;;
    "$HOME"/.local/share/?*) ;;
    *) echo "OANDA_MCP_HOME must be inside $HOME/.local/share/ (got $home_dir)." >&2; exit 64 ;;
esac
release="$home_dir/releases/$sha"
# Keep package-tool caches, config and downloaded Pythons inside the install tree.
export UV_CACHE_DIR="$home_dir/cache/uv"
export UV_PYTHON_INSTALL_DIR="$home_dir/python"
export UV_NO_CONFIG=1
export PIP_CACHE_DIR="$home_dir/cache/pip"
export PIP_CONFIG_FILE=/dev/null
export PIP_DISABLE_PIP_VERSION_CHECK=1

git -C "$repo" cat-file -e "$sha^{commit}" 2>/dev/null || {
    echo "Commit $sha is not in $repo" >&2
    exit 65
}

umask 077
mkdir -p "$home_dir/releases" "$home_dir/bin"

if [ ! -x "$release/venv/bin/oanda-listener" ]; then
    rm -rf "$release"
    trap 'rm -rf "$release"' EXIT
    mkdir -p "$release/src"
    git -C "$repo" archive --format=tar "$sha" | tar -x -C "$release/src"
    [ -f "$release/src/pyproject.toml" ] || { echo "git archive failed" >&2; exit 66; }
    if command -v uv >/dev/null 2>&1; then
        uv venv --quiet --python 3.11 "$release/venv"
        VIRTUAL_ENV="$release/venv" uv pip install --quiet "$release/src"
    else
        python3 -m venv "$release/venv"
        "$release/venv/bin/pip" install --quiet "$release/src"
    fi
    # Smoke check: both entry points import; no network, no credentials.
    env -i HOME="$HOME" PATH=/usr/bin:/bin "$release/venv/bin/python" -c \
        "import oanda_mcp.server, oanda_mcp.realtime.cli"
    trap - EXIT
fi

for launcher in launch-listener launch-mcp check-stale; do
    install -m 0700 "$release/src/deploy/bin/$launcher" "$home_dir/bin/$launcher"
done

ln -sfn "releases/$sha" "$home_dir/current"
printf '%s\n' "$sha" > "$home_dir/INSTALLED_COMMIT"

echo "Installed oanda-mcp $sha"
echo "  listener: $home_dir/bin/launch-listener"
echo "  MCP:      $home_dir/bin/launch-mcp"
echo "  precheck: $home_dir/bin/check-stale"
echo "Nothing was loaded into launchd. See REPORT-realtime.md for go-live steps."
