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
#   $OANDA_MCP_HOME/bin/                   launchers (launch-listener, launch-mcp, check-stale, skip-gap)
#   $OANDA_MCP_HOME/listener.sqlite3       listener state (created by the listener)
#
# OANDA_MCP_HOME must resolve (symlinks followed) to ~/.local/share/oanda-mcp or a
# directory inside it; links in the write targets are refused. uv/pip caches, config and any Python
# uv downloads stay inside it too. It never reads or writes credentials, never touches
# ~/.config/oanda-mcp, and never loads anything into launchd.
# Rollback: re-run with the previous sha (kept on disk).
# OANDA_MCP_INSTALL_DRY_RUN=1 validates everything and prints the destination only.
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
base="$HOME/.local/share/oanda-mcp"
home_dir="${OANDA_MCP_HOME:-$base}"

refuse() { echo "install.sh: $*" >&2; exit 64; }

# Physical path of $1: the deepest existing ancestor resolved with `cd -P` (symlinks
# followed), plus the not-yet-existing remainder. Dangling links and files refuse.
physical() {
    p=$1
    rest=""
    while [ ! -d "$p" ]; do
        if [ -L "$p" ] || [ -e "$p" ]; then
            refuse "$p exists but is not a directory"
        fi
        rest="/$(basename "$p")$rest"
        p=$(dirname "$p")
    done
    printf '%s%s\n' "$(cd -P "$p" && pwd)" "$rest"
}

case "$home_dir" in
    /*) ;;
    *) refuse "OANDA_MCP_HOME must be an absolute path" ;;
esac
case "$home_dir" in
    *..*) refuse "OANDA_MCP_HOME must not contain '..'" ;;
esac
# The install tree itself must be a real directory, never a link to somewhere else.
[ -L "$base" ] && refuse "$base is a symlink; it must be a real directory"
root="$(physical "$HOME/.local/share")/oanda-mcp"
home_dir="$(physical "$home_dir")"
case "$home_dir" in
    "$root"|"$root"/*) ;;
    *) refuse "the install destination must be $base or inside it (resolved: $home_dir)" ;;
esac
release="$home_dir/releases/$sha"
# Every path this script writes through must not be a link planted inside the tree.
for target in "$home_dir" "$home_dir/releases" "$release" "$home_dir/bin" \
    "$home_dir/bin/launch-listener" "$home_dir/bin/launch-mcp" "$home_dir/bin/check-stale" \
    "$home_dir/bin/skip-gap" \
    "$home_dir/cache" "$home_dir/cache/uv" "$home_dir/cache/pip" "$home_dir/python" \
    "$home_dir/INSTALLED_COMMIT" "$home_dir/INSTALLED_COMMIT.tmp"; do
    if [ -L "$target" ]; then refuse "$target is a symlink; refusing to write through it"; fi
done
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

if [ "${OANDA_MCP_INSTALL_DRY_RUN:-0}" = "1" ]; then
    echo "Dry run: would install $sha into $home_dir"
    exit 0
fi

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

for launcher in launch-listener launch-mcp check-stale skip-gap; do
    install -m 0700 "$release/src/deploy/bin/$launcher" "$home_dir/bin/$launcher"
done

ln -sfn "releases/$sha" "$home_dir/current"
# Write through a fresh temp file and rename: a rename replaces a link, never follows it.
rm -f "$home_dir/INSTALLED_COMMIT.tmp"
printf '%s\n' "$sha" > "$home_dir/INSTALLED_COMMIT.tmp"
mv -f "$home_dir/INSTALLED_COMMIT.tmp" "$home_dir/INSTALLED_COMMIT"

echo "Installed oanda-mcp $sha"
echo "  listener: $home_dir/bin/launch-listener"
echo "  MCP:      $home_dir/bin/launch-mcp"
echo "  precheck: $home_dir/bin/check-stale"
echo "  skip-gap: $home_dir/bin/skip-gap"
echo "Nothing was loaded into launchd. See docs/DEPLOY.md for go-live steps."
