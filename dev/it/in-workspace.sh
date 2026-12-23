#!/usr/bin/env bash
# Runs inside the integration container. The host worktree is bind-mounted at /host-src; /src
# is the `workspace` subdirectory of the dse-it-target volume (dev/it/docker-run.sh). Mirror
# /host-src into /src by content, then run the command in /src.
#
# Why: every worktree used to be bind-mounted as /src and built against the shared target
# directory. Cargo decides freshness by mtime, so after building worktree A it treated worktree
# B's older files at the same paths as up to date and reused stale crates. Here a file is
# copied only when its content differs, so its mtime is "now" and cargo rebuilds exactly the
# changed crates, whichever worktree or branch the run comes from. Unchanged files keep their
# mtime, so a rerun from the same tree rebuilds nothing. The build path stays /src, so the
# existing cache and CARGO_MANIFEST_DIR paths are unchanged. See docs/testing.md
# "Container build cache".
#
# Usage: dev/it/in-workspace.sh <command> [args...]
set -euo pipefail
src=/host-src
dst=/src
started=$SECONDS
[[ -d $src && -d $dst ]] || { echo "[in-workspace] needs $src and $dst mounts" >&2; exit 2; }
# Excluded: build outputs, VCS, the repo-local cargo home, and the host<->container exchange
# directories of scripts/systest.sh (they are used via /host-src directly).
walk() { # dir find-args...
    local dir=$1
    shift
    (cd "$dir" && find . \( -path ./target -o -path ./.git -o -path ./.cargo-home \
        -o -path './.tc-soak-chaos-*' -o -path './.scale-tmp-*' \) -prune -o "$@")
}
# One batched pass per tree (no per-file processes: forks are slow in the VM).
sums() { (cd "$1" && walk . -type f -print0 | LC_ALL=C sort -z | xargs -0 -r sha256sum); }
links() { walk "$1" -type l -printf '%p\t%l\n' | LC_ALL=C sort; }
w=/tmp/in-workspace
mkdir -p "$w"
# The host side (dev/it/docker-run.sh) hashes the worktree natively and passes the manifest;
# reading the worktree through 9p costs tens of seconds. Without one, hash it here.
if [[ -n ${DSE_IT_HOST_MANIFEST:-} && -f $DSE_IT_HOST_MANIFEST.sum && -f $DSE_IT_HOST_MANIFEST.lnk ]]; then
    LC_ALL=C sort "$DSE_IT_HOST_MANIFEST.sum" >"$w/src.sum"
    LC_ALL=C sort "$DSE_IT_HOST_MANIFEST.lnk" >"$w/src.lnk"
else
    sums "$src" | LC_ALL=C sort >"$w/src.sum"
    links "$src" >"$w/src.lnk"
fi
sums "$dst" | LC_ALL=C sort >"$w/dst.sum"
links "$dst" >"$w/dst.lnk"
paths() { cut -c67- "$1" | LC_ALL=C sort; }
lpaths() { cut -f1 "$1" | LC_ALL=C sort; }
# Gone from the source (files or links): remove.
LC_ALL=C comm -13 <(cat <(paths "$w/src.sum") <(lpaths "$w/src.lnk") | LC_ALL=C sort) \
    <(cat <(paths "$w/dst.sum") <(lpaths "$w/dst.lnk") | LC_ALL=C sort) >"$w/removed"
(cd "$dst" && xargs -d '\n' -r rm -rf -- <"$w/removed")
# New or different content: replace. Plain cp gives the copy the current mtime, which is what
# makes cargo rebuild; unchanged files are not touched.
LC_ALL=C comm -23 "$w/src.sum" "$w/dst.sum" | cut -c67- >"$w/changed"
(cd "$dst" && xargs -d '\n' -r rm -rf -- <"$w/changed")
(cd "$src" && xargs -d '\n' -r cp --parents -t "$dst" -- <"$w/changed")
# Symlinks (for example dev/.env): recreate when the target text differs.
LC_ALL=C comm -23 "$w/src.lnk" "$w/dst.lnk" >"$w/links"
while IFS=$'\t' read -r p l; do
    mkdir -p "$dst/$(dirname "$p")"
    rm -rf "${dst:?}/$p"
    ln -s "$l" "$dst/$p"
done <"$w/links"
copied=$(($(wc -l <"$w/changed") + $(wc -l <"$w/links")))
removed=$(wc -l <"$w/removed")
find "$dst" -mindepth 1 -type d -empty -not -path "$dst/target" -delete
# /src/target is the host worktree's target/: per-run command files (DSE_IT_COMMAND_FILE) and
# files tests write under <workspace>/target (chaos logs) stay on the host, as before.
# Cargo itself builds into CARGO_TARGET_DIR (/tmp/dse-it-target), not here.
mkdir -p "$src/target"
if [[ ! -L $dst/target ]]; then
    rm -rf "$dst/target"
    ln -s "$src/target" "$dst/target"
fi
# The cache must reflect /src. A build that bypassed this script (an older checkout of the
# scripts, or a run killed mid-way) leaves fingerprints newer than the stamp written after the
# last completed command; then mark every mirrored file changed, so cargo rebuilds all
# workspace crates once. Registry dependencies are unaffected.
target=${CARGO_TARGET_DIR:-/tmp/dse-it-target}
stamp=$target/.in-workspace-stamp
foreign=
if [[ ! -f $stamp ]]; then
    foreign=1
else
    for fp in "$target"/*/.fingerprint; do
        if [[ -d $fp && -n $(find "$fp" -maxdepth 2 -newer "$stamp" -print -quit) ]]; then
            foreign=1
            break
        fi
    done
fi
if [[ -n $foreign ]]; then
    find "$dst" -path "$dst/target" -prune -o -type f -exec touch {} +
    echo "[in-workspace] cache was built outside this script: rebuilding workspace crates" >&2
fi
echo "[in-workspace] $src -> $dst: $copied changed, $removed removed, $((SECONDS - started)) s" >&2
cd "$dst"
code=0
"$@" || code=$?
touch "$stamp"
exit "$code"
