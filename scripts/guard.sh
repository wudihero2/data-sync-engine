# Source me: `source "$(dirname "$0")/guard.sh"; dse_guard_acquire "$PWD" 'message'`.
#
# Refuses to start while another real runner of THIS repository is active in ANY of its
# checkouts (main repo and every `git worktree`), because all worktrees share one set of live
# backends (Oracle, Doris, PG, MinIO in one Colima VM) and two concurrent live runs overload it, without matching processes
# that merely mention a runner in their command line (an agent's `zsh -c` wrapper, a waiter
# script with `scripts/it.sh --chunk x` as an argument) or cargo processes of other repos
# (rust-analyzer):
#   * a machine-wide lock dir `$DSE_IT_LOCK_DIR` (default `/tmp/dse-it-lock-<uid>`) holds the owner PID and its
#     start time; the owner counts only while that same process is alive, so a stale lock
#     (crashed runner, reused PID) is reclaimed and two live runners cannot overlap. The runner
#     itself or one of its ancestors holding the lock (matrix.sh -> it.sh) is not "busy".
#   * a `cargo`, `run-oracle-it.sh` or `scale_it` process counts only when its working directory
#     is inside a checkout of this repository, and never when it is one of our ancestors.

_dse_guard_ancestors() { # PIDs of this shell and all its ancestors
    local p=$$
    while [[ -n $p && $p -gt 1 ]]; do
        echo "$p"
        p=$(ps -o ppid= -p "$p" 2>/dev/null | tr -d ' ')
    done
}
_dse_guard_started() { ps -o lstart= -p "$1" 2>/dev/null | sed 's/^ *//'; }
_dse_guard_cwd() { lsof -a -d cwd -p "$1" -Fn 2>/dev/null | sed -n 's/^n//p' | head -1; }

# Absolute paths of every checkout of the repository at $1 (itself plus `git worktree list`).
_dse_guard_checkouts() {
    echo "$1"
    git -C "$1" worktree list --porcelain 2>/dev/null | sed -n 's/^worktree //p' | while read -r w; do
        (cd "$w" 2>/dev/null && pwd -P)
    done
}

# Prints the PID of a live process of this repo that is a build/live runner, if any.
_dse_guard_busy_process() {
    local repo=$1 ancestors cands pid cmd keep="" cwd roots
    roots=$(_dse_guard_checkouts "$repo" | sort -u)
    ancestors=$(_dse_guard_ancestors)
    cands=$(
        pgrep -x cargo 2>/dev/null
        pgrep -f 'run-oracle-it|scale_it' 2>/dev/null
    )
    for pid in $cands; do
        grep -qx "$pid" <<<"$ancestors" && continue
        cmd=$(ps -o command= -p "$pid" 2>/dev/null) || continue
        [[ -n $cmd ]] || continue
        case $(basename -- "$(awk '{print $1}' <<<"$cmd")") in
            cargo | scale_it*) ;;
            bash | sh | zsh)
                # A shell counts only when it is *running* the runner script (argument 1).
                [[ $(basename -- "$(awk '{print $2}' <<<"$cmd")") == run-oracle-it.sh ]] || continue ;;
            run-oracle-it.sh) ;;
            *) continue ;;
        esac
        keep+="${keep:+,}$pid"
    done
    [[ -n $keep ]] || return 1
    # One lsof call for all remaining candidates (it is slow); output is `p<pid>` then `n<cwd>`.
    lsof -a -d cwd -p "$keep" -Fpn 2>/dev/null | while read -r line; do
        case $line in
            p*) pid=${line#p} ;;
            n*) cwd=${line#n}
                while read -r root; do
                    if [[ $cwd == "$root" || $cwd == "$root"/* ]]; then echo "$pid"; break; fi
                done <<<"$roots" ;;
        esac
    done | head -1 | grep .
}

dse_guard_acquire() {
    local repo=$1 msg=${2:-Another build or live runner is active}
    local lock=${DSE_IT_LOCK_DIR:-/tmp/dse-it-lock-$(id -u)} owner started ancestors busy
    mkdir -p "$(dirname "$lock")"
    ancestors=$(_dse_guard_ancestors)
    local tries
    for tries in 1 2 3; do
        if mkdir "$lock" 2>/dev/null; then
            echo $$ >"$lock/pid"
            _dse_guard_started $$ >"$lock/started"
            # shellcheck disable=SC2064
            DSE_GUARD_LOCK=$lock
            return 0
        fi
        owner=$(cat "$lock/pid" 2>/dev/null || true)
        started=$(cat "$lock/started" 2>/dev/null || true)
        if [[ -n $owner ]] && grep -qx "$owner" <<<"$ancestors"; then
            return 0 # an ancestor of ours already holds the lock (e.g. matrix.sh -> it.sh)
        fi
        if [[ -n $owner ]] && kill -0 "$owner" 2>/dev/null \
            && [[ $(_dse_guard_started "$owner") == "$started" ]]; then
            echo "$msg (pid $owner)" >&2
            return 1
        fi
        # Stale (dead owner, reused PID, or a lock being created): reclaim and retry.
        [[ -z $owner && $tries -lt 3 ]] && sleep 0.2
        rm -rf "$lock"
    done
    echo "$msg (cannot take $lock)" >&2
    return 1
}

# Call after dse_guard_acquire succeeded; also checks real build processes of this repo.
dse_guard_check_processes() {
    [[ -z ${DSE_GUARD_LOCK_ONLY:-} ]] || return 0 # unit tests of the lock logic only
    local busy
    if busy=$(_dse_guard_busy_process "$1"); then
        echo "${2:-Another build or live runner is active} (pid $busy)" >&2
        return 1
    fi
}

dse_guard_release() {
    [[ -n ${DSE_GUARD_LOCK:-} && $(cat "$DSE_GUARD_LOCK/pid" 2>/dev/null) == "$$" ]] \
        && rm -rf "$DSE_GUARD_LOCK"
    DSE_GUARD_LOCK=
    return 0
}

# One call for runner scripts: take the lock, check processes, release the lock on any exit.
dse_guard() {
    local repo msg
    repo=$(cd "$1" && pwd -P)
    msg=${2:-Another build or live runner is active}
    dse_guard_acquire "$repo" "$msg" || exit 1
    if ! dse_guard_check_processes "$repo" "$msg"; then
        dse_guard_release
        exit 1
    fi
}
