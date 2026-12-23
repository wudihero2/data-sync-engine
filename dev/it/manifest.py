#!/usr/bin/env python3
"""Content manifest of a worktree for dev/it/in-workspace.sh, computed on the host.

Reading the worktree from inside the VM goes through 9p and costs tens of seconds; hashing it
natively takes well under a second. Writes two sorted files next to each other:
  <out>.sum   `sha256sum` format: "<hex>  ./<path>" for regular files
  <out>.lnk   "./<path>\t<link text>" for symlinks
The exclusions match in-workspace.sh.
"""
import hashlib
import os
import sys

root, out = sys.argv[1], sys.argv[2]
PRUNE_TOP = {"target", ".git", ".cargo-home"}
PRUNE_PREFIX = (".tc-soak-chaos-", ".scale-tmp-")
sums, links = [], []
for dirpath, dirnames, filenames in os.walk(root):
    rel_dir = os.path.relpath(dirpath, root)
    if rel_dir == ".":
        # Top-level names, files or directories (`.git` is a file in a linked worktree).
        keep = lambda n: n not in PRUNE_TOP and not n.startswith(PRUNE_PREFIX)
        dirnames[:] = [d for d in dirnames if keep(d)]
        filenames = [f for f in filenames if keep(f)]
    for name in dirnames + filenames:
        full = os.path.join(dirpath, name)
        rel = "./" + os.path.normpath(os.path.join(rel_dir, name))
        if os.path.islink(full):
            links.append(f"{rel}\t{os.readlink(full)}\n")
        elif name in filenames and os.path.isfile(full):
            with open(full, "rb") as f:
                sums.append(f"{hashlib.sha256(f.read()).hexdigest()}  {rel}\n")
    # os.walk does not descend into symlinked directories, which matches find -type l.
for path, lines in ((out + ".sum", sums), (out + ".lnk", links)):
    lines.sort(key=lambda l: l.encode())
    with open(path + ".tmp", "w") as f:
        f.writelines(lines)
    os.replace(path + ".tmp", path)
