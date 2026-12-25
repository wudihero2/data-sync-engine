#!/usr/bin/env python3
"""Build Tier 1 once per platform, then execute Cargo-discovered binaries serially."""
import fnmatch
import json
import os
from pathlib import Path
import subprocess
import shlex
import tempfile
import sys
import time

ROOT = Path(__file__).resolve().parent.parent
HOST = {}
for package in ["coord-pg", "state-pg", "state-s3", "state-doris",
                "purge-doris", "server", "sink-doris"]:
    HOST["dse-" + package] = [
        p.stem for p in sorted((ROOT / "crates" / ("dse-" + package) / "tests").glob("*.rs"))
        if 'feature = "it"' in p.read_text()
    ]
HOST["dse-worker"] = ["storage_matrix"]
LINUX = {
    "dse-" + p: [t.stem for t in sorted((ROOT / "crates" / ("dse-" + p) / "tests").glob("*.rs"))]
    for p in ["source-oracle", "dq", "reconcile", "bench"]
}
LINUX.update({
    "dse-worker": ["dq_e2e_it", "pipeline_cdc_it", "purge_e2e_it", "scheduler", "worker_pg_it"],
    "dse-pipeline": ["distributed", "e2e_it", "time_capture_it"],
    "dse-systest": ["chaos_it", "scale_out_it", "operator_flow_it"],
})
TARGET = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target"))
def index_path(platform):
    return TARGET / f"tier1-{platform}-artifacts.json"


def container_command(command):
    folder = ROOT / "target"
    folder.mkdir(exist_ok=True)
    file = tempfile.NamedTemporaryFile(mode="w", suffix=".sh", prefix="tier1-", dir=folder, delete=False)
    file.write("#!/bin/bash\n" + shlex.join(command) + "\n")
    file.close()
    env = dict(os.environ, DSE_IT_COMMAND_FILE="/src/target/" + Path(file.name).name)
    return file.name, env



def build_linux_bins(packages):
    # Build the real processes once, before any test opens a live store.
    cmd = ["cargo", "build", "--features", "it", "-j1"]
    for p in packages:
        cmd += ["-p", p]
    for name in ["dse-server", "dse-worker", "dse"]:
        cmd += ["--bin", name]
    file, env = container_command(cmd)
    try:
        subprocess.run(["dev/it/run-oracle-it.sh", "dse-worker"], cwd=ROOT, env=env, check=True)
    finally:
        Path(file).unlink()


def prepare(platform):
    plan = HOST if platform == "host" else LINUX
    args = ["cargo", "test", "--features", "it", "--no-run", "-j1" if platform == "linux" else "-j2", "--message-format=json"]
    for package in plan:
        args += ["-p", package]
    for target in sorted({t for ts in plan.values() for t in ts}):
        args += ["--test", target]
    start = time.monotonic()
    command_file = None
    env = None
    command = args
    if platform == "linux":
        command_file, env = container_command(args)
        command = ["dev/it/run-oracle-it.sh", "dse-worker"]
    proc = subprocess.Popen(command, cwd=ROOT, env=env, stdout=subprocess.PIPE, text=True)
    artifacts = []
    for line in proc.stdout:
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            print(line, end="", file=sys.stderr)
            continue
        if event.get("reason") == "compiler-message":
            print(event["message"].get("rendered", ""), end="", file=sys.stderr)
        if event.get("reason") == "compiler-artifact" and event.get("executable"):
            path = Path(event["target"]["src_path"])
            package = path.parent.parent.name
            if event["target"]["name"] in plan.get(package, []):
                artifacts.append({"package": package, "target": event["target"]["name"],
                                  "path": event["executable"]})
    result = proc.wait()
    if command_file:
        Path(command_file).unlink()
    if result:
        raise SystemExit(result)
    expected = {(p, t) for p, ts in plan.items() for t in ts}
    assert {(a["package"], a["target"]) for a in artifacts} == expected
    if platform == "linux":
        build_linux_bins(list(plan) + ["dse-server", "dse-cli"])
    index_path(platform).parent.mkdir(parents=True, exist_ok=True)
    index_path(platform).write_text(json.dumps({"platform": platform, "artifacts": artifacts}))
    print(f"Tier1 build platform={platform} seconds={time.monotonic()-start:.3f}", flush=True)


def prepare_bins(platform):
    if platform != "linux":
        raise SystemExit("prepare-bins only supports linux")
    start = time.monotonic()
    build_linux_bins(["dse-systest", "dse-server", "dse-worker", "dse-cli"])
    print(f"Tier1 bins platform={platform} seconds={time.monotonic()-start:.3f}", flush=True)


def execute(platform, args, shell=False):
    # Preserve the selectors and libtest options of the existing it.sh invocations.
    packages, patterns = [], []
    if "--" in args:
        at = args.index("--")
        flags, options = args[:at], args[at + 1:]
    else:
        flags, options = args, []
    no_run = "--no-run" in flags
    i = 0
    while i < len(flags):
        if flags[i] in ("-p", "--package", "--test", "--features"):
            key, value = flags[i:i+2]
            if key in ("-p", "--package"):
                packages.append(value)
            elif key == "--test":
                patterns.append(value)
            i += 2
        else:
            i += 1
    index = json.loads(index_path(platform).read_text())
    assert index["platform"] == platform
    chosen = [a for a in index["artifacts"] if a["package"] in packages
              and any(fnmatch.fnmatchcase(a["target"], p) for p in patterns)]
    if not chosen:
        raise SystemExit("No prebuilt integration targets matched")
    if shell:
        print("set +e\nfailed=0")
    failed = False
    for artifact in chosen:
        path = Path(artifact["path"])
        if not shell and (not path.is_file() or path.stat().st_size == 0):
            raise SystemExit(f"Missing prebuilt target {path}")
        if shell:
            if not no_run:
                print("start=$SECONDS")
                print(shlex.join([str(path), *options]))
                print('code=$?; [ "$code" = 0 ] || failed=1')
                print("echo " + shlex.quote(f"Tier1 test {artifact['package']}/{artifact['target']}") +
                      ' seconds=$((SECONDS-start)) exit=$code')
            continue
        if not no_run:
            start = time.monotonic()
            result = subprocess.run([str(path), *options], cwd=ROOT)
            print(f"Tier1 test {artifact['package']}/{artifact['target']} "
                  f"seconds={time.monotonic()-start:.3f} exit={result.returncode}", flush=True)
            failed |= result.returncode != 0
    if shell:
        print('exit "$failed"')
    return int(failed)


if __name__ == "__main__":
    action, platform, *args = sys.argv[1:]
    if action == "prepare":
        prepare(platform)
    elif action == "prepare-bins":
        prepare_bins(platform)
    elif action == "shell":
        raise SystemExit(execute(platform, args, shell=True))
    elif action == "test":
        raise SystemExit(execute(platform, args))
    else:
        raise SystemExit("Expected prepare, prepare-bins, shell or test")
