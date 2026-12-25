#!/usr/bin/env bash
# Build a self-extracting offline bundle (air-gapped install), see docs/deploy.md section 1.4.
#
#   scripts/make-offline-bundle.sh [--ref REF] [--out DIR] [--no-vendor] [--with-images IMG[,IMG...]]
#
# Output: DIR/dse-bundle-<ref>.sh = extractor script + marker line + tar.gz payload.
# The payload holds: source at REF (git archive: tracked files only, no .git, target or dev/.env),
# vendored crates (cargo vendor, offline) with source/.cargo/config.toml, the packaged Helm chart,
# INSTALL.txt, MANIFEST.sha256 and, only with --with-images, `docker save` tars of the images you
# name (nothing is ever pulled). The sha256 of the payload is embedded in the extractor and
# printed here; the extractor verifies it before it unpacks anything.
set -euo pipefail

repo="${DSE_BUNDLE_REPO:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"  # override: tests
ref=HEAD out="$PWD/dist" vendor=yes images=""
usage() { sed -n '2,10p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; }
while [[ $# -gt 0 ]]; do
    case $1 in
        --ref) ref=${2:?--ref needs a value}; shift 2 ;;
        --out) out=${2:?--out needs a value}; shift 2 ;;
        --no-vendor) vendor=no; shift ;;
        --with-images) images=${2:?--with-images needs image names}; shift 2 ;;
        -h | --help) usage; exit 0 ;;
        *) echo "unknown argument: $1" >&2; usage >&2; exit 2 ;;
    esac
done

sha256() { if command -v sha256sum >/dev/null; then sha256sum "$1" | cut -d' ' -f1; else shasum -a 256 "$1" | cut -d' ' -f1; fi; }

git -C "$repo" rev-parse --verify --quiet "$ref^{commit}" >/dev/null || { echo "unknown git ref: $ref" >&2; exit 1; }
commit="$(git -C "$repo" rev-parse "$ref^{commit}")"
safe_ref="$(printf '%s' "$ref" | tr -c 'A-Za-z0-9._-' '-')"
name="dse-bundle-$safe_ref"
mkdir -p "$out"
out="$(cd "$out" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
root="$work/$name"
mkdir -p "$root/source" "$root/charts"

# 1. Source: tracked files at the ref only.
git -C "$repo" archive --format=tar "$ref" | tar -x -C "$root/source"

# 2. Vendored crates. Offline: uses the registry cache of CARGO_HOME (repo-local one if present).
if [[ $vendor == yes ]]; then
    if [[ -z ${CARGO_HOME:-} && -d $repo/.cargo-home ]]; then export CARGO_HOME="$repo/.cargo-home"; fi
    mkdir -p "$root/source/.cargo"
    (cd "$root/source" && cargo vendor --offline --locked vendor >"$root/source/.cargo/config.toml")
fi

# 3. Helm chart: packaged when helm exists, else the chart directory itself.
if command -v helm >/dev/null; then
    helm package "$root/source/deploy/helm/dse" -d "$root/charts" >/dev/null
else
    cp -R "$root/source/deploy/helm/dse" "$root/charts/dse"
fi

# 4. Images, only when asked for. Never pulls: the images must already exist locally.
if [[ -n $images ]]; then
    mkdir -p "$root/images"
    IFS=, read -r -a list <<<"$images"
    for img in "${list[@]}"; do
        docker image inspect "$img" >/dev/null 2>&1 || { echo "image not present locally (not pulling): $img" >&2; exit 1; }
        docker save "$img" -o "$root/images/$(printf '%s' "$img" | tr -c 'A-Za-z0-9._-' '_').tar"
    done
fi

cat >"$root/INSTALL.txt" <<TXT
DSE offline bundle
ref:    $ref
commit: $commit

Contents
  source/    repository at the commit above (tracked files only, no .git, no secrets)
  source/vendor, source/.cargo/config.toml   vendored crates (absent when built with --no-vendor)
  charts/    Helm chart (dse-<version>.tgz, or the chart directory when helm was not available)
  images/    docker save tars (only when the bundle was built with --with-images)
  MANIFEST.sha256   sha256 of every file in the bundle

Install
  1. Copy the images into your registry: docker load -i images/<file>.tar, retag and push.
     (Without images/, build them from source/ per docs/deploy.md section 1.2: source/ builds
     offline because .cargo/config.toml points at ./vendor; add --build-arg CARGO_OFFLINE=--offline.)
  2. Create the Kubernetes Secrets first (docs/deploy.md section 2). The bundle contains none.
  3. helm install dse charts/dse-*.tgz -n dse -f <your values.yaml>   (or charts/dse for a directory)
  Full steps: source/docs/deploy.md.

Nothing in this bundle runs by itself; the extractor only unpacks files.
TXT

# 5. Refuse to ship anything secret-looking.
bad="$(cd "$root" && find . \( -name .git -o -name target -o -name .env -o -name '.env.*' -o -name '*.pem' -o -name '*.key' -o -name 'id_rsa*' -o -name 'credentials*' \) ! -name '.env.example' ! -path './source/vendor/*' -print)"
if [[ -n $bad ]]; then echo "refusing to bundle secret-like files:" >&2; echo "$bad" >&2; exit 1; fi

if command -v sha256sum >/dev/null; then hasher=(sha256sum); else hasher=(shasum -a 256); fi
(cd "$root" && find . -type f ! -name MANIFEST.sha256 -print0 | LC_ALL=C sort -z | xargs -0 "${hasher[@]}" >MANIFEST.sha256)

payload="$work/payload.tgz"
tar -C "$work" -cf - "$name" | gzip -n >"$payload"
payload_sha="$(sha256 "$payload")"

bundle="$out/$name.sh"
# The extractor. __SHA__ and __NAME__ are filled in; the payload follows the marker line.
cat >"$bundle" <<'EXTRACTOR'
#!/bin/sh
# Self-extracting DSE offline bundle. Usage: sh BUNDLE.sh --target DIR [--verify-only]
# Verifies the embedded sha256 of the payload, refuses a non-empty target, and only unpacks files.
set -eu
EXPECTED_SHA256=__SHA__
NAME=__NAME__
target="" verify_only=no
while [ $# -gt 0 ]; do
    case $1 in
        --target) target=${2:?--target needs a directory}; shift 2 ;;
        --verify-only) verify_only=yes; shift ;;
        -h | --help) echo "usage: $0 --target DIR [--verify-only]"; exit 0 ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
done
[ -n "$target" ] || [ "$verify_only" = yes ] || { echo "usage: $0 --target DIR [--verify-only]" >&2; exit 2; }
if [ -n "$target" ] && [ -e "$target" ]; then
    { [ -d "$target" ] && [ -z "$(ls -A "$target")" ]; } || { echo "refusing: $target exists and is not an empty directory" >&2; exit 1; }
fi
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
line="$(awk '/^__DSE_PAYLOAD_BELOW__$/ { print NR + 1; exit }' "$0")"
tail -n +"$line" "$0" >"$tmp/payload.tgz"
if command -v sha256sum >/dev/null 2>&1; then actual="$(sha256sum "$tmp/payload.tgz" | cut -d' ' -f1)"; else actual="$(shasum -a 256 "$tmp/payload.tgz" | cut -d' ' -f1)"; fi
if [ "$actual" != "$EXPECTED_SHA256" ]; then
    echo "checksum mismatch: expected $EXPECTED_SHA256, got $actual; nothing extracted" >&2
    exit 1
fi
echo "payload sha256 ok: $actual"
[ "$verify_only" = no ] || exit 0
mkdir -p "$target"
tar -xzf "$tmp/payload.tgz" -C "$target" --strip-components=1
echo "extracted to $target; read $target/INSTALL.txt (nothing was executed)"
exit 0
__DSE_PAYLOAD_BELOW__
EXTRACTOR
# Fill the placeholders (portable: no sed -i).
tmpl="$work/extractor.sh"
sed -e "s/__SHA__/$payload_sha/" -e "s/__NAME__/$name/" "$bundle" >"$tmpl"
cat "$tmpl" "$payload" >"$bundle"
chmod 755 "$bundle"

echo "bundle:         $bundle"
echo "payload sha256: $payload_sha"
echo "file sha256:    $(sha256 "$bundle")"
echo "commit:         $commit"
