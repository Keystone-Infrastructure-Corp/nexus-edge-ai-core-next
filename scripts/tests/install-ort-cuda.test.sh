#!/usr/bin/env bash
# _install_ort_cuda fails soft (warns, returns 0, engine falls back to CPU),
# so nothing else notices when it stops staging the CUDA runtime. Runs the
# real function against a fake NuGet package, with the network, the GPU
# probes and systemd stubbed.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../lib/install-common.sh
source "$here/../lib/install-common.sh"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

command -v sha256sum >/dev/null 2>&1 || sha256sum() { shasum -a 256 "$@"; }
_nvidia_driver_live() { return 0; }
_nvidia_cuda_lib_dir() { echo /usr/local/cuda/lib64; }
_ort_cuda_check_deps() { :; }
_ort_cuda_write_dropin() { echo "$1" > "$work/dropin"; }
# curl -fsSL <url> -o <dest>: serve $PACKAGE and record the URL.
curl() { echo "$2" > "$work/url"; cp "$PACKAGE" "$4"; }

python3 - "$work/ok.nupkg" <<'PY'
import sys, zipfile
with zipfile.ZipFile(sys.argv[1], "w") as z:
    for name in ("libonnxruntime.so", "libonnxruntime_providers_shared.so",
                 "libonnxruntime_providers_cuda.so", "libonnxruntime_providers_tensorrt.so"):
        z.writestr("runtimes/linux-x64/native/" + name, name)
    z.writestr("LICENSE", "x")
PY
echo "not a zip" > "$work/bad.nupkg"
digest() { sha256sum "$1" | awk '{print $1}'; }

fail() { echo "FAIL: $*" >&2; exit 1; }
staged() { [[ -e "$1/libonnxruntime.so" ]]; }

# 1. A package with the expected digest is staged, without TensorRT.
export NEXUS_ORT_CUDA_DIR="$work/vendor"
PACKAGE="$work/ok.nupkg" NEXUS_ORT_CUDA_SHA256="$(digest "$work/ok.nupkg")" _install_ort_cuda
staged "$work/vendor" || fail "valid package was not staged"
[[ -e "$work/vendor/libonnxruntime_providers_cuda.so" ]] || fail "CUDA provider missing"
[[ ! -e "$work/vendor/libonnxruntime_providers_tensorrt.so" ]] || fail "TensorRT provider staged"
[[ "$(cat "$work/vendor/.nexus-ort-cuda-version")" == "1.24.1" ]] || fail "version marker"
[[ "$(cat "$work/dropin")" == "$work/vendor" ]] || fail "drop-in not written"
grep -q "api.nuget.org/.*/microsoft.ml.onnxruntime.gpu.linux.1.24.1.nupkg" "$work/url" \
    || fail "unexpected URL $(cat "$work/url")"

# 2. A second run does not download again.
rm "$work/url"
PACKAGE="$work/ok.nupkg" _install_ort_cuda
[[ ! -e "$work/url" ]] || fail "re-run downloaded again"

# 3. The pinned digest rejects any other package: nothing is staged.
export NEXUS_ORT_CUDA_DIR="$work/vendor-mismatch"
PACKAGE="$work/ok.nupkg" _install_ort_cuda
! staged "$work/vendor-mismatch" || fail "package with the wrong digest was staged"

# 4. A package that is not a zip is not staged, and the function still returns 0.
export NEXUS_ORT_CUDA_DIR="$work/vendor-badzip"
PACKAGE="$work/bad.nupkg" NEXUS_ORT_CUDA_SHA256="$(digest "$work/bad.nupkg")" _install_ort_cuda
! staged "$work/vendor-badzip" || fail "unreadable package was staged"

echo "install-ort-cuda: ok"
