#!/usr/bin/env bash
# Create local venv inside dev/tools/workload/.venv and install python-oracledb (thin mode).
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV_DIR="${DIR}/.venv"

if [[ ! -d "${VENV_DIR}" ]]; then
    echo "[workload] Creating venv at ${VENV_DIR}..."
    python3 -m venv "${VENV_DIR}"
fi

echo "[workload] Installing dependencies into ${VENV_DIR}..."
"${VENV_DIR}/bin/pip" install --upgrade pip >/dev/null
"${VENV_DIR}/bin/pip" install -r "${DIR}/requirements.txt"

echo "[workload] Verifying python-oracledb thin mode..."
"${VENV_DIR}/bin/python" -c "import oracledb; assert oracledb.is_thin_mode(); print('oracledb', oracledb.__version__, 'thin_mode=True')"
