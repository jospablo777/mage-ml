#!/usr/bin/env bash
# Installs the wheels of ColumnAtlas and the mage command that this run's native job built
# into PYTHON's environment. uv sync compiled them in every job otherwise: ten minutes of
# each job's setup (CI1). The jobs sync with --no-install-package for both.
#
#   scripts/ci/install_native_wheels.sh PYTHON
set -euo pipefail
python=$1
folder="$RUNNER_TEMP/native-wheels"
"$(dirname "$0")/wait_for_artifact.sh" native-wheels "ColumnAtlas and the mage command" "$folder" 45
uv pip install --python "$python" --no-deps "$folder"/*.whl
