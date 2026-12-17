#!/usr/bin/env bash
# Installs the frontend's packages from yarn.lock, in the current folder (mage_ai/frontend).
# The npm registry stalled for three and a half minutes, yarn's own retries (30 s waits)
# ended in ESOCKETTIMEDOUT, and a browser test shard failed before any test (run
# 49916489951). Here a download may wait five minutes, and the install is tried three
# times, 30 s then 60 s apart (YARN_RETRY_SECONDS sets the first wait).
set -uo pipefail

wait=${YARN_RETRY_SECONDS:-30}
for attempt in 1 2 3; do
  yarn install --frozen-lockfile --non-interactive --network-timeout 300000 && exit 0
  [ "$attempt" = 3 ] && break
  echo "Installing the frontend's packages failed (attempt $attempt); trying again."
  sleep $((wait * attempt))
done
exit 1
