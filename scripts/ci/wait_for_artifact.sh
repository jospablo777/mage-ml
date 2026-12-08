#!/usr/bin/env bash
# Waits for an artifact another job of this run uploads, then downloads it into a folder.
# Jobs start their own setup meanwhile instead of waiting with `needs:` (CI1).
#
#   scripts/ci/wait_for_artifact.sh ARTIFACT "THE JOB'S NAME" FOLDER [MINUTES]
#
# Fails at once when that job ended without success, and after MINUTES (60) otherwise. A
# failed request to GitHub's API (a 502 now and then) counts as "not yet": one failed a
# whole job before (I-1037).
set -uo pipefail
artifact=$1
job=$2
folder=$3
minutes=${4:-60}
runs="repos/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID"
for _ in $(seq 1 $((minutes * 2))); do
  found=$(gh api "$runs/artifacts?per_page=100" \
    -q "[.artifacts[] | select(.name == \"$artifact\")] | length" 2>/dev/null || echo 0)
  if [ "$found" = "1" ]; then
    for attempt in 1 2 3 4 5; do
      if gh run download "$GITHUB_RUN_ID" -n "$artifact" -D "$folder"; then
        exit 0
      fi
      echo "Downloading $artifact failed (attempt $attempt); trying again."
      sleep $((attempt * 10))
    done
    echo "::error::$artifact could not be downloaded."
    exit 1
  fi
  ended=$(gh api "$runs/jobs?per_page=100" \
    -q ".jobs[] | select(.name == \"$job\") | .conclusion" 2>/dev/null || true)
  if [ -n "$ended" ] && [ "$ended" != "success" ]; then
    echo "::error::$job ended $ended: no $artifact for this job."
    exit 1
  fi
  sleep 30
done
echo "::error::$artifact was not uploaded within $minutes minutes."
exit 1
