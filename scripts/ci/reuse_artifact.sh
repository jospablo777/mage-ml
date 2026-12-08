#!/usr/bin/env bash
# Downloads an artifact of an earlier run by its name, which carries a key of the sources it
# was built from: a build of the same sources is reused instead of made again (CI1). Run
# artifacts do not count against the repository's cache budget.
#
#   scripts/ci/reuse_artifact.sh NAME FOLDER
#
# Exits 0 with the files in FOLDER, or 1 when no earlier run kept one (or it expired).
set -euo pipefail
name=$1
folder=$2
# A failed request to GitHub's API (a 502 now and then) is asked again before building.
run=""
for attempt in 1 2 3; do
  if run=$(gh api "repos/$GITHUB_REPOSITORY/actions/artifacts?name=$name&per_page=10" \
      -q '[.artifacts[] | select(.expired == false)][0].workflow_run.id // empty'); then
    break
  fi
  run=""
  sleep $((attempt * 10))
done
if [ -z "$run" ]; then
  echo "No earlier build named $name: building it."
  exit 1
fi
for attempt in 1 2 3; do
  if gh run download "$run" -n "$name" -D "$folder"; then
    echo "Reused $name from run $run."
    exit 0
  fi
  sleep $((attempt * 10))
done
echo "Downloading $name failed: building it."
exit 1
