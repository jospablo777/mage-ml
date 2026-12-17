---
name: mageml-dev-release
description: Prepares and checks a MageML release (versions, notes, benchmarks, qualification) for a maintainer to publish. Use when getting a release ready, bumping a package's version, or a release or packaging check fails.
---

# Prepare a MageML release

The procedure is `docs/development/releasing.md`. This skill is the order and the checks.
**An agent prepares; a maintainer decides.** Tagging, running the Release workflow with
`publish` on, approving it and marking it latest happen only on the maintainer's explicit go
for that version.

## 1. Versions

- `pyproject.toml`: mage-ml's version. Other packages (`mageml-engine`,
  `mage-integrations`, `column-atlas-native`, `mageml-singer-python`) change version only
  when their sources changed; mage-ml pins them exactly. Then `uv lock`.
- The release refuses a package whose sources changed under a published version. Check:

  ```bash
  curl -fsSL https://jospablo777.github.io/mage-ml/release-manifest.json -o previous.json
  python3 scripts/release/unchanged_sources.py previous.json
  ```

- The install pages' pins (`mage-ml==X.Y.Z`) name the new version; a docs test fails until
  they do.
- Add the release's database head to `RELEASE_HEADS` in
  `mage_ai/tests/orchestration/db/migration_fixtures.py`, so later versions are tested to
  upgrade a database this one made.

## 2. Notes and measurements

- `docs/development/releases/vX.Y.Z.md`: what changed for users, upgrade steps, anything that
  must ship together. Move the release notes' "unreleased" section to the date.
- Measure what the release claims, against the previous release: the stream and pipeline
  benchmarks (commands in `releasing.md`). A slowdown only a measurement shows has shipped
  before.

## 3. Check locally

```bash
uv run --no-sync python scripts/dev/prepush.py
(cd mage_ai/frontend && yarn export_prod && yarn export_prod_base_path)
for p in mage-ml mage-integrations mageml-singer-python column-atlas-native; do
  uv build --package $p --wheel --no-sources --out-dir dist-release
done
python3 scripts/release/qualify_install.py dist-release --version X.Y.Z --report q.json
```

CI must be green on the commit to tag (`mageml-dev-fix-ci`).

## 4. Hand over

Report to the maintainer: the version, the packages bumped and why, the notes' file, the
benchmark numbers against the last release, the qualification reports, and the CI run.
The maintainer then tags, runs Release with `publish` off and reads its qualification
reports, then with `publish` on, approves it, installs from the index to confirm, and marks
it latest.

## Gotchas

- **Run the workflow from the tag** (`gh workflow run release.yml --ref vX.Y.Z`): the pages
  environment deploys only from `main` and `v*` tags.
- **The tag must equal the version** in `pyproject.toml`; the contract job fails otherwise.
- **A package whose version didn't change keeps its published wheel**: a fix in its sources
  needs a bump, or it never reaches users.
- **Releases are immutable**: a mistake is a new version, not an edited release.
