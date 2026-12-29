# Releasing MageML

Releases are GitHub releases with wheels, a package index on GitHub Pages
(`https://jospablo777.github.io/mage-ml/simple/`), and, from 0.5.0, the same wheels on PyPI
(`mage-ml`, `mageml-engine`, `column-atlas-native`, `mage-integrations`,
`mageml-singer-python`). No container image is published. The workflow is
`.github/workflows/release.yml`; it runs only by hand. Its `pypi` job runs after the release
is published, by PyPI trusted publishing (no stored token), and skips wheels PyPI has.
`mageml-airflow` and `mageml-mlflow-ibm-cos` are published on their own with
`.github/workflows/publish_pypi.yml`.

## Once per repository

1. Settings > Pages: set the source to **GitHub Actions**.
2. Settings > Environments: create `release` with required reviewers, so publishing waits
   for approval.
3. Settings > General > Releases: turn on release immutability.

CI must be green on the commit you tag; [CI and tests](/development/ci) lists what makes it fail and
how to reproduce each check locally.

## Each release

1. Set the version in `pyproject.toml` (and in `mage_integrations/pyproject.toml`,
   `rust/column_atlas/pyproject.toml`, `vendor/singer-python/pyproject.toml` or
   `packages/mageml-engine/pyproject.toml` when their code changed; `mage-ml` pins them
   exactly), run `uv lock`, and move the release notes' "unreleased" section to the date.
   The install pages' pins (`mage-ml==X.Y.Z`, `install/vX.Y.Z/`) must name the new version:
   a docs test fails until they do.
   A package whose version did not change keeps its published wheel: the release refuses
   to start when such a package's source changed since the release that published it,
   naming the files, so a forgotten version bump stops it. The Packaging job of Build and
   test runs the same check on every push; to check before tagging:

   ```bash
   python3 scripts/release/published_site.py previous --repository jospablo777/mage-ml
   python3 scripts/release/unchanged_sources.py previous/release-manifest.json
   ```
2. Write `docs/development/releases/vX.Y.Z.md`, the text of the GitHub release.
   Measure what the release claims: the stream benchmark with 500,000 messages
   (`MAGE_BENCHMARK_MESSAGES=500000 uv run python -m pytest -s
   integration_tests/benchmark/test_stream_benchmark.py -k "identity or source"` with
   `MAGE_TEST_KAFKA_BOOTSTRAP` set) and the pipeline benchmark
   (`python -m integration_tests.benchmark.pipelines`), against the previous release's
   numbers; 0.3.0 shipped a stream slowdown of four times that only a measurement shows.
3. Add the release's database head to `RELEASE_HEADS` in
   `mage_ai/tests/orchestration/db/migration_fixtures.py` (`alembic heads` names it), so
   later versions are tested to upgrade a database this release made, with its rows.
4. Check locally: the unit tests, then build and qualify the wheels on this machine:

   ```bash
   (cd mage_ai/frontend && yarn export_prod && yarn export_prod_base_path)
   for p in mage-ml mage-integrations mageml-singer-python column-atlas-native mageml-cli; do
     uv build --package $p --wheel --no-sources --out-dir dist-release
   done
   python3 scripts/release/qualify_install.py dist-release --version X.Y.Z --report q.json
   python3 scripts/release/qualify_install.py dist-release --version X.Y.Z --python 3.14 \
     --report q314.json
   ```

   mage-ml pins `mageml-cli` exactly, so the install fails without its wheel until that
   version is on the index.

5. Commit, push, then tag that commit: `git tag vX.Y.Z && git push origin vX.Y.Z`.
6. Run **Release** from the Actions tab with the tag and `publish` off. Choose the tag in
   "Use workflow from" as well (`gh workflow run release.yml --ref vX.Y.Z`): the
   `github-pages` environment takes deployments from `main` and `v*` tags only, so a run
   from another branch publishes everything but the index. It builds every
   wheel from the tag and qualifies the install on Linux x86-64, Linux ARM64 and macOS
   Apple Silicon. Read the qualification reports in the run's artifacts.
7. Run it again with `publish` on. After approval in the `release` environment it attests
   the build provenance of each new wheel, the index archive and the SBOMs, attests each
   new wheel's SBOM (GitHub artifact attestations, signed with Sigstore), then drafts the
   release, uploads and verifies the assets, publishes it and deploys the index with
   [the website](#the-index-and-the-website). A failed
   attestation stops it before the draft. The SBOMs come from the Software bill of
   materials job: `uv export --format cyclonedx1.5` of `uv.lock` for mage-ml, base and with
   every extra, and `cargo cyclonedx` for the engine and ColumnAtlas with the features
   their wheels build with, one per platform target, since the crates differ by target.
8. Install from the public index in a fresh environment to confirm, then mark the release
   as latest.

## The index and the website

GitHub Pages serves one site, and a deployment replaces all of it. The package index
(`simple/`, `install/`, `release-manifest.json`, `SHA256SUMS`) and the website (`website/`)
go up together, by one workflow: `.github/workflows/website.yml`. It takes the website from
`main` and the index from the newest release, whose `release-site.tar.gz` it downloads and
checks (`scripts/release/published_site.py`: the attestation, then the archive). The Release
workflow calls it at its end, and a change to `website/` or `docs/` on `main` starts it.

The deployment ends when the live site answers with the build it sent (`deployment.txt`,
`scripts/release/live_site.py`). If it doesn't within five minutes it deploys once more, and
then fails. GitHub Pages reported the deployment of 0.9.13 as a success and went on serving the
build before it, without the new index.

The installer files of every signed release (`install/vX.Y.Z/`, from 0.5.0) go up with the newest
index, since builds are pinned to them. The index of a new release is built on the previous one, read in the same way and never from
the live site. An error of the site used to pass for "no release yet", and the next index
would have lost the older versions.

A release of an older line runs that line's workflows. Those of 0.9.12 and earlier deploy the
index alone, and the website disappears. Start **Website** after such a release
(`gh workflow run website.yml --ref main`): it puts both back, with the new index.

## Supported platforms

Linux x86-64 and ARM64 with glibc 2.28 or newer, macOS 12 or newer on Apple Silicon,
CPython 3.12 to 3.14 (ColumnAtlas is built for the stable ABI from 3.12, so one wheel serves
them all; the release qualifies each platform on 3.12 and 3.14). macOS on Intel is excluded because cryptography no longer ships Intel macOS
wheels.
