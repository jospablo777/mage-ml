"""
The test services' images install from requirements.lock, every package pinned, so a
release upstream cannot break CI overnight: an unpinned opentelemetry-api 1.46 made the api,
Feast and MLflow images answer every request with a 500 (CI on 2026-12-04, eight jobs).
Each lock must satisfy its requirements.txt; after changing one, compile the lock again:

    uv pip compile integration_tests/services/<name>/requirements.txt --universal \\
        --python-version 3.12 --no-header -o integration_tests/services/<name>/requirements.lock
"""
import tomllib
from pathlib import Path

import pytest
from packaging.requirements import Requirement

SERVICES = Path(__file__).resolve().parents[2] / 'integration_tests' / 'services'
LOCKED = sorted(p.parent.name for p in SERVICES.glob('*/requirements.lock'))


def pins(path: Path) -> dict:
    found = {}
    for line in path.read_text().splitlines():
        line = line.split('#', 1)[0].strip()
        if '==' in line:
            requirement = Requirement(line.split(';', 1)[0].strip())
            found[requirement.name.lower().replace('_', '-')] = next(
                iter(requirement.specifier)).version
    return found


def test_every_service_with_requirements_has_a_lock():
    with_requirements = sorted(p.parent.name for p in SERVICES.glob('*/requirements.txt'))
    assert with_requirements == LOCKED


@pytest.mark.parametrize('service', LOCKED)
def test_the_lock_satisfies_the_requirements_and_the_image_installs_it(service):
    folder = SERVICES / service
    locked = pins(folder / 'requirements.lock')
    for line in (folder / 'requirements.txt').read_text().splitlines():
        line = line.split('#', 1)[0].strip()
        if not line:
            continue
        requirement = Requirement(line)
        name = requirement.name.lower().replace('_', '-')
        assert name in locked, f'{service}: {name} is not in requirements.lock'
        assert requirement.specifier.contains(locked[name], prereleases=True), (
            f'{service}: the lock has {name} {locked[name]}, requirements.txt asks {line}')
    dockerfile = (folder / 'Dockerfile').read_text()
    assert 'pip install --no-cache-dir -r requirements.lock' in dockerfile


def test_the_mlflow_server_and_its_reference_are_the_version_mage_pins():
    # Moving mlflow-skinny alone failed a slow integration test an hour into CI: the server
    # had other routes than the client's version.
    root = SERVICES.parents[1]
    lock = tomllib.loads((root / 'uv.lock').read_text(encoding='utf-8'))
    pinned = next(p['version'] for p in lock['package'] if p['name'] == 'mlflow-skinny')
    references = root / '.agents' / 'skills' / 'mageml-apis' / 'references'

    assert pins(SERVICES / 'mlflow' / 'requirements.txt')['mlflow'] == pinned
    for name, words in (('mlflow-endpoints.md', f'# Every MLflow {pinned} server endpoint'),
                        ('mlflow.md', f'Checked against MLflow {pinned},')):
        assert words in (references / name).read_text(encoding='utf-8'), (
            f'{name} is for another MLflow: see integration_tests/mlflow/test_mlflow_endpoints.py')
