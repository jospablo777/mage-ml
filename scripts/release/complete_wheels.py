"""
Whether a release has every wheel: each native package on each platform, and the universal
ones. GitHub cancels a job that waits 15 minutes for a macOS runner, and the jobs after it ran
without its wheels, whatever their conditions said of cancelled jobs: 0.9.9's dry run
qualified without the macOS engine, and a wheel missing here is only noticed by the user whose
platform it is.

    python3 scripts/release/complete_wheels.py release-wheels
"""
import sys
from pathlib import Path

PLATFORMS = {'linux-x86_64': ('manylinux', '_x86_64'), 'linux-aarch64': ('manylinux', '_aarch64'),
             'macos-arm64': ('macosx', '_arm64')}
NATIVE = ('column_atlas_native', 'mageml_cli', 'mageml_engine')
UNIVERSAL = ('mage_integrations', 'mage_ml', 'mageml_singer_python')


def missing(names: list[str]) -> list[str]:
    """What the wheels named do not cover, one `package platform` each."""
    wheels = [name[:-len('.whl')].split('-') for name in names if name.endswith('.whl')]
    found = {(parts[0], tag) for parts in wheels for tag in parts[-1].split('.')}
    gaps = [
        f'{package} {platform}'
        for package in NATIVE
        for platform, (system, machine) in PLATFORMS.items()
        if not any(p == package and tag.startswith(system) and tag.endswith(machine)
                   for p, tag in found)
    ]
    return gaps + [f'{package} any' for package in UNIVERSAL if (package, 'any') not in found]


def main(argv: list[str]) -> int:
    names = sorted(path.name for path in Path(argv[0]).glob('*.whl'))
    gaps = missing(names)
    if gaps:
        print(f'{len(names)} wheels, without: {", ".join(gaps)}. A build job was cancelled or '
              'failed: run it again (gh run rerun <id> --failed).', file=sys.stderr)
        return 1
    print(f'{len(names)} wheels: every package on every platform')
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv[1:]))
