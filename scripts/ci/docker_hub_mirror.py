"""
Makes the runner's Docker pull Docker Hub's images through Google's mirror of Docker Hub
(mirror.gcr.io) first. Docker Hub answered the runners with 429 (rate limit) and 401
("incorrect username or password") and failed ten jobs whose tests never ran (run
49895305208). The daemon pulls from Docker Hub when the mirror lacks an image or fails,
so the mirror adds a source and takes none away.

    python3 scripts/ci/docker_hub_mirror.py

Run it before the job's first pull: the daemon restarts, which stops running containers.
"""
import json
import subprocess
import sys
import time
from pathlib import Path

CONFIG = Path('/etc/docker/daemon.json')
MIRROR = 'https://mirror.gcr.io'


def merged(text: str, mirror: str) -> str:
    """The daemon's configuration with the mirror first; other settings kept."""
    config = json.loads(text) if text.strip() else {}
    mirrors = config.get('registry-mirrors', [])
    if mirrors[:1] == [mirror]:
        return text
    config['registry-mirrors'] = [mirror] + [m for m in mirrors if m != mirror]
    return json.dumps(config, indent=2) + '\n'


def main() -> int:
    text = CONFIG.read_text(encoding='utf-8') if CONFIG.exists() else ''
    new = merged(text, MIRROR)
    if new != text:
        subprocess.run(['sudo', 'tee', str(CONFIG)], input=new, text=True, check=True,
                       stdout=subprocess.DEVNULL)
        subprocess.run(['sudo', 'systemctl', 'restart', 'docker'], check=True)
    deadline = time.monotonic() + 60
    while True:
        info = subprocess.run(['docker', 'info', '--format', '{{json .RegistryConfig.Mirrors}}'],
                              capture_output=True, text=True)
        if info.returncode == 0:
            print(f'Docker Hub mirrors: {info.stdout.strip()}')
            return 0
        if time.monotonic() > deadline:
            print(info.stderr, file=sys.stderr)
            return 1
        time.sleep(1)


if __name__ == '__main__':
    sys.exit(main())
