"""
Building and measuring the image: build commands, platforms, image size and the explanation
of a failed build.
"""
import re
import shutil
import subprocess
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from .base import SERVICE_DIR, Capture, ExportError
from .pipelines import describe_trigger


def report(capture_: Capture) -> str:
    lines = [f'Service {capture_.name}, from project {capture_.project.name}', '']
    for pipeline in capture_.manifest['pipelines']:
        integration = pipeline.get('integration')
        if integration:
            source, destination = integration['source'], integration['destination']
            streams = [s.get('tap_stream_id') or s.get('stream') for s in integration['streams']]
            transformers = [t['uuid'] for t in integration.get('transformers') or []]
            through = f" through {', '.join(transformers)}" if transformers else ''
            lines.append(f"{pipeline['uuid']}: data integration, {source['name']} "
                         f"({source['runtime']}) to {destination['name']} "
                         f"({destination['runtime']}){through}, {len(streams)} stream(s): "
                         f"{', '.join(streams)}")
        else:
            lines.append(f"{pipeline['uuid']}: {len(pipeline['blocks'])} blocks, "
                         f"at most {pipeline['max_concurrent_runs']} run(s) at once")
        for block in pipeline['blocks']:
            # Window blocks are computed by the engine and have no retries.
            retry = (block.get('retry') or {}).get('retries')
            extra = f", {retry} retries" if retry else ''
            if block.get('conditions'):
                extra += f", runs when {' and '.join(block['conditions'])} hold"
            lines.append(f"  {block['language']:<6} {block['type']:<13} {block['uuid']}{extra}")
        for trigger in pipeline['triggers']:
            how = describe_trigger(trigger) if trigger['kind'] == 'after_run' else (
                trigger.get('schedule') or ''
            )
            lines.append(f"  trigger {trigger['name']}: {trigger['kind']} "
                         f"{how}{'' if trigger['active'] else ' (inactive)'}")
        lines.append('')
    files = sorted(str(p.relative_to(capture_.project)) for p in capture_.files)
    lines.append(f'Project files ({len(files)}):')
    lines.extend(f'  {f}' for f in files)
    variables = capture_.manifest.get('environment') or []
    if variables:
        lines.append('')
        lines.append(f'Environment variables ({len(variables)}; give them to the container):')
        for v in variables:
            flags = ', '.join(
                flag for flag, on in (('required', v['required']), ('secret', v['secret'])) if on
            )
            lines.append(f"  {v['name']}{f' ({flags})' if flags else ''}")
    if capture_.requirements:
        lines.append('')
        lines.append(f'Python packages ({len(capture_.requirements)}):')
        lines.extend(f'  {n}=={v}' for n, v in capture_.requirements.items())
    if capture_.notes:
        lines.append('')
        lines.append('Notes:')
        lines.extend(f'  - {note}' for note in capture_.notes)
    return '\n'.join(lines) + '\n'


def native_platform(docker: str) -> Optional[str]:
    """The platform docker's daemon builds for natively, such as linux/amd64; None unknown."""
    try:
        found = subprocess.run(
            [docker, 'version', '--format', '{{.Server.Os}}/{{.Server.Arch}}'],
            capture_output=True, text=True, timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    platform = found.stdout.strip()
    return platform if found.returncode == 0 and '/' in platform else None


def build_commands(
    out_dir: Path,
    tag: str,
    platforms: Optional[List[str]] = None,
    push: bool = False,
) -> List[List[str]]:
    """
    The docker commands that build the image and push it when asked. This machine's platform,
    named or not, builds with docker build, then docker push, as the app shows: docker's own network
    reaches a registry on localhost, which a docker-container buildx builder does not. Other
    platforms build with docker buildx; several need push, since Docker keeps one platform of
    an image locally.
    """
    docker = shutil.which('docker')
    if not docker:
        raise ExportError(['docker is not installed; build the image with the Dockerfile.'])
    platforms = [p.strip() for p in (platforms or []) if p and p.strip()]
    if len(platforms) == 1 and platforms[0] == native_platform(docker):
        # The daemon's own platform needs neither buildx nor its builder.
        platforms_args = ['--platform', platforms[0]]
        platforms = []
    else:
        platforms_args = []
    if not platforms:
        commands = [[docker, 'build', *platforms_args, '-t', tag, str(out_dir)]]
        if push:
            commands.append([docker, 'push', tag])
        return commands
    if len(platforms) > 1 and not push:
        raise ExportError([
            'Several platforms need --push: Docker keeps one platform of an image locally. '
            'Push to a registry, or build one platform.'
        ])
    command = [docker, 'buildx', 'build', '--tag', tag, '--platform', ','.join(platforms)]
    command += ['--push' if push else '--load', str(out_dir)]
    return [command]


def build_image(
    out_dir: Path,
    tag: str,
    platforms: Optional[List[str]] = None,
    push: bool = False,
    on_line=None,
) -> None:
    """Builds, and pushes when asked, printing docker's output or passing each line on."""
    import collections

    for command in build_commands(out_dir, tag, platforms=platforms, push=push):
        # The last lines, to say why a build failed; every line is printed or passed on.
        tail = collections.deque(maxlen=400)
        process = subprocess.Popen(
            command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1,
        )
        for line in process.stdout:
            line = line.rstrip('\n')
            tail.append(line)
            if on_line is None:
                print(line, flush=True)
            else:
                on_line(line)
        code = process.wait()
        if code != 0:
            what = 'docker buildx build' if command[1] == 'buildx' else f'docker {command[1]}'
            raise ExportError([
                f'{what} failed with exit code {code}. '
                + explain_build_failure(list(tail), command, tag)
            ])


# The parts of an exported image, in the order they are shown, and the steps of the
# Dockerfile (_dockerfile) that make each one, matched in docker history's CreatedBy.
IMAGE_PARTS = (
    ('python', 'Python packages', ('UV_PROJECT_ENVIRONMENT=/usr/local', '/tmp/service-python',
                                   'pip install --requirement /tmp/requirements.txt',
                                   'requirements.txt /tmp/')),
    ('r', 'R and its packages', ('r-base-core', 'rv sync', 'COPY r /srv/mage-service/r',
                                 '/srv/mage-service/r-cache')),
    ('runtime', 'MageML runtime', ('/out/mage-service', 'python ./python')),
    ('rust_blocks', 'Rust blocks', ('/out/bin ./bin',)),
    ('ibm_mq', 'IBM MQ client', ('/opt/mqm',)),
    ('models', 'Models', ('models ./models',)),
)
# The first step _dockerfile adds to the base image: every layer before it is the base's.
_OWN_FIRST_STEPS = ('PYTHONDONTWRITEBYTECODE=1', 'groupadd --system --gid 10001 mage')
_WORKER_STEP = re.compile(rf'{SERVICE_DIR}/workers/([^/\s]+)|COPY workers/([^/\s]+)/')


def _image_part(created_by: str, project: str) -> Tuple[str, str]:
    """The part of the image a layer belongs to, as (key, label), from the step that made it."""
    worker = _WORKER_STEP.search(created_by)
    if worker:
        alias = worker.group(1) or worker.group(2)
        members = alias.split('.')
        label = (f'Worker {alias}' if len(members) == 1
                 else f'Workers {", ".join(members)}')
        return f'worker:{alias}', label
    for key, label, needles in IMAGE_PARTS:
        if any(needle in created_by for needle in needles):
            return key, label
    if f'{project} ./{project}' in created_by or 'service.json ./service.json' in created_by:
        return 'project', 'Project code'
    return 'base', 'Base image'


def image_parts(history: List[Tuple[int, str]], dockerfile: str) -> List[Dict]:
    """
    An image's size by part, from its layers (docker history, newest first, as (bytes,
    CreatedBy)) and the Dockerfile that built it. Layers before the Dockerfile's own first step
    are the base image's; parts without bytes are left out.
    """
    froms = [line.split()[1] for line in dockerfile.splitlines()
             if line.startswith('FROM ') and ' AS ' not in line.upper()]
    base = froms[-1] if froms else None
    project = next((line.split()[2] for line in dockerfile.splitlines()
                    if line.startswith('COPY --chown=mage:mage ') and line.split()[2] not in (
                        'python', 'models', 'service.json') and '--from' not in line), '')
    sizes: Dict[str, int] = {}
    labels: Dict[str, str] = {}
    own = False
    for size, created_by in reversed(history):
        own = own or any(step in created_by for step in _OWN_FIRST_STEPS)
        key, label = _image_part(created_by, project) if own else ('base', 'Base image')
        if key == 'base' and base:
            label = f'Base image ({base})'
        sizes[key] = sizes.get(key, 0) + max(int(size), 0)
        labels[key] = label
    order = ['base', 'python'] + sorted(k for k in sizes if k.startswith('worker:')) + [
        key for key, _, _ in IMAGE_PARTS if key != 'python'] + ['project']
    return [dict(key=key, label=labels[key], bytes=sizes[key])
            for key in order if sizes.get(key)]


def measure_image(tag: str, out_dir: Path) -> Optional[Dict]:
    """
    What a built image weighs, in all and by part (image_parts), from docker history. None
    when docker does not have the image, as after a build for several platforms that only
    pushed it.
    """
    docker = shutil.which('docker')
    dockerfile = out_dir / 'Dockerfile'
    if not docker or not dockerfile.is_file():
        return None
    try:
        found = subprocess.run(
            [docker, 'history', '--no-trunc', '--human=false', '--format',
             '{{.Size}}\t{{.CreatedBy}}', tag],
            capture_output=True, text=True, timeout=30,
        )
        inspected = subprocess.run(
            [docker, 'image', 'inspect', '--format', '{{.Id}} {{.Os}}/{{.Architecture}}', tag],
            capture_output=True, text=True, timeout=30,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if found.returncode != 0 or inspected.returncode != 0:
        return None
    history = []
    for line in found.stdout.splitlines():
        size, _, created_by = line.partition('\t')
        if size.strip().isdigit():
            history.append((int(size), created_by))
    parts = image_parts(history, dockerfile.read_text(encoding='utf-8'))
    image_id, _, platform = inspected.stdout.strip().partition(' ')
    return dict(
        bytes=sum(p['bytes'] for p in parts),
        id=image_id,
        image=tag,
        parts=parts,
        platform=platform or None,
    )


def describe_image_size(size: Dict, previous: Optional[Dict] = None) -> List[str]:
    """An image's size by part as lines for a terminal, with the change since the build before."""
    def megabytes(value: int) -> str:
        return f'{value / 1e6:,.0f} MB' if value >= 1e6 else f'{value / 1e3:,.0f} kB'

    def change(value: int, before: Optional[int]) -> str:
        if before is None or abs(value - before) < 1e6:
            return ''
        return f'  ({"+" if value > before else "-"}{megabytes(abs(value - before))})'

    earlier = {p['key']: p['bytes'] for p in (previous or {}).get('parts') or []}
    width = max(len(p['label']) for p in size['parts']) if size['parts'] else 0
    lines = [f"Image {size['image']}: {megabytes(size['bytes'])}"
             + change(size['bytes'], (previous or {}).get('bytes'))]
    for part in size['parts']:
        lines.append(f"  {part['label']:<{width}}  {megabytes(part['bytes']):>9}"
                     + change(part['bytes'], earlier.get(part['key'], 0 if previous else None)))
    return lines


# What docker prints when a build or push fails for a common reason, and what to do.
BUILD_FAILURES = (
    (('cannot connect to the docker daemon', 'is the docker daemon running',
      'docker desktop is not running', 'error during connect'),
     'Docker is not running on this machine: start Docker Desktop, Rancher Desktop or the '
     'docker service, then build again.'),
    (('no space left on device',),
     'Docker ran out of disk space. Free some with `docker builder prune` and `docker image '
     'prune`, or give Docker\'s disk more room.'),
    (('multiple platforms feature is currently not supported',
      'multi-platform build is not supported for the docker driver'),
     'This buildx builder builds one platform at a time. Create one that builds several: '
     '`docker buildx create --use --driver docker-container`.'),
    (('exec format error',),
     'A step ran for another processor without emulation. Install QEMU for Docker: '
     '`docker run --privileged --rm tonistiigi/binfmt --install all`.'),
    # Before the push: a base image that cannot be pulled also says unauthorized.
    (('failed to resolve source metadata', 'pull access denied', 'manifest unknown'),
     'Docker could not pull a base image. Check the network, or log in if the base image is in '
     'a private registry.'),
    (('denied: requested access to the resource is denied', 'unauthorized:',
      'authentication required', 'insufficient_scope', 'access forbidden', '401 unauthorized',
      '403 forbidden'),
     'The registry refused the push. Log in to {registry} on this machine (`docker login '
     '{registry}`) with an account that may push {image}; the image name must include the '
     'registry and your namespace, such as icr.io/<namespace>/<name>:<tag>.'),
    (('connection refused', 'no such host', 'i/o timeout', 'dial tcp'),
     'Docker could not reach {registry}. Check the address and the network; a local registry '
     'must be running, such as `docker run -d -p 5000:5000 registry:2` for localhost:5000.'),
)


def explain_build_failure(lines: List[str], command: List[str], tag: str) -> str:
    """Why a docker build or push failed and what to do, from the lines it printed."""
    text = '\n'.join(lines).lower()
    first = tag.split('/')[0]
    registry = first if '/' in tag and ('.' in first or ':' in first or
                                        first == 'localhost') else 'docker.io'
    for needles, advice in BUILD_FAILURES:
        if any(needle in text for needle in needles):
            return advice.format(image=tag, registry=registry)
    pushing = command[1] == 'push' or '--push' in command
    return ('The lines above say why. ' + ('If the push failed, check that this machine is '
            f'logged in to {registry} (`docker login {registry}`).' if pushing else ''))
