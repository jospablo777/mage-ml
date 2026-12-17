"""
Evaluates MageML's agent skills: the same coding agent does the same tasks with the skills
installed and without them, and commands grade each result (scripts/agents/eval/tasks.py).

    # 1. The graders: each fails on the set-up project and passes on the reference solution.
    uv run --no-sync python scripts/agents/eval/run.py validate

    # 2. The agent, in both arms. {prompt_file} and {workdir} are filled in; the command runs
    #    in the task's folder and must return when the agent is done.
    uv run --no-sync python scripts/agents/eval/run.py agent \\
        --command 'my-agent --non-interactive --prompt-file {prompt_file}' \\
        --repeats 3 --out results.jsonl

    #    An agent that reads other files than AGENTS.md and .agents/skills gets them with
    #    --install-arg, as a user of that agent would install them:
    #    --install-arg=--skills-dir --install-arg=.claude/skills \
    #    --install-arg=--instructions-file --install-arg=CLAUDE.md
    #    --logs <folder> keeps each run's output, to read why a run failed.

    # 3. Success per arm, and the paired difference with a 95% bootstrap interval.
    uv run --no-sync python scripts/agents/eval/run.py summary results.jsonl

Each run starts from a fresh copy of the task's project, so arms and repeats can't see each
other's work. Run the agent with a copy of MageML it cannot change (a worktree whose
environment is read-only): an agent without the skills once ran `pip install mage-ai`, which
put upstream Mage over MageML for every later run. The harness stops when a run changed the
installed packages. The agent's own credentials and model come from its command; nothing here
reads them.
"""
import argparse
import json
import random
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Sequence

sys.path.insert(0, str(Path(__file__).resolve().parent))

from tasks import PROJECT, TASKS, Task, mage  # noqa: E402

ARMS = ('skills', 'none')


class EnvironmentChanged(RuntimeError):
    pass


def installed(site_packages: Path) -> frozenset:
    """The distributions installed in a site-packages folder, as name and version."""
    return frozenset(
        p.name for p in site_packages.iterdir() if p.name.endswith('.dist-info')
    ) if site_packages.is_dir() else frozenset()


def site_packages() -> Path:
    import sysconfig

    return Path(sysconfig.get_paths()['purelib'])


def graded(task: Task, root: Path) -> Optional[str]:
    """None when the task's result passes; otherwise what is wrong."""
    try:
        task.grade(root)
    except AssertionError as error:
        return str(error) or 'failed'
    except Exception as error:  # noqa: BLE001 - a crash in grading is a failed result
        return f'{type(error).__name__}: {error}'
    return None


def fresh(task: Task, cache: Dict[str, Path]) -> Path:
    """A copy of the task's set-up project (set up once, copied per run)."""
    if task.id not in cache:
        prepared = Path(tempfile.mkdtemp(prefix=f'mage_eval_{task.id}_'))
        task.setup(prepared)
        cache[task.id] = prepared
    root = Path(tempfile.mkdtemp(prefix=f'mage_eval_run_{task.id}_'))
    shutil.copytree(cache[task.id], root, dirs_exist_ok=True)
    return root


def validate(tasks: List[Task]) -> int:
    """Each grader fails on the set-up project and passes on the reference."""
    problems = 0
    for task in tasks:
        root = Path(tempfile.mkdtemp(prefix=f'mage_eval_check_{task.id}_'))
        try:
            task.setup(root)
            before = graded(task, root)
            task.reference(root)
            after = graded(task, root)
        finally:
            shutil.rmtree(root, ignore_errors=True)
        ok = before is not None and after is None
        problems += not ok
        print(f"{'✔' if ok else '✖'} {task.id}: set-up "
              f"{'fails' if before else 'PASSES'} ({(before or '')[:80]}), reference "
              f"{'passes' if after is None else 'FAILS: ' + after[:200]}")
    return 1 if problems else 0


def run_agent(tasks: List[Task], command: str, repeats: int, out: Path,
              arms=ARMS, timeout: int = 1800, install_args: Sequence[str] = (),
              logs: Optional[Path] = None, guarded: Optional[Path] = None) -> int:
    cache: Dict[str, Path] = {}
    guarded = guarded or site_packages()
    packages = installed(guarded)
    with out.open('a', encoding='utf-8') as results:
        for repeat in range(repeats):
            for task in tasks:
                for arm in arms:
                    root = fresh(task, cache)
                    if arm == 'skills':
                        mage(root, 'agents', 'install', PROJECT, '--root', str(root),
                             *install_args, check=True)
                    prompt_file = root / 'TASK.md'
                    prompt_file.write_text(task.prompt + '\n')
                    filled = command.format(prompt_file=shlex.quote(str(prompt_file)),
                                            workdir=shlex.quote(str(root)))
                    started = time.monotonic()
                    try:
                        done = subprocess.run(filled, shell=True, cwd=root, timeout=timeout,
                                              capture_output=True, text=True)
                        exit_code, stdout, stderr = done.returncode, done.stdout, done.stderr
                    except subprocess.TimeoutExpired as error:
                        exit_code = None
                        stdout, stderr = error.stdout or '', error.stderr or ''
                    seconds = round(time.monotonic() - started, 1)
                    changed = installed(guarded) ^ packages
                    problem = graded(task, root) if not changed else (
                        'invalid: the run changed the installed packages: '
                        + ', '.join(sorted(changed)))
                    if logs:
                        logs.mkdir(parents=True, exist_ok=True)
                        log = logs / f'{task.id}-{arm}-{repeat}.log'
                        log.write_text(f'{_text(stdout)}\n--- stderr\n{_text(stderr)}\n'
                                       f'--- grade\n{problem or "passed"}\n')
                    record = dict(
                        task=task.id, arm=arm, repeat=repeat, passed=problem is None,
                        problem=problem, agent_exit=exit_code, seconds=seconds,
                        at=datetime.now(timezone.utc).isoformat(timespec='seconds'),
                    )
                    results.write(json.dumps(record) + '\n')
                    results.flush()
                    print(f"{task.id} {arm} #{repeat}: {'pass' if problem is None else 'fail'}"
                          f' ({seconds} s)')
                    shutil.rmtree(root, ignore_errors=True)
                    if changed:
                        raise EnvironmentChanged(
                            f'{task.id} {arm} #{repeat} changed {guarded}: '
                            + ', '.join(sorted(changed))
                            + '. Restore the environment; later runs would use it.')
    for prepared in cache.values():
        shutil.rmtree(prepared, ignore_errors=True)
    return 0


def _text(output) -> str:
    return output.decode(errors='replace') if isinstance(output, bytes) else (output or '')


def summary(path: Path, resamples: int = 10000, seed: int = 0) -> Dict:
    records = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    # A run that changed the environment measured the environment, not the agent.
    records = [r for r in records if not (r.get('problem') or '').startswith('invalid:')]
    by_arm = {arm: [r['passed'] for r in records if r['arm'] == arm] for arm in ARMS}
    pairs = {}
    for record in records:
        pairs.setdefault((record['task'], record['repeat']), {})[record['arm']] = record['passed']
    differences = [int(p['skills']) - int(p['none']) for p in pairs.values()
                   if set(p) >= set(ARMS)]
    rng = random.Random(seed)
    means = sorted(
        sum(rng.choice(differences) for _ in differences) / len(differences)
        for _ in range(resamples)
    ) if differences else []
    result = dict(
        runs={arm: len(v) for arm, v in by_arm.items()},
        success={arm: (sum(v) / len(v) if v else None) for arm, v in by_arm.items()},
        pairs=len(differences),
        difference=(sum(differences) / len(differences)) if differences else None,
        interval_95=([means[int(0.025 * resamples)], means[int(0.975 * resamples) - 1]]
                     if means else None),
        per_task={
            task: {arm: sum(r['passed'] for r in records
                            if r['task'] == task and r['arm'] == arm)
                   for arm in ARMS}
            for task in sorted({r['task'] for r in records})
        },
    )
    return result


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    commands = parser.add_subparsers(dest='action', required=True)
    check = commands.add_parser('validate', help='check every grader against its reference')
    check.add_argument('--task', action='append', help='only these tasks')
    agent = commands.add_parser('agent', help='run an agent in both arms')
    agent.add_argument('--command', required=True)
    agent.add_argument('--repeats', type=int, default=3)
    agent.add_argument('--out', type=Path, required=True)
    agent.add_argument('--task', action='append')
    agent.add_argument('--timeout', type=int, default=1800, help='seconds per agent run')
    agent.add_argument('--install-arg', action='append', default=[],
                       help='an option for mage agents install in the skills arm; repeat it')
    agent.add_argument('--logs', type=Path, help="a folder for each run's output")
    report = commands.add_parser('summary', help='success per arm and the paired difference')
    report.add_argument('results', type=Path)
    args = parser.parse_args(argv)

    chosen = [t for t in TASKS if not getattr(args, 'task', None) or t.id in args.task]
    if args.action == 'validate':
        return validate(chosen)
    if args.action == 'agent':
        return run_agent(chosen, args.command, args.repeats, args.out, timeout=args.timeout,
                         install_args=args.install_arg, logs=args.logs)
    print(json.dumps(summary(args.results), indent=2))
    return 0


if __name__ == '__main__':
    sys.exit(main())
