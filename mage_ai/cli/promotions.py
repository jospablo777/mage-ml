"""`mage promote` and `mage promotions`: promotion of pipelines between environments
(orchestration/promotions.py)."""
import getpass
import os
from typing import Union

import typer
from rich import print

from mage_ai.cli.app import _e, app


def _project(project_path: str) -> str:
    from mage_ai.settings.repo import set_repo_path

    project_path = os.path.realpath(project_path)
    if not os.path.isfile(os.path.join(project_path, 'metadata.yaml')):
        print(f'[red]{_e(project_path)} is not a MageML project.[/red]')
        raise typer.Exit(code=2)
    set_repo_path(project_path)
    return project_path


def _line(promotion) -> str:
    manifest = promotion.get('manifest') or {}
    counts = {}
    for change in promotion.get('changes') or []:
        counts[change['kind']] = counts.get(change['kind'], 0) + 1
    changed = ', '.join(f'{n} {kind}' for kind, n in sorted(counts.items()) if kind != 'same')
    return (f'{promotion["id"]}  {promotion["pipeline_uuid"]}  {promotion["status"]}  from '
            f'{manifest.get("source_project")} by {manifest.get("proposed_by")}  '
            f'({changed or "no change"})')


@app.command('promote')
def promote(
    project_path: str = typer.Argument(..., help='path of the MageML project to promote from.'),
    pipeline_uuid: str = typer.Argument(..., help='the pipeline to promote.'),
    to: str = typer.Option(..., help='the environment, as named in environments.yaml.'),
    note: str = typer.Option('', help='what the change is, for whoever approves it.'),
):
    """Propose a pipeline to another environment (environments.yaml); it waits there for an
    approval unless that project does not ask for one."""
    from mage_ai.orchestration import promotions

    project_path = _project(project_path)
    try:
        promotion = promotions.propose(project_path, pipeline_uuid, to, getpass.getuser(), note)
    except promotions.PromotionError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    typer.echo(_line(promotion))
    if promotion.get('status') == promotions.PENDING:
        typer.echo(f'Waits for an approval in {to}: mage promotions <project> '
                   f'{promotion["id"]} --approve')


@app.command('promotions')
def promotions_command(
    project_path: str = typer.Argument(..., help='path of the MageML project promoted to.'),
    promotion_id: Union[str, None] = typer.Argument(None, help='a promotion, to show or decide.'),
    pipeline: Union[str, None] = typer.Option(None, help="only this pipeline's promotions."),
    diff: bool = typer.Option(False, help='print each file\'s diff.'),
    approve: bool = typer.Option(False, help='write the promoted files.'),
    reject: bool = typer.Option(False, help='write nothing.'),
    rollback: bool = typer.Option(False, help='write back what an applied promotion replaced.'),
    comment: str = typer.Option('', help='why, kept with the decision.'),
):
    """List the promotions a project received, show one with its diff, or decide one."""
    from mage_ai.orchestration import promotions

    project_path = _project(project_path)
    decisions = [d for d, on in (('approve', approve), ('reject', reject),
                                 ('rollback', rollback)) if on]
    if len(decisions) > 1:
        print('[red]One of --approve, --reject and --rollback.[/red]')
        raise typer.Exit(code=2)
    if promotion_id is None:
        if decisions:
            print('[red]Name the promotion to decide.[/red]')
            raise typer.Exit(code=2)
        found = promotions.list_promotions(project_path, pipeline)
        if not found:
            typer.echo('No promotion was received.')
        for promotion in found:
            typer.echo(_line(promotion))
        return
    try:
        if decisions:
            promotion = promotions.decide(project_path, promotion_id, decisions[0],
                                          getpass.getuser(), comment)
        else:
            promotion = promotions.load(project_path, promotion_id)
    except promotions.PromotionError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    typer.echo(_line(promotion))
    note = (promotion.get('manifest') or {}).get('note')
    if note:
        typer.echo(f'Note: {note}')
    for path, users in sorted((promotion.get('also_used_by') or {}).items()):
        typer.echo(f'{path} is also used by: {", ".join(users)}')
    if diff:
        for found in promotions.diffs(project_path, promotion):
            typer.echo(found['diff'] or f'{found["path"]}: {found["kind"]}')
