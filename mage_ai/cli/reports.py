"""`mage reports`: scheduled reports (mage_ai/apps/reports.py), listed, with their render
history, or rendered now."""
from typing import Union

import typer
from rich import print

from mage_ai.cli.app import _e, app
from mage_ai.cli.promotions import _project


def _render_line(record) -> str:
    seconds = f'  {record["seconds"]} s' if record.get('seconds') is not None else ''
    return (f'{record["id"]}  {record["status"]}  {record.get("trigger", "")}'
            f'{seconds}')


@app.command('reports')
def reports_command(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    name: Union[str, None] = typer.Argument(None, help='a report, to show its renders.'),
    render: bool = typer.Option(False, help='render the report now and wait for it.'),
):
    """List a project's reports (reports/<name>/report.yaml), show one's renders, or render
    one now."""
    from mage_ai.apps import reports

    project_path = _project(project_path)
    if name is None:
        if render:
            print('[red]Name the report to render.[/red]')
            raise typer.Exit(code=2)
        found = reports.listed(project_path)
        if not found:
            typer.echo('No reports: add reports/<name>/report.yaml and a notebook or .qmd.')
        for report in found:
            if report.get('error'):
                print(f'{_e(report["name"])}  [red]{_e(report["error"])}[/red]')
                continue
            latest = report.get('latest')
            when = ', '.join(filter(None, [
                f'schedule {report["schedule"]}' if report.get('schedule') else None,
                f'after {", ".join(report["after"])}' if report.get('after') else None,
            ])) or 'on request'
            state = f'{latest["status"]} {latest["id"]}' if latest else 'not rendered yet'
            typer.echo(f'{report["name"]}  {report["kind"]}  {when}  {state}')
        return

    try:
        report = reports.load(project_path, name)
    except reports.ReportError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    if render:
        typer.echo(f'Rendering {report["name"]}...')
        record = reports.render(project_path, report['name'], trigger='mage reports')
        typer.echo(_render_line(record))
        if record['status'] != 'succeeded':
            print(f'[red]{_e(record.get("error", ""))}[/red]')
            raise typer.Exit(code=1)
        typer.echo(str(reports.render_file(project_path, report['name'], record['id'])))
        if record.get('email'):
            typer.echo(f'Email: {record["email"]}')
        return
    found = reports.renders(project_path, report['name'])
    if not found:
        typer.echo(f'{report["name"]} has no renders yet: mage reports <project> '
                   f'{report["name"]} --render')
    for record in found:
        typer.echo(_render_line(record))
        if record.get('error'):
            print(f'  [red]{_e(record["error"].splitlines()[-1])}[/red]')
