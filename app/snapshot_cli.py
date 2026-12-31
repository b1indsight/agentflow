"""Controller snapshot commands. Offline comparison needs no database or settings."""

import json
from contextlib import closing
from pathlib import Path
from typing import Annotated

import typer

app = typer.Typer(help="控制端一致性快照与离线对照")


@app.command()
def take(output: Annotated[Path, typer.Option("--output")]) -> None:
    """Capture all persisted controller state covered by the snapshot format."""
    from psycopg import Error
    from psycopg.conninfo import make_conninfo

    from app.controler.config import ServerSettings
    from app.persistence.database import Database
    from app.persistence.snapshots import take_snapshot

    try:
        settings = ServerSettings()  # type: ignore[call-arg]
        # Parse before starting the pool, whose retry logs can include malformed credentials.
        conninfo = make_conninfo(settings.database_url)
        with closing(Database(conninfo)) as database:
            take_snapshot(database, output)
    except TimeoutError:
        typer.echo("Snapshot timed out.", err=True)
        raise typer.Exit(1) from None
    except (Error, OSError, ValueError):
        # DB and validation errors can contain credentials or raw row data.
        typer.echo("Snapshot failed. Check database access, schema and output directory.", err=True)
        raise typer.Exit(1) from None


@app.command()
def diff(before: Path, after: Path) -> None:
    """Compare two complete snapshots from the same deployment offline."""
    from app.snapshots import diff_snapshots

    try:
        changes = diff_snapshots(before, after)
    except (OSError, ValueError, RecursionError):
        typer.echo("Cannot compare unreadable, incomplete or incompatible snapshots.", err=True)
        raise typer.Exit(1) from None
    for change in changes:
        typer.echo(json.dumps(change, ensure_ascii=False))
