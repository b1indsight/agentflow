"""Subscribe to committed dispatch and console changes on a dedicated PostgreSQL session."""

import asyncio
from collections.abc import Callable

import psycopg
from loguru import logger
from psycopg import sql


class ControllerListener:
    def __init__(self, database_url: str) -> None:
        self.database_url = database_url
        self.first_listen = asyncio.Event()

    async def run(self, notify_detail: Callable[[int], None], notify_resync: Callable[[], None],
                  wake_workers: Callable[[], None]) -> None:
        """Establish LISTEN before the first snapshot, and invalidate snapshots after a lost session."""
        delay = 1
        while True:
            try:
                async with await psycopg.AsyncConnection.connect(self.database_url, autocommit=True) as connection:
                    cursor = await connection.execute("SELECT md5(current_schema())")
                    schema = await cursor.fetchone()
                    if not schema or not schema[0]:
                        raise psycopg.OperationalError("controller schema unavailable")
                    dispatch = f"dispatch_{schema[0]}"
                    for channel in (dispatch, f"console_flow_{schema[0]}"):
                        await connection.execute(sql.SQL("LISTEN {}").format(sql.Identifier(channel)))
                    wake_workers()
                    if self.first_listen.is_set():
                        notify_resync()
                    self.first_listen.set()
                    delay = 1
                    async for notice in connection.notifies():
                        if notice.channel == dispatch:
                            wake_workers()
                            continue
                        try:
                            flow_id = int(notice.payload)
                        except ValueError:
                            continue
                        if flow_id > 0:
                            notify_detail(flow_id)
            except (psycopg.Error, OSError) as error:
                logger.warning("Controller LISTEN failed ({}); retrying in {} seconds", type(error).__name__, delay)
            else:
                logger.warning("Controller LISTEN reached EOF; retrying in {} seconds", delay)
            await asyncio.sleep(delay)
            delay = min(30, delay * 2)
