import psycopg2
from psycopg2 import pool
from psycopg2.extras import RealDictCursor
from psycopg2 import sql
import inspect
from typing import Literal

PG_LOG_SCHEMA = [
    """CREATE TABLE IF NOT EXISTS logs (
        entry_at TIMESTAMPTZ DEFAULT NOW(),
        caller TEXT,
        uuid TEXT,
        sid INTEGER,
        message TEXT NOT NULL,
        level smallint default 2
        )""",
]


import os
from datetime import datetime
import json


def easy_logger(uuid: str, sid: int, message: str, level: str = "INFO") -> None:
    try:
        logger = PgLogger()
        logger.log(uuid, sid, message, level)
    except Exception as e:
        print(f"Logging failed: {e}")
    finally:
        logger.close()


class PgLogger:
    def __init__(self):
        self.dsn = os.getenv("POSTGRES_CONNECTION")
        self.conn = None
        self._connect()

    def _connect(self):
        if self.conn is None or self.conn.closed:
            self.conn = psycopg2.connect(self.dsn, cursor_factory=RealDictCursor)

    def log(
        self,
        uuid: str,
        sid: int,
        message: str,
        level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO",
    ) -> None:
        """
        Insert a log entry into the logs table.
        Args:
            uuid (int): Asset UUID
            sid (int): shortdef ID or 0 for word
            message (str): Log message
            level (str): Log level (e.g., INFO, ERROR, WARNING)
        """
        frame = inspect.currentframe()
        if frame is None:
            caller = "unknown"
        else:
            caller = frame.f_back.f_code.co_qualname
        match level:
            case "DEBUG":
                level_num = 1
            case "INFO":
                level_num = 2
            case "WARNING":
                level_num = 3
            case "ERROR":
                level_num = 4
            case "CRITICAL":
                level_num = 5
            case _:
                level_num = 2  # Default to INFO
        self._connect()
        with self.conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO logs (caller, function, uuid, sid, message, level)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (
                    caller,
                    uuid,
                    sid,
                    message,
                    level_num,
                ),
            )
            self.conn.commit()

    def close(self):
        if self.conn and not self.conn.closed:
            self.conn.close()
