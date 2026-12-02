from __future__ import annotations

import datetime
from pathlib import Path

import pandas as pd
import yaml

from tushare_integration.db_engine import DBEngine
from tushare_integration.settings import TushareIntegrationSettings


class CyqChipsProgressStore:
    """Track attempted windows separately from confirmed, persisted windows."""

    WINDOWS_TABLE_NAME = "cyq_chips_completed_windows"
    SCHEMA_PATH = Path(__file__).parent / "schema" / "system" / "cyq_chips_completed_windows.yaml"
    STARTED_TABLE_NAME = "cyq_chips_started_windows"

    def __init__(self, settings: TushareIntegrationSettings):
        self.settings = settings
        with self.SCHEMA_PATH.open("r", encoding="utf-8") as schema_file:
            self.windows_schema = yaml.safe_load(schema_file)
        with self.SCHEMA_PATH.with_name(f"{self.STARTED_TABLE_NAME}.yaml").open("r", encoding="utf-8") as schema_file:
            self.started_schema = yaml.safe_load(schema_file)

    def ensure_table(self, conn: DBEngine) -> None:
        conn.create_table(self.WINDOWS_TABLE_NAME, self.windows_schema)
        conn.create_table(self.STARTED_TABLE_NAME, self.started_schema)

    def start_window(self, conn: DBEngine, ts_code: str, start_date, end_date) -> None:
        data = pd.DataFrame([{
            "ts_code": ts_code,
            "start_date": start_date,
            "end_date": end_date,
            "started_at": datetime.datetime.now(),
        }])
        conn.upsert(self.STARTED_TABLE_NAME, self.started_schema, data)

    def get_last_attempts(self, conn: DBEngine) -> dict[str, int]:
        data = conn.query_df(
            f"SELECT ts_code, max(started_at) AS last_attempt_at "
            f"FROM {self.settings.database.db_name}.{self.STARTED_TABLE_NAME} GROUP BY ts_code"
        )
        return {
            str(row.ts_code): pd.Timestamp(row.last_attempt_at).value
            for row in data.itertuples(index=False)
        }

    def get_pending_windows(self, conn: DBEngine, ts_code: str) -> list[tuple[datetime.date, datetime.date]]:
        db_name = self.settings.database.db_name
        data = conn.query_df(
            f"SELECT DISTINCT start_date, end_date FROM {db_name}.{self.STARTED_TABLE_NAME} "
            f"WHERE ts_code = {self._quote_string(ts_code)} "
            f"AND (ts_code, start_date, end_date) NOT IN "
            f"(SELECT ts_code, start_date, end_date FROM {db_name}.{self.WINDOWS_TABLE_NAME} "
            f"WHERE ts_code = {self._quote_string(ts_code)}) ORDER BY start_date, end_date"
        )
        return self._parse_windows(data, ts_code)

    def get_completed_windows(self, conn: DBEngine, ts_code: str) -> list[tuple[datetime.date, datetime.date]]:
        data = conn.query_df(
            f"SELECT DISTINCT start_date, end_date "
            f"FROM {self.settings.database.db_name}.{self.WINDOWS_TABLE_NAME} "
            f"WHERE ts_code = {self._quote_string(ts_code)}"
        )
        return self._parse_windows(data, ts_code)

    @staticmethod
    def _parse_windows(data, ts_code):
        result = []
        for row in data.itertuples(index=False):
            start = pd.to_datetime(row.start_date, errors="raise").date()
            end = pd.to_datetime(row.end_date, errors="raise").date()
            if pd.isna(start) or pd.isna(end) or start > end:
                raise ValueError(f"Invalid cyq_chips progress window for {ts_code}: {row}")
            result.append((start, end))
        return result

    def complete_window(self, conn: DBEngine, ts_code: str, start_date, end_date) -> None:
        data = pd.DataFrame([{
            "ts_code": ts_code,
            "start_date": start_date,
            "end_date": end_date,
            "completed_at": datetime.datetime.now(),
        }])
        conn.upsert(self.WINDOWS_TABLE_NAME, self.windows_schema, data)

    @staticmethod
    def _quote_string(value: str) -> str:
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
