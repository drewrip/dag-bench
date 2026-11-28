"""dbt-duckdb plugin used by utils/micro_bench.py: DuckDB file logging of per-query metrics.

Profile entry (written by micro_bench into each run's sandbox profiles.yml):

    plugins: [{module: utils.micro_bench_plugin, config: {log_dir: <work>/duckdb_log}}]

`configure_connection` turns on DuckDB's `QueryLog` and `Metrics` log types with
file storage, so every query gets one QueryLog row (its SQL) and one Metrics row
per metric, all under the same context_id. Metrics are only produced when
profiling is on; that is a per-connection (local) setting, so micro_bench puts
`enable_profiling: no_output` and `profiling_coverage: ALL` in the profile's
`settings`, which dbt-duckdb applies to every cursor.

The file log is buffered; it is flushed when the database closes. An atexit hook
also calls `flush_logs` in case dbt exits without closing the connection.
"""
from __future__ import annotations

import atexit
from pathlib import Path
from typing import Any

from dbt.adapters.duckdb.plugins import BasePlugin

_CONNECTIONS: list = []


def _flush_all() -> None:
    for conn in _CONNECTIONS:
        try:
            conn.execute("CALL flush_logs()")
        except Exception:
            pass  # already closed: closing flushes


atexit.register(_flush_all)


class Plugin(BasePlugin):
    def initialize(self, plugin_config: dict[str, Any]) -> None:
        log_dir = plugin_config.get("log_dir")
        if not log_dir:
            raise ValueError("micro_bench_plugin needs config.log_dir")
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)

    def configure_connection(self, conn) -> None:
        path = str(self.log_dir).replace("'", "''")
        conn.execute(f"CALL enable_logging(['Metrics', 'QueryLog'], storage='file', storage_path='{path}')")
        _CONNECTIONS.append(conn)
