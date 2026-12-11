"""Core wrote the run log to Snowflake but never read the watermark back, so every incremental
landing run on Snowflake reloaded every file (conformance, 2026-12-11)."""

from types import SimpleNamespace

import lakelogic.core.run_log as rl


class _Cur:
    def __init__(self, log):
        self.log = log

    def execute(self, sql, params):
        self.log.append((sql, params))
        return self

    def fetchone(self):
        return (1796949959.0,)

    def close(self):
        pass


class _Conn:
    def __init__(self, style):
        self._paramstyle = style
        self.log = []

    def cursor(self):
        return _Cur(self.log)


def _contract():
    return SimpleNamespace(metadata={"run_log_table": "DB.LAKELOGIC.LAKELOGIC_RUN_LOG", "run_log_backend": "snowflake"})


def test_snowflake_watermark_is_read_back(monkeypatch):
    conn = _Conn("pyformat")
    monkeypatch.setattr(rl, "_snowflake_log_connection", lambda md: conn)
    wm = rl.get_last_run_watermark(
        _contract(), "t", "default", engine_name="polars", dataset="bronze_alpha_fare", data_layer="bronze"
    )
    assert wm == 1796949959.0
    sql, params = conn.log[0]
    assert "FROM DB.LAKELOGIC.LAKELOGIC_RUN_LOG" in sql and "dataset = %s" in sql
    assert params == ["bronze_alpha_fare", "bronze"]


def test_snowflake_notebook_session_binds_with_qmark(monkeypatch):
    conn = _Conn("qmark")
    monkeypatch.setattr(rl, "_snowflake_log_connection", lambda md: conn)
    rl.get_last_run_watermark(_contract(), "t", "default", dataset="x", data_layer="bronze")
    assert "dataset = ?" in conn.log[0][0] and "%s" not in conn.log[0][0]
