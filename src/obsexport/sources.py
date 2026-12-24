"""Telemetry sources. Each yields `Run` records that finished in the window [since, until)."""

import os
import random
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta


@dataclass(frozen=True)
class Run:
    platform: str  # snowflake | databricks | demo
    resource: str  # warehouse name or job id
    run_id: str
    status: str  # success | failed
    start: datetime
    end: datetime
    bytes_scanned: int = 0
    error: str | None = None

    @property
    def duration_s(self) -> float:
        return (self.end - self.start).total_seconds()


# ACCOUNT_USAGE views lag real time by up to about 45 minutes; see OBS_LAG_MINUTES.
SNOWFLAKE_SQL = """
SELECT query_id, warehouse_name, execution_status, start_time, end_time,
       bytes_scanned, error_message
FROM snowflake.account_usage.query_history
WHERE end_time >= %s AND end_time < %s AND warehouse_name IS NOT NULL
ORDER BY end_time
"""

# Long runs are split over several timeline rows; only the last has a result_state.
DATABRICKS_SQL = """
SELECT run_id, job_id, max(result_state) AS result_state,
       min(period_start_time) AS start_time, max(period_end_time) AS end_time
FROM system.lakeflow.job_run_timeline
GROUP BY workspace_id, job_id, run_id
HAVING max(result_state) IS NOT NULL
   AND max(period_end_time) >= :since AND max(period_end_time) < :until
ORDER BY end_time
"""


def snowflake_runs(conn, since: datetime, until: datetime) -> Iterator[Run]:
    with conn.cursor() as cur:
        cur.execute(SNOWFLAKE_SQL, (since, until))
        for qid, warehouse, status, start, end, scanned, error in cur:
            ok = status.upper() == "SUCCESS"
            yield Run(
                "snowflake", warehouse, qid, "success" if ok else "failed", start, end,
                scanned or 0, None if ok else error or status,
            )


def databricks_runs(conn, since: datetime, until: datetime) -> Iterator[Run]:
    with conn.cursor() as cur:
        cur.execute(DATABRICKS_SQL, {"since": since, "until": until})
        for run_id, job_id, state, start, end in cur.fetchall():
            ok = state.upper() == "SUCCEEDED"
            yield Run(
                "databricks", str(job_id), str(run_id), "success" if ok else "failed",
                start, end, error=None if ok else state,
            )


def demo_runs(since: datetime, until: datetime) -> Iterator[Run]:
    """Random runs so the stack can be tried without cloud accounts."""
    rng = random.Random(since.isoformat())
    for i in range(rng.randint(3, 10)):
        end = since + (until - since) * rng.random()
        failed = rng.random() < 0.1
        yield Run(
            "demo", rng.choice(["ingest", "transform", "publish"]), f"{since:%H%M%S}-{i}",
            "failed" if failed else "success", end - timedelta(seconds=rng.expovariate(1 / 20)),
            end, rng.randint(10**6, 10**10), "simulated failure" if failed else None,
        )


def connect_snowflake():
    import snowflake.connector

    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        private_key_file=os.environ["SNOWFLAKE_PRIVATE_KEY_FILE"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        timezone="UTC",
    )


def connect_databricks():
    from databricks import sql

    return sql.connect(
        server_hostname=os.environ["DATABRICKS_HOST"],
        http_path=os.environ["DATABRICKS_HTTP_PATH"],
        access_token=os.environ["DATABRICKS_TOKEN"],
    )
