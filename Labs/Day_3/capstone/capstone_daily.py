"""Capstone starter: one question, answered once per day of data.

It already runs. As shipped it copies one day of taxi trips, keeps every one of them,
checks nothing, and saves one row: how many trips there were. Make it yours in the three
blocks marked YOUR TURN. Everything below them works as it is.

    copy_day  ->  clean_day  ->  check_day  ->  save_day
    (raw)         (clean)        (stops here     (your daily table)
                                  if it is wrong)

Run it for one day, from a terminal in `Labs`. Running it again uses the same command:

    docker compose exec airflow-scheduler airflow backfill create --dag-id capstone_daily --from-date 2024-01-17 --to-date 2024-01-17 --reprocess-behavior completed

Use days from 2024-01-01 to 2024-01-22: those are the full days in your `trips` table.
To use other data, load it with the notebook (day3/capstone.py) and change YOUR DATA below.
Watch it at http://localhost:8079. Airflow reads this file again about 15 seconds after a save.
"""

import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
from airflow.timetables.interval import CronDataIntervalTimetable

# ------------------------------------------------------------------ YOUR DATA (optional)
# Leave this as it is to use the taxi trips. For other data, the notebook writes these
# three lines for you: the table, the column that says when, and the days it covers.
SOURCE = "trips"
TIME = "pickup_ts"
FIRST_DAY, LAST_DAY = "2024-01-01", "2024-01-22"

# ------------------------------------------------------------------ YOUR TURN 1: clean
# Which rows do you keep? A condition on one row (one trip). TRUE keeps them all.
KEEP = """
TRUE
"""

# ------------------------------------------------------------------ YOUR TURN 2: check
# What must never reach your table? A condition that is true for a bad row.
# If one cleaned row matches it, the run stops and your table is left alone.
# FALSE matches nothing, so as shipped this check cannot fail.
BAD = """
FALSE
"""

# ------------------------------------------------------------------ YOUR TURN 3: answer
# The table that answers your question. `rows_today` holds the day's cleaned rows and
# `zones` the taxi zones' names. The pipeline adds the `day` column for you.
# If you change the columns, change the table's name too.
TABLE = "capstone.trips_per_day"
ANSWER = """
SELECT count(*) AS trips
FROM rows_today
"""


# --------------------------------------------------------------------------------------
# The pipeline. You can read it, and you do not need to change it.
# --------------------------------------------------------------------------------------
NAME = SOURCE.split(".")[-1]
RAW, CLEAN = f"capstone.{NAME}_raw", f"capstone.{NAME}_clean"


def _run(*statements: str) -> None:
    """Send the statements as one transaction: all of them happen, or none."""
    PostgresHook(postgres_conn_id="rides_pg").run(list(statements))


def _ask(sql: str) -> list[tuple]:
    return PostgresHook(postgres_conn_id="rides_pg").get_records(sql)


@dag(
    dag_id="capstone_daily",
    # One run owns one day of data: from midnight to midnight, UTC.
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=pendulum.parse(FIRST_DAY, tz="UTC"),
    end_date=pendulum.parse(LAST_DAY, tz="UTC"),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": pendulum.duration(seconds=5)},
    tags=["capstone"],
    doc_md=__doc__,
)
def capstone_daily():

    @task
    def copy_day(data_interval_start=None) -> str:
        """Copy the run's day from SOURCE to the raw table, replacing that day."""
        day = data_interval_start.to_date_string()
        if not FIRST_DAY <= day <= LAST_DAY:
            raise AirflowSkipException(f"{day} is not one of your days: use {FIRST_DAY} to {LAST_DAY}")
        _run(
            "CREATE SCHEMA IF NOT EXISTS capstone",
            f"CREATE TABLE IF NOT EXISTS {RAW} AS SELECT DATE '{day}' AS run_day, s.* FROM {SOURCE} s WITH NO DATA",
            f"CREATE TABLE IF NOT EXISTS {CLEAN} (LIKE {RAW})",
            f"DELETE FROM {RAW} WHERE run_day = '{day}'",
            f"""INSERT INTO {RAW} SELECT DATE '{day}', s.* FROM {SOURCE} s
                WHERE {TIME} >= '{day} 00:00+00' AND {TIME} < timestamptz '{day} 00:00+00' + interval '1 day'""",
        )
        copied = _ask(f"SELECT count(*) FROM {RAW} WHERE run_day = '{day}'")[0][0]
        if copied == 0:
            raise AirflowSkipException(f"{SOURCE} has no rows for {day}")
        print(f"{day}: copied {copied:,} rows")
        return day

    @task
    def clean_day(day: str) -> str:
        """Keep the rows that match KEEP, in the clean table, replacing that day."""
        _run(
            f"DELETE FROM {CLEAN} WHERE run_day = '{day}'",
            f"INSERT INTO {CLEAN} SELECT * FROM {RAW} WHERE run_day = '{day}' AND ({KEEP})",
        )
        raw = _ask(f"SELECT count(*) FROM {RAW} WHERE run_day = '{day}'")[0][0]
        kept = _ask(f"SELECT count(*) FROM {CLEAN} WHERE run_day = '{day}'")[0][0]
        print(f"{day}: kept {kept:,} of {raw:,} rows, left out {raw - kept:,}")
        return day

    @task
    def check_day(day: str) -> str:
        """Stop the run if a cleaned row matches BAD, or if no row is left."""
        kept, bad = _ask(f"SELECT count(*), count(*) FILTER (WHERE {BAD}) FROM {CLEAN} WHERE run_day = '{day}'")[0]
        if kept == 0:
            raise AirflowFailException(f"CHECK FAILED for {day}: the cleaning left no rows. {TABLE} was not touched.")
        if bad:
            raise AirflowFailException(f"CHECK FAILED for {day}: {bad:,} bad rows. {TABLE} was not touched.")
        print(f"{day}: check passed on {kept:,} rows")
        return day

    @task
    def save_day(day: str) -> None:
        """Replace the day's rows in TABLE with the result of ANSWER, in one transaction."""
        answer = ANSWER.strip().rstrip(";")
        connection = PostgresHook(postgres_conn_id="rides_pg").get_conn()
        with connection, connection.cursor() as cur:  # commits at the end, or undoes everything on an error
            cur.execute(
                f"CREATE TEMP TABLE rows_today ON COMMIT DROP AS SELECT * FROM {CLEAN} WHERE run_day = '{day}'"
            )
            cur.execute(f"SELECT * FROM (\n{answer}\n) AS answer LIMIT 0")
            columns = [c.name for c in cur.description]
            if "day" in columns:
                raise AirflowFailException("Leave `day` out of ANSWER: the pipeline adds that column.")
            rows = f"SELECT DATE '{day}' AS day, answer.* FROM (\n{answer}\n) AS answer"
            cur.execute(f"CREATE TABLE IF NOT EXISTS {TABLE} AS {rows} WITH NO DATA")
            cur.execute(f"SELECT * FROM {TABLE} LIMIT 0")
            already = [c.name for c in cur.description][1:]
            if already != columns:
                raise AirflowFailException(
                    f"{TABLE} already has the columns {already}, and ANSWER now gives {columns}. Give TABLE a new name."
                )
            cur.execute(f"DELETE FROM {TABLE} WHERE day = '{day}'")
            cur.execute(f"INSERT INTO {TABLE} {rows}")
            print(f"{day}: {TABLE} now holds {cur.rowcount:,} rows for this day")

    save_day(check_day(clean_day(copy_day())))


capstone_daily()
