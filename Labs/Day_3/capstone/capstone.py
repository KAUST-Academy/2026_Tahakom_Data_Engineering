import marimo

__generated_with = "0.25.1"
app = marimo.App(width="medium")


@app.cell(hide_code=True)
def _():
    import json
    from pathlib import Path

    import ade_lab
    import altair as alt
    import marimo as mo

    return Path, ade_lab, alt, json, mo


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Capstone · look at your data, then show your table

    Your pipeline is `Labs/work/day3/dags/capstone_daily.py`, and Airflow runs it (**http://localhost:8079**). This notebook is
    for the rest: finding what is wrong with the raw trips, showing your daily table as a chart, and proving that a second run
    changes nothing. The project brief says what to hand in.
    """)
    return


@app.cell(hide_code=True)
def _(ade_lab):
    conn = ade_lab.pg()
    rides_db = ade_lab.LabDB(conn)
    return conn, rides_db


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1 · Look at the raw trips

    Change this query as you like. Look for trips that cannot be right, and decide together which ones to keep: that decision
    is `KEEP` in your pipeline, and the trips that must never reach your table are `BAD`.

    Using other data? Load it in the next part first, then query `own.` and its name here.
    """)
    return


@app.cell
def _(mo, rides_db):
    raw = mo.sql(
        f"""
    SELECT count(*) AS trips,
           min(fare_amount) AS lowest_fare, max(fare_amount) AS highest_fare,
           min(distance_mi) AS shortest_mi, max(distance_mi) AS longest_mi,
           min(dropoff_ts - pickup_ts)::text AS quickest, max(dropoff_ts - pickup_ts)::text AS slowest
    FROM trips
    WHERE pickup_ts >= '2024-01-17' AND pickup_ts < '2024-01-18'
        """,
        engine=rides_db
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Optional · Use other data

    Skip this part to stay with the taxi trips. Otherwise give a CSV, Parquet or JSON file in which **every row has a date or a
    time**: a link that downloads the file, or the name of a file you put in `Labs/data`. Use public data only: nothing from
    work, and nothing about real people.
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    own_form = (
        mo.md("{where}\n\n{name}")
        .batch(
            where=mo.ui.text(label="link, or file name in `Labs/data`", placeholder="https://… or weather.csv", full_width=True),
            name=mo.ui.text(label="a short name for it", placeholder="weather"),
        )
        .form(submit_button_label="Read it")
    )
    own_form
    return (own_form,)


@app.cell(hide_code=True)
def _(Path):
    import re
    import urllib.request

    import duckdb

    MAX_BYTES, MAX_ROWS = 300_000_000, 5_000_000

    def tidy(name: str, taken=()) -> str:
        """A column or table name Postgres takes without quotes: `Wind speed (km/h)` becomes `wind_speed`."""
        plain = re.sub(r"[^a-z0-9]+", "_", re.sub(r"\(.*?\)", "", name.lower())).strip("_")[:50] or "col"
        plain = f"c_{plain}" if plain[0].isdigit() else plain
        new, n = plain, 2
        while new in taken:
            new, n = f"{plain}_{n}", n + 1
        return new

    def fetch(where: str) -> Path:
        """The file itself: downloaded if `where` is a link, looked up in Labs/data if it is a name."""
        where = where.strip().strip("\"'")
        if not re.match(r"https?://", where):
            found = Path("/data") / re.split(r"[\\/]", where)[-1]
            if not where or not found.is_file():
                raise ValueError(f"There is no file `{found.name}` in `Labs/data`. Put it there, and give its name.")
            return found
        target = Path("/tmp/capstone_download")
        request = urllib.request.Request(where, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(request, timeout=60) as reply, target.open("wb") as out:
            size = 0
            while chunk := reply.read(1 << 20):
                size += len(chunk)
                if size > MAX_BYTES:
                    raise ValueError("That file is over 300 MB. Take a smaller piece of it.")
                out.write(chunk)
        return target

    def reader(path: Path) -> str:
        """The DuckDB table function that reads this file, chosen by what is in it."""
        head = path.open("rb").read(400)
        text = head.lstrip(b"\xef\xbb\xbf \r\n\t")
        if head[:4] == b"PAR1":
            return f"read_parquet('{path}')"
        if head[:2] == b"PK":
            raise ValueError("That is a zip or an Excel file. Unzip it, or save the sheet as CSV, and put the result in `Labs/data`.")
        if text[:1] == b"<":
            raise ValueError("That link gives a web page, not a data file. Look for the page's download or export link.")
        gz = ", compression='gzip'" if head[:2] == b"\x1f\x8b" else ""
        if text[:1] in (b"{", b"["):
            return f"read_json_auto('{path}'{gz})"
        lines = [] if gz else path.open("rb").read(20_000).decode("utf-8", "replace").splitlines()[:30]
        notes = max((n for n, line in enumerate(lines[:-1], 1) if not line.strip()), default=0)  # a description, then the table
        return f"read_csv('{path}', sample_size=200000, skip={notes}{gz})"

    def duck():
        db = duckdb.connect()
        db.execute("SET TimeZone = 'UTC'")
        return db

    return MAX_ROWS, duck, fetch, re, reader, tidy


@app.cell(hide_code=True)
def _(ade_lab, duck, fetch, mo, own_form, reader, tidy):
    mo.stop(own_form.value is None)
    own_columns, own_source, own_name, own_time = [], None, tidy(own_form.value["name"] or "my_data"), None
    try:
        own_source = reader(fetch(own_form.value["where"]))
        _db = duck()
        own_columns = [r[:2] for r in _db.execute(f"DESCRIBE SELECT * FROM {own_source}").fetchall()]
        _times = [c for c, t in own_columns if t.startswith(("DATE", "TIMESTAMP"))]
        for _c, _t in own_columns:  # text that is really a date
            if _t == "VARCHAR":
                _q = '"' + _c.replace('"', '""') + '"'
                _all, _good = _db.execute(
                    f"SELECT count({_q}), count(TRY_CAST({_q} AS TIMESTAMP)) FROM (SELECT {_q} FROM {own_source} LIMIT 2000)"
                ).fetchone()
                if _all and _good > 0.9 * _all:
                    _times.append(_c)
        _out = [mo.ui.table(_db.execute(f"SELECT * FROM {own_source} LIMIT 5").df(), selection=None)]
        if _times:
            own_time = mo.ui.dropdown(_times, value=_times[0], label="the column that says when")
            _out.append(own_time)
        else:
            _out.append(ade_lab.fail("No column here holds a date or a time, so it cannot be split into days. Choose other data."))
    except Exception as _err:
        _out = [ade_lab.fail(f"Could not read it. {str(_err).splitlines()[0][:300]}")]
    mo.vstack(_out)
    return own_columns, own_name, own_source, own_time


@app.cell(hide_code=True)
def _(mo, own_name, own_time):
    mo.stop(own_time is None)
    own_btn = mo.ui.run_button(label=f"Load it as own.{own_name}")
    own_btn
    return (own_btn,)


@app.cell(hide_code=True)
def _(MAX_ROWS, ade_lab, conn, duck, mo, own_btn, own_columns, own_name, own_source, own_time, re, tidy):
    mo.stop(not own_btn.value)

    def _kind(t: str) -> str:
        if re.fullmatch(r"U?(TINY|SMALL|BIG)?INT(EGER)?", t):
            return "numeric" if t == "UBIGINT" else "bigint"
        if t.startswith(("DECIMAL", "HUGEINT", "UHUGEINT")):
            return "numeric"
        return {"DOUBLE": "double precision", "FLOAT": "double precision", "BOOLEAN": "boolean", "DATE": "date"}.get(
            t, "timestamptz" if t.startswith("TIMESTAMP") else "text"
        )

    _names, _select, _ddl = [], [], []
    for _c, _t in own_columns:
        _new, _q = tidy(_c, _names), '"' + _c.replace('"', '""') + '"'
        _is_time = _c == own_time.value
        _pg = "timestamptz" if _is_time else _kind(_t)
        _names.append(_new)
        _ddl.append(f'"{_new}" {_pg}')
        _select.append(
            f"strftime(TRY_CAST({_q} AS TIMESTAMP), '%Y-%m-%d %H:%M:%S.%f+00')" if _pg == "timestamptz" else f"CAST({_q} AS VARCHAR)"
        )
    _when = '"' + own_time.value.replace('"', '""') + '"'
    _time = _names[[c for c, _ in own_columns].index(own_time.value)]
    try:
        _db = duck()
        _all, _dated = _db.execute(f"SELECT count(*), count(TRY_CAST({_when} AS TIMESTAMP)) FROM {own_source}").fetchone()
        if _all > MAX_ROWS:
            raise ValueError(f"It has {_all:,} rows. Take a piece with fewer than {MAX_ROWS:,}.")
        _db.execute(
            f"COPY (SELECT {', '.join(_select)} FROM {own_source} WHERE TRY_CAST({_when} AS TIMESTAMP) IS NOT NULL) "
            "TO '/tmp/capstone_load.csv' (HEADER false)"
        )
        with conn.transaction(), conn.cursor() as _cur:
            _cur.execute("CREATE SCHEMA IF NOT EXISTS own")
            _cur.execute(f"DROP TABLE IF EXISTS own.{own_name}")
            for _old in ("raw", "clean"):  # the pipeline's copies of an earlier load, whose columns may differ
                _cur.execute(f"DROP TABLE IF EXISTS capstone.{own_name}_{_old}")
            _cur.execute(f"CREATE TABLE own.{own_name} ({', '.join(_ddl)})")
            with open("/tmp/capstone_load.csv", "rb") as _f, _cur.copy(f"COPY own.{own_name} FROM STDIN (FORMAT csv)") as _copy:
                while _chunk := _f.read(1 << 20):
                    _copy.write(_chunk)
        _day = f"(\"{_time}\" AT TIME ZONE 'UTC')::date"
        _first, _last, _middle = conn.execute(
            f"SELECT min({_day}), max({_day}), percentile_disc(0.5) WITHIN GROUP (ORDER BY {_day}) FROM own.{own_name}"
        ).fetchone()
        _lost = f" {_all - _dated:,} rows had no readable `{_time}` and were left out." if _all > _dated else ""
        _out = mo.vstack(
            [
                ade_lab.ok(f"`own.{own_name}` holds **{_dated:,} rows**, from {_first} to {_last}.{_lost}"),
                mo.md(
                    f"""
**1 · In `capstone_daily.py`, replace the three lines under YOUR DATA with these:**

```python
SOURCE = "own.{own_name}"
TIME = "{_time}"
FIRST_DAY, LAST_DAY = "{_first}", "{_last}"
```

**2 · Save, wait 15 seconds, and run a day from the middle of your data:**

```bash
docker compose exec airflow-scheduler airflow backfill create --dag-id capstone_daily --from-date {_middle} --to-date {_middle} --reprocess-behavior completed
```

Your columns: {", ".join(f"`{n}`" for n in _names)}
"""
                ),
            ]
        )
    except Exception as _err:
        _out = ade_lab.fail(f"Could not load it. {str(_err).splitlines()[0][:300]}")
    _out
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2 · Your daily table

    Run your pipeline first, then press **Look again**.
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    look_btn = mo.ui.run_button(label="Look again")
    return (look_btn,)


@app.cell(hide_code=True)
def _(ade_lab, conn, look_btn, mo):
    look_btn.value
    _names = [
        r[0]
        for r in conn.execute(
            "SELECT relname FROM pg_class WHERE relnamespace = to_regnamespace('capstone') AND relkind = 'r' "
            "AND relname !~ '_(raw|clean)$' ORDER BY oid"
        ).fetchall()
    ]
    table_dd = mo.ui.dropdown(_names, value=_names[-1] if _names else None, label="table: capstone.")
    mo.vstack(
        [mo.hstack([table_dd, look_btn], justify="start")]
        + ([] if _names else [ade_lab.warn("No daily table yet. Run your pipeline for one day, then press **Look again**.")])
    )
    return (table_dd,)


@app.cell(hide_code=True)
def _(conn, look_btn, mo, table_dd):
    import pandas as pd
    from psycopg import sql

    look_btn.value
    mo.stop(table_dd.value is None)
    _cur = conn.execute(sql.SQL("SELECT * FROM capstone.{}").format(sql.Identifier(table_dd.value)))
    daily = pd.DataFrame(_cur.fetchall(), columns=[c.name for c in _cur.description])
    for _c in daily.columns:
        if _c != "day" and daily[_c].map(lambda v: hasattr(v, "as_tuple")).any():  # Postgres numeric
            daily[_c] = daily[_c].astype(float)
    daily["day"] = daily["day"].astype(str)
    mo.ui.table(daily, selection=None)
    return (daily,)


@app.cell(hide_code=True)
def _(daily, mo):
    _columns = [c for c in daily.columns if c != "day"]
    _numbers = [c for c in _columns if daily[c].dtype.kind in "if"]
    _days = sorted(daily["day"].unique())
    mo.stop(not _days or not _numbers, mo.md("*Add a number to `ANSWER`, and run a day, to draw a chart.*"))
    y_dd = mo.ui.dropdown(_numbers, value=_numbers[-1], label="bar length")
    # with one row per day the bars are the days; with more, they are the first column that is not the bar length
    _bars = ["day"] if daily["day"].is_unique else [c for c in _columns if c != _numbers[-1]] + [_numbers[-1]]
    x_dd = mo.ui.dropdown(_bars, value=_bars[0], label="one bar for each")
    day_dd = mo.ui.dropdown(_days, value=_days[-1], label="day")
    top_sl = mo.ui.slider(5, 30, value=10, label="how many bars", show_value=True)
    mo.hstack([y_dd, x_dd] + ([] if _bars == ["day"] else [day_dd, top_sl]), justify="start", wrap=True)
    return day_dd, top_sl, x_dd, y_dd


@app.cell(hide_code=True)
def _(ade_lab, alt, daily, day_dd, top_sl, x_dd, y_dd):
    _rows = daily if x_dd.value == "day" else daily[daily["day"] == day_dd.value]
    if _rows[x_dd.value].dtype.kind == "M":  # times, as readable labels
        _rows = _rows.assign(**{x_dd.value: _rows[x_dd.value].dt.strftime("%Y-%m-%d %H:%M")})
    _text = x_dd.value != "day" and daily[x_dd.value].dtype.kind not in "ifM"
    if _text:  # names: the biggest first. Hours, days and other numbers stay in their own order, all of them.
        _rows = _rows.nlargest(top_sl.value, y_dd.value)
    ade_lab.look(
        alt.Chart(_rows)
        .mark_bar(color=ade_lab.TEAL)
        .encode(
            x=alt.X(f"{y_dd.value}:Q"),
            y=alt.Y(f"{x_dd.value}:N", sort="-x" if _text else "ascending"),
            tooltip=list(_rows.columns),
        )
        .properties(width=560)
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3 · Prove it is reliable

    **Run it twice.** Press **Remember this table**, run the same day again, then press **Compare**.

    **Break it on purpose.** Set `KEEP` back to `TRUE`, run the same day, and look at `check_day` in Airflow: it should be red.
    Press **Compare** again: your table should still hold the good numbers. Then put `KEEP` back.
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    keep_btn = mo.ui.run_button(label="Remember this table")
    compare_btn = mo.ui.run_button(label="Compare")
    mo.hstack([keep_btn, compare_btn], justify="start")
    return compare_btn, keep_btn


@app.cell(hide_code=True)
def _(Path, ade_lab, compare_btn, conn, json, keep_btn, mo, table_dd):
    from psycopg import sql as _sql

    _file = Path(__file__).parent / "capstone_before.json"
    mo.stop(not (keep_btn.value or compare_btn.value), mo.md("*Nothing compared yet.*"))
    mo.stop(table_dd.value is None, ade_lab.warn("No daily table yet: run your pipeline first."))
    _now = sorted(
        r[0] for r in conn.execute(_sql.SQL("SELECT t::text FROM capstone.{} t").format(_sql.Identifier(table_dd.value))).fetchall()
    )
    if keep_btn.value:
        _file.write_text(json.dumps({"table": table_dd.value, "rows": _now}))
        _out = ade_lab.note(f"Remembered `capstone.{table_dd.value}`: **{len(_now):,} rows**. Now run the same day again.")
    elif not _file.exists():
        _out = ade_lab.warn("Press **Remember this table** first.")
    else:
        _before = json.loads(_file.read_text())
        if _before["table"] != table_dd.value:
            _out = ade_lab.warn(f"You remembered `capstone.{_before['table']}`. Choose it above, or remember this one.")
        elif _before["rows"] == _now:
            _out = ade_lab.ok(f"**The same table.** All {len(_now):,} rows are identical to the ones you remembered.")
        else:
            _new = len(set(_now) - set(_before["rows"]))
            _gone = len(set(_before["rows"]) - set(_now))
            _out = ade_lab.fail(
                f"**The table changed.** It had {len(_before['rows']):,} rows and now has {len(_now):,}: {_new:,} new or "
                f"different, {_gone:,} gone. (Running another day adds rows. Running the same day again should not.)"
            )
    _out
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Start over

    Drops every table your pipeline made. Your pipeline file, the raw trips and any data you loaded stay as they are.
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    reset_btn = mo.ui.run_button(label="Drop my capstone tables", kind="danger")
    reset_btn
    return (reset_btn,)


@app.cell(hide_code=True)
def _(ade_lab, conn, mo, reset_btn):
    mo.stop(not reset_btn.value)
    conn.execute("DROP SCHEMA IF EXISTS capstone CASCADE")
    ade_lab.ok("Dropped. Run your pipeline again to rebuild them, then press **Look again**.")
    return


if __name__ == "__main__":
    app.run()
