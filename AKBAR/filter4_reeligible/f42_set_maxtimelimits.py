"""
=======================================================================
AKBAR - EU261 TIME-LIMIT CALCULATION (MAX COUNTRY RULE)
=======================================================================

RULE
----
For every leg take the limits of three countries:
    FromAirport country, ToAirport country, Airline country
TimeLimitL1 = MAX LimitL1 over the three countries and ALL legs
TimeLimitL2 = MAX LimitL2 over the three countries and ALL legs

A single flight (IsSingleFlight = 1) has one leg, so the same
calculation covers single and connecting flights.

    IsTimeLimitL{1,2} = REFERENCE_DATE <= JourneyDate + TimeLimitL{1,2}

JourneyDate is the DepartureDate of the first leg (lowest LegNo).

A connection with no limit in any of its countries gets
TimeLimit = NULL and IsTimeLimit = FALSE.

UPDATE BEHAVIOUR
----------------
Only rows with EUEligible IS TRUE are written. All legs of a
connection are read, including legs that are not eligible.
A connection with a missing LegNo or DepartureDate is skipped and its
eligible rows are set to NULL.
=======================================================================
"""

import time
import tempfile
from pathlib import Path

import duckdb
import pandas as pd

DB_PATH = r"C:\DuckDB\my_db.duckdb"
THREADS = 8
MEMORY_LIMIT = "12GB"
TEMP_DIR = Path(tempfile.gettempdir()) / "duckdb_temp"
SOURCE_TABLE = "TA_STANDARD_AKBAR_V2VF_EU"

REFERENCE_DATE = pd.Timestamp("2027-01-01")

OUTPUT_COLUMNS = {
    "IsTimeLimitL1": "BOOLEAN",
    "IsTimeLimitL2": "BOOLEAN",
    "TimeLimitL1": "DOUBLE",
    "TimeLimitL2": "DOUBLE",
}


def log(msg: str) -> None:
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}", flush=True)


def get_connection() -> duckdb.DuckDBPyConnection:
    TEMP_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(DB_PATH)
    con.execute(f"SET threads = {THREADS}")
    con.execute(f"SET memory_limit = '{MEMORY_LIMIT}'")
    con.execute("SET preserve_insertion_order = false")
    con.execute(f"SET temp_directory = '{TEMP_DIR}'")
    return con


# ────────────────────────────────────────────────
# DATA LOADING
# ────────────────────────────────────────────────
def load_legs(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """
    One row per leg of every eligible connection, with the MAX limit of
    its departure, arrival and airline country (NULL if none is found).
    Reference tables are grouped first so duplicates cannot multiply legs.
    """
    log("Loading legs...")

    skipped = con.execute(f"""
        SELECT COUNT(*) FROM {SOURCE_TABLE}
        WHERE EUEligible IS TRUE AND ConnectionID IS NULL
    """).fetchone()[0]
    if skipped:
        log(f"WARNING: skipping {skipped:,} row(s) with NULL ConnectionID")

    return con.execute(f"""
        WITH limits AS (
            SELECT UPPER(TRIM(Country)) AS country,
                   MAX(LimitL1)::DOUBLE AS l1,
                   MAX(LimitL2)::DOUBLE AS l2
            FROM TIME_LIMITS
            GROUP BY 1
        ),
        airport AS (
            SELECT UPPER(TRIM(a.CodeIataAirport)) AS code,
                   MAX(l.l1) AS l1, MAX(l.l2) AS l2
            FROM AIRPORTS a
            JOIN limits l ON UPPER(TRIM(a.NameCountry)) = l.country
            GROUP BY 1
        ),
        airline AS (
            SELECT UPPER(TRIM(a.IataCode)) AS code,
                   MAX(l.l1) AS l1, MAX(l.l2) AS l2
            FROM AIRLINES a
            JOIN limits l ON UPPER(TRIM(a.Country)) = l.country
            GROUP BY 1
        )
        SELECT
            t.ConnectionID,
            t.LegNo,
            t.DepartureDate,
            UPPER(TRIM(t.AirlineCode))      AS AirlineCode,
            al.code IS NOT NULL             AS airline_found,
            GREATEST(dep.l1, arr.l1, al.l1) AS LimitL1,
            GREATEST(dep.l2, arr.l2, al.l2) AS LimitL2
        FROM {SOURCE_TABLE} t
        LEFT JOIN airport dep ON UPPER(TRIM(t.FromAirport)) = dep.code
        LEFT JOIN airport arr ON UPPER(TRIM(t.ToAirport))   = arr.code
        LEFT JOIN airline al  ON UPPER(TRIM(t.AirlineCode)) = al.code
        WHERE t.ConnectionID IN (
            SELECT ConnectionID FROM {SOURCE_TABLE}
            WHERE EUEligible IS TRUE AND ConnectionID IS NOT NULL
        )
    """).df()


# ────────────────────────────────────────────────
# BUSINESS LOGIC
# ────────────────────────────────────────────────
def _add_years(dates: pd.Series, years: pd.Series) -> pd.Series:
    """Calendar-exact date + N years (leap-safe), NaT where there is no limit."""
    months = (years * 12).round()
    out = pd.Series(pd.NaT, index=dates.index, dtype="datetime64[ns]")
    for m in months[months > 0].unique():
        mask = months.eq(m)
        out.loc[mask] = dates.loc[mask] + pd.DateOffset(months=int(m))
    return out


def calculate_time_limits(legs: pd.DataFrame) -> pd.DataFrame:
    legs = legs.copy()
    legs["LegNo"] = pd.to_numeric(legs["LegNo"], errors="coerce")
    legs["DepartureDate"] = pd.to_datetime(
        legs["DepartureDate"], errors="coerce"
    ).dt.normalize()

    # One bad leg invalidates the whole connection.
    bad = legs["LegNo"].isna() | legs["DepartureDate"].isna()
    if bad.any():
        bad_ids = legs.loc[bad, "ConnectionID"].unique()
        log(f"WARNING: skipping {len(bad_ids):,} connection(s) with a missing "
            f"LegNo or DepartureDate")
        legs = legs[~legs["ConnectionID"].isin(bad_ids)]

    missing = sorted(legs.loc[~legs["airline_found"], "AirlineCode"].dropna().unique())
    if missing:
        log(f"WARNING: no airline country limit for {len(missing):,} code(s): "
            f"{', '.join(missing[:20])}")

    agg = (
        legs.sort_values(["ConnectionID", "LegNo"], kind="stable")
        .groupby("ConnectionID", sort=False)
        .agg(
            JourneyDate=("DepartureDate", "first"),
            TimeLimitL1=("LimitL1", "max"),
            TimeLimitL2=("LimitL2", "max"),
        )
    )

    for level in ("L1", "L2"):
        deadline = _add_years(agg["JourneyDate"], agg[f"TimeLimit{level}"])
        agg[f"IsTimeLimit{level}"] = REFERENCE_DATE <= deadline

    return agg.reset_index()[["ConnectionID", *OUTPUT_COLUMNS]]


# ────────────────────────────────────────────────
# DATABASE UPDATE
# ────────────────────────────────────────────────
def write_time_limits(con: duckdb.DuckDBPyConnection, updates: pd.DataFrame) -> None:
    for name, sql_type in OUTPUT_COLUMNS.items():
        con.execute(
            f"ALTER TABLE {SOURCE_TABLE} ADD COLUMN IF NOT EXISTS {name} {sql_type}"
        )

    reset = ", ".join(f"{c} = NULL" for c in OUTPUT_COLUMNS)
    assign = ", ".join(f"{c} = u.{c}" for c in OUTPUT_COLUMNS)

    con.register("temp_updates", updates)
    try:
        con.execute("BEGIN")
        con.execute(f"UPDATE {SOURCE_TABLE} SET {reset} WHERE EUEligible IS TRUE")
        con.execute(f"""
            UPDATE {SOURCE_TABLE} AS t
               SET {assign}
              FROM temp_updates u
             WHERE t.ConnectionID = u.ConnectionID
               AND t.EUEligible IS TRUE
        """)
        con.execute("COMMIT")
        log("Committed successfully")
    except Exception:
        con.execute("ROLLBACK")
        log("UPDATE failed - rolled back")
        raise
    finally:
        con.unregister("temp_updates")


# ────────────────────────────────────────────────
# MAIN
# ────────────────────────────────────────────────
def main():
    start = time.time()
    log("Starting process")

    con = get_connection()
    try:
        legs = load_legs(con)
        if legs.empty:
            log("No data to process")
            return

        log(f"Loaded {len(legs):,} legs")
        updates = calculate_time_limits(legs)
        write_time_limits(con, updates)
        log(f"Updated {len(updates):,} connection(s)")
        log(f"Finished in {time.time() - start:.2f} seconds")
    finally:
        con.close()


if __name__ == "__main__":
    main()