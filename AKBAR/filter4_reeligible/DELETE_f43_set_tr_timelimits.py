"""
=======================================================================
AKBAR - TURKISH AIRLINE TIME LIMIT CALCULATION (PANDAS)
=======================================================================

PURPOSE
-------
Identify EU-eligible flights/connections that qualify for Turkish
airline time limits and calculate whether the time limits are valid
on the configured reference date.


REFERENCE CONFIGURATION
-----------------------
Reference date:
    2027-01-01

Turkish airline time limits:
    TimeLimitL1 = 2 years
    TimeLimitL2 = 2 years

Turkish airlines:
    AIRLINES.Country = 'Turkey'

EU airports:
    CodeIso2Country IS NOT NULL
    CodeIso2Country NOT IN ('TR', 'MA')

DISRUPTION DETECTION
--------------------
A leg is disrupted when:

    Status = CANCEL
    Status = CANCEL IN ADVANCE
    Status = DIVERSION
    Status = DELAY
    IsMissConnection = TRUE

The FIRST disrupted leg is determined by the lowest LegNo.

SINGLE-FLIGHT RULE
------------------
IsSingleFlight = 1:
    EUEligible = TRUE
    FromAirport = NonEU
    AirlineCode = Turkish airline

CONNECTING-FLIGHT RULE
----------------------
IsSingleFlight = 0:
    EUEligible = TRUE
    LegNo = 1 departs from NonEU
    First disrupted leg is operated by a Turkish airline

DEPARTURE DATE
--------------
The earliest leg's DepartureDate is used as the connection's
reference departure date.

TIME-LIMIT CALCULATION
----------------------
Deadline = DepartureDate + 2 calendar years

IsTimeLimitL1 = REFERENCE_DATE <= Deadline
IsTimeLimitL2 = REFERENCE_DATE <= Deadline

UPDATE BEHAVIOUR
----------------
    matching eligible rows -> IsTimeLimitL1/L2 by date, TimeLimitL1/L2 = 2
    all other rows         -> kept as previous
=======================================================================
"""

import logging
import time
from typing import FrozenSet

import duckdb
import pandas as pd


# ==============================================================
# CONFIGURATION
# ==============================================================

DB_PATH = r"C:\DuckDB\my_db.duckdb"
TARGET_TABLE = "TA_STANDARD_AKBAR_V2VF_EU"

TR_LIMIT_L1_YEARS = 2
TR_LIMIT_L2_YEARS = 2

REFERENCE_DATE = pd.Timestamp("2027-01-01")

DISRUPTED_STATUSES = frozenset({
    "CANCEL",
    "DIVERSION",
    "DELAY",
    "CANCEL IN ADVANCE",
})

logger = logging.getLogger(__name__)


# ==============================================================
# LOGGING
# ==============================================================

def log(msg: str) -> None:
    print(
        f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}",
        flush=True
    )


# ==============================================================
# NORMALIZATION
# ==============================================================

def normalize_code(series: pd.Series) -> pd.Series:
    return (
        series.astype("string")
        .str.strip()
        .str.upper()
    )


def to_boolean(series: pd.Series) -> pd.Series:
    """
    Convert Boolean, numeric or string values into pandas
    nullable Boolean values.
    """
    text = series.astype("string").str.strip().str.upper()

    result = pd.Series(
        pd.NA,
        index=series.index,
        dtype="boolean"
    )

    result[text.isin(["TRUE", "1", "1.0", "YES"])] = True
    result[text.isin(["FALSE", "0", "0.0", "NO"])] = False

    return result


# ==============================================================
# REFERENCE DATA
# ==============================================================

def load_reference_data(con):
    # Turkish airlines
    tr_rows = con.execute("""
        SELECT IataCode
        FROM AIRLINES
        WHERE Country = 'Turkey'
    """).fetchall()

    tr_airlines: FrozenSet[str] = frozenset(
        str(r[0]).strip().upper()
        for r in tr_rows
        if r[0] is not None
    )

    # EU airports - existing reference logic
    eu_rows = con.execute("""
        SELECT CodeIataAirport
        FROM AIRPORTS
        WHERE CodeIso2Country IS NOT NULL
          AND CodeIso2Country NOT IN ('TR', 'MA')
    """).fetchall()

    eu_airports: FrozenSet[str] = frozenset(
        str(r[0]).strip().upper()
        for r in eu_rows
        if r[0] is not None
    )

    log(f"Loaded {len(tr_airlines):,} TR airlines")
    log(f"Loaded {len(eu_airports):,} EU airports")

    return tr_airlines, eu_airports


# ==============================================================
# PREPARE SOURCE DATA
# ==============================================================

def prepare_data(df: pd.DataFrame, has_single: bool) -> pd.DataFrame:

    df["ConnectionID"] = df["ConnectionID"].astype("string")

    df["LegNo"] = pd.to_numeric(
        df["LegNo"],
        errors="coerce"
    )

    df["DepartureDate"] = pd.to_datetime(
        df["DepartureDate"],
        errors="coerce"
    ).dt.normalize()

    df["FromAirport"] = normalize_code(df["FromAirport"])
    df["AirlineCode"] = normalize_code(df["AirlineCode"])
    df["Status"] = normalize_code(df["Status"])

    df["IsMissConnection"] = (
        to_boolean(df["IsMissConnection"])
        .fillna(False)
    )

    if has_single:
        df["IsSingleFlight"] = (
            to_boolean(df["IsSingleFlight"])
            .fillna(False)
        )
    else:
        # Same fallback as the original SQL implementation.
        df["IsSingleFlight"] = (
            df.groupby("ConnectionID")["ConnectionID"]
            .transform("size")
            .eq(1)
        )

    return df


# ==============================================================
# CALCULATE TR TIME-LIMIT CONNECTIONS
# ==============================================================

def calculate_time_limits(
    df: pd.DataFrame,
    tr_airlines: FrozenSet[str],
    eu_airports: FrozenSet[str],
) -> pd.DataFrame:

    log("Preparing disruption flags...")

    df["IsDisrupted"] = (
        df["Status"].isin(DISRUPTED_STATUSES)
        | df["IsMissConnection"]
    )

    # ----------------------------------------------------------
    # FIRST LEG PER CONNECTION
    # ----------------------------------------------------------

    ordered = df.sort_values(
        ["ConnectionID", "LegNo"],
        kind="stable"
    )

    # Match DuckDB arg_min(value, LegNo): rows with a NULL LegNo or a
    # NULL value are skipped. groupby().first() skips NULL values.
    ordered.loc[
        ordered["LegNo"].isna(), ["DepartureDate", "AirlineCode"]
    ] = pd.NA

    first_leg = (
        ordered
        .groupby("ConnectionID", as_index=False)["DepartureDate"]
        .first()
    )

    # ----------------------------------------------------------
    # FIRST DISRUPTED LEG PER CONNECTION
    # ----------------------------------------------------------

    first_disrupted = (
        ordered.loc[ordered["IsDisrupted"]]
        .groupby("ConnectionID", as_index=False)["AirlineCode"]
        .first()
        .rename(columns={"AirlineCode": "DisruptedAirline"})
    )

    # ----------------------------------------------------------
    # SINGLE-FLIGHT HITS
    # ----------------------------------------------------------

    # SQL NOT IN does not match NULL airport values.
    single_mask = (
        df["IsSingleFlight"]
        & df["FromAirport"].notna()
        & ~df["FromAirport"].isin(eu_airports)
        & df["AirlineCode"].isin(tr_airlines)
    )

    single_hits = set(
        df.loc[single_mask, "ConnectionID"].dropna()
    )

    # ----------------------------------------------------------
    # CONNECTING-FLIGHT HITS
    # ----------------------------------------------------------

    # Find connections whose first disrupted leg belongs to
    # a Turkish airline.

    tr_disrupted = set(
        first_disrupted.loc[
            first_disrupted["DisruptedAirline"].isin(tr_airlines),
            "ConnectionID"
        ]
    )

    multi_mask = (
        ~df["IsSingleFlight"]
        & df["LegNo"].eq(1)
        & df["FromAirport"].notna()
        & ~df["FromAirport"].isin(eu_airports)
        & df["ConnectionID"].isin(tr_disrupted)
    )

    multi_hits = set(
        df.loc[multi_mask, "ConnectionID"].dropna()
    )

    # ----------------------------------------------------------
    # COMBINE HITS
    # ----------------------------------------------------------

    hit_connections = single_hits | multi_hits

    log(f"Single-flight hits: {len(single_hits):,}")
    log(f"Connecting-flight hits: {len(multi_hits):,}")
    log(f"Total TR connections: {len(hit_connections):,}")

    if not hit_connections:
        return pd.DataFrame(
            columns=[
                "ConnectionID",
                "IsTimeLimitL1",
                "IsTimeLimitL2",
            ]
        )

    # ----------------------------------------------------------
    # DEPARTURE DATE (FIRST LEG)
    # ----------------------------------------------------------

    hit_dates = first_leg.loc[
        first_leg["ConnectionID"].isin(hit_connections)
    ].copy()

    # ----------------------------------------------------------
    # CALCULATE DEADLINES
    # ----------------------------------------------------------

    deadline_l1 = (
        hit_dates["DepartureDate"]
        + pd.DateOffset(years=TR_LIMIT_L1_YEARS)
    )

    deadline_l2 = (
        hit_dates["DepartureDate"]
        + pd.DateOffset(years=TR_LIMIT_L2_YEARS)
    )

    hit_dates["IsTimeLimitL1"] = (
        REFERENCE_DATE <= deadline_l1
    ).astype("boolean")

    hit_dates["IsTimeLimitL2"] = (
        REFERENCE_DATE <= deadline_l2
    ).astype("boolean")

    # NULL departure dates produce NULL time-limit flags,
    # consistent with SQL comparison against NULL.

    hit_dates.loc[
        hit_dates["DepartureDate"].isna(),
        ["IsTimeLimitL1", "IsTimeLimitL2"]
    ] = pd.NA

    return hit_dates[
        [
            "ConnectionID",
            "IsTimeLimitL1",
            "IsTimeLimitL2",
        ]
    ]


# ==============================================================
# BUILD ROW-LEVEL UPDATE DATA
# ==============================================================

def build_update_data(
    df: pd.DataFrame,
    connection_results: pd.DataFrame,
) -> pd.DataFrame:

    if connection_results.empty:
        return pd.DataFrame(
            columns=[
                "_rid",
                "IsTimeLimitL1",
                "IsTimeLimitL2",
            ]
        )

    # Apply connection-level result to every eligible row.
    result = df.loc[
        df["IsEligible"], ["_rid", "ConnectionID"]
    ].merge(
        connection_results,
        on="ConnectionID",
        how="inner",
        validate="many_to_one"
    )

    return result[
        [
            "_rid",
            "IsTimeLimitL1",
            "IsTimeLimitL2",
        ]
    ]


# ==============================================================
# UPDATE DUCKDB TARGET TABLE
# ==============================================================

def update_target(con, update_df: pd.DataFrame):

    con.execute("BEGIN TRANSACTION")

    try:
        if not update_df.empty:
            con.register("_pandas_results", update_df)
            con.execute(f"""
                UPDATE {TARGET_TABLE} AS t
                SET
                    IsTimeLimitL1 = r.IsTimeLimitL1,
                    IsTimeLimitL2 = r.IsTimeLimitL2,
                    TimeLimitL1 = {TR_LIMIT_L1_YEARS},
                    TimeLimitL2 = {TR_LIMIT_L2_YEARS}
                FROM _pandas_results AS r
                WHERE t.rowid = r._rid
            """)
            con.unregister("_pandas_results")

        con.execute("COMMIT")

    except Exception:
        con.execute("ROLLBACK")
        log("UPDATE failed - rolled back")
        raise

    log(f"TR time limits given to {len(update_df):,} row(s)")


# ==============================================================
# MAIN
# ==============================================================

def apply_tr_time_limits():

    start = time.time()

    con = duckdb.connect(DB_PATH)

    try:
        log("Starting Turkish airline time-limit calculation")

        # Create the output columns if they do not exist yet.
        for name, sql_type in (
            ("IsTimeLimitL1", "BOOLEAN"),
            ("IsTimeLimitL2", "BOOLEAN"),
            ("TimeLimitL1", "BIGINT"),
            ("TimeLimitL2", "BIGINT"),
        ):
            con.execute(
                f"ALTER TABLE {TARGET_TABLE} "
                f"ADD COLUMN IF NOT EXISTS {name} {sql_type}"
            )

        # Check target columns.
        cols = {
            r[0]
            for r in con.execute(
                f"DESCRIBE {TARGET_TABLE}"
            ).fetchall()
        }

        required = {
            "ConnectionID",
            "LegNo",
            "DepartureDate",
            "FromAirport",
            "AirlineCode",
            "Status",
            "IsMissConnection",
            "EUEligible",
        }

        missing = required - cols

        if missing:
            raise ValueError(
                f"Missing target columns: {sorted(missing)}"
            )

        has_single = "IsSingleFlight" in cols

        if not has_single:
            log(
                "WARNING: IsSingleFlight column not found. "
                "Using leg count as fallback."
            )

        # Load reference data.
        tr_airlines, eu_airports = load_reference_data(con)

        if not tr_airlines:
            raise ValueError("No Turkish airlines loaded")

        # Read all legs of connections with an eligible row.
        # rowid is retained to update the original rows.
        select_columns = [
            "rowid AS _rid",
            "ConnectionID",
            "LegNo",
            "DepartureDate",
            "FromAirport",
            "AirlineCode",
            "Status",
            "IsMissConnection",
        ]

        if has_single:
            select_columns.append("IsSingleFlight")

        select_columns.append("EUEligible")

        query = f"""
            SELECT {", ".join(select_columns)},
                   EUEligible IS TRUE AS IsEligible
            FROM {TARGET_TABLE}
            WHERE ConnectionID IN (
                SELECT ConnectionID
                FROM {TARGET_TABLE}
                WHERE EUEligible IS TRUE
                  AND ConnectionID IS NOT NULL
            )
        """

        log("Reading connections from DuckDB...")

        df = con.execute(query).df()

        log(f"Read {len(df):,} rows")

        if df.empty:
            log("No eligible rows found")
            update_target(con, df)
            return

        # Prepare source data.
        df = prepare_data(df, has_single)

        # Calculate connection-level time limits.
        connection_results = calculate_time_limits(
            df,
            tr_airlines,
            eu_airports
        )

        # Build row-level update.
        update_df = build_update_data(
            df,
            connection_results
        )

        # Update target table.
        update_target(con, update_df)

        log(
            f"Finished in {time.time() - start:.2f} seconds"
        )

    finally:
        con.close()


# ==============================================================
# ENTRY POINT
# ==============================================================

if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s"
    )

    apply_tr_time_limits()