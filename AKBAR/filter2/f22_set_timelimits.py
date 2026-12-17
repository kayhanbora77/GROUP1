import time
import tempfile
from pathlib import Path
from typing import Optional

import duckdb
import pandas as pd

# ────────────────────────────────────────────────
# CONFIG
# ────────────────────────────────────────────────
DB_PATH = r"C:\DuckDB\my_db.duckdb"
THREADS = 8
MEMORY_LIMIT = "12GB"
TEMP_DIR = Path(tempfile.gettempdir()) / "duckdb_temp"
SOURCE_TABLE = "TA_STANDARD_AKBAR_V2"

# ────────────────────────────────────────────────
# CONSTANTS
# ────────────────────────────────────────────────
SPECIAL_NON_EU_TIME_LIMITS = {
    "BA": (6, 6),
    "TK": (2, 2),
    "PC": (2, 2),
    "JU": (2, 2),
    "FH": (2, 2),
    "VF": (2, 2),
    "VS": (6, 6),
    "XQ": (2, 2),
}

SPECIAL_L1_MAP = {code: lim[0] for code, lim in SPECIAL_NON_EU_TIME_LIMITS.items()}
SPECIAL_L2_MAP = {code: lim[1] for code, lim in SPECIAL_NON_EU_TIME_LIMITS.items()}

# Limit used for multi-leg connections that start outside EUAirports on a TR airline
TR_ORIGIN_LIMIT = SPECIAL_NON_EU_TIME_LIMITS["TK"]   # (2, 2)

REFERENCE_DATE = pd.Timestamp("2027-01-01")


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
# REFERENCE SETS
# ────────────────────────────────────────────────
def _code_set(con: duckdb.DuckDBPyConnection, query: str) -> set:
    rows = con.execute(query).fetchall()
    return {str(r[0]).strip().upper() for r in rows if r[0] is not None}


def tr_airlines(con: duckdb.DuckDBPyConnection) -> set:
    """IATA codes of Turkish airlines."""
    codes = _code_set(con, "SELECT IataCode FROM AIRLINES WHERE Country = 'Turkey'")
    log(f"Loaded {len(codes):,} TR airlines")
    return codes


def eu_airports(con: duckdb.DuckDBPyConnection) -> set:
    """IATA codes of EUAirports (same filter as before: country not TR / MA)."""
    codes = _code_set(
        con,
        "SELECT CodeIataAirport FROM AIRPORTS "
        "WHERE CodeIso2Country IS NOT NULL AND CodeIso2Country NOT IN ('TR','MA')",
    )
    log(f"Loaded {len(codes):,} EU airports")
    return codes


# ────────────────────────────────────────────────
# DATA LOADING
# ────────────────────────────────────────────────
def get_eueligible_data(con: duckdb.DuckDBPyConnection) -> Optional[pd.DataFrame]:
    log("Loading EU eligible data...")

    # Count what we are about to skip so it never disappears silently
    null_conn = con.execute(f"""
        SELECT COUNT(*) FROM {SOURCE_TABLE}
        WHERE EUEligible IS TRUE AND ConnectionID IS NULL
    """).fetchone()[0]
    if null_conn:
        log(f"WARNING: skipping {null_conn:,} row(s) with NULL ConnectionID")

    query = f"""
        SELECT
            t.ConnectionID,
            t."LegNo"                               AS "LegNo",
            t.AirlineCode,
            t.DepartureDate,
            t.FromAirport,
            t.IsSingleFlight,
            depAirport.NameCountry                  AS depCountry,
            arrAirport.NameCountry                  AS arrCountry,
            COALESCE(depLimits.LimitL1, 0)::DOUBLE  AS depL1,
            COALESCE(depLimits.LimitL2, 0)::DOUBLE  AS depL2,
            COALESCE(arrLimits.LimitL1, 0)::DOUBLE  AS arrL1,
            COALESCE(arrLimits.LimitL2, 0)::DOUBLE  AS arrL2
        FROM {SOURCE_TABLE} t
        LEFT JOIN AIRPORTS depAirport
            ON t.FromAirport = depAirport.CodeIataAirport
        LEFT JOIN AIRPORTS arrAirport
            ON t.ToAirport = arrAirport.CodeIataAirport
        LEFT JOIN TIME_LIMITS depLimits
            ON depAirport.NameCountry = depLimits.Country
        LEFT JOIN TIME_LIMITS arrLimits
            ON arrAirport.NameCountry = arrLimits.Country
        WHERE t.EUEligible IS TRUE
          AND t.ConnectionID IS NOT NULL       -- NULLs would collapse into one fake group
    """
    df = con.execute(query).df()   # let errors fail the run loudly

    if df.empty:
        log("No EU eligible records found.")
        return None

    df["LegNo"] = pd.to_numeric(df["LegNo"], errors="coerce")
    # One bad leg invalidates the WHOLE connection: dropping single legs would
    # silently change which leg counts as first / last
    bad = df["LegNo"].isna() | df["DepartureDate"].isna()
    if bad.any():
        bad_ids = df.loc[bad, "ConnectionID"].unique()
        log(f"WARNING: skipping {len(bad_ids):,} connection(s) with a missing "
            f"LegNo or DepartureDate")
        df = df[~df["ConnectionID"].isin(bad_ids)]
        if df.empty:
            log("No usable records left.")
            return None

    log(f"Loaded {len(df):,} legs")
    return df


# ────────────────────────────────────────────────
# BUSINESS LOGIC
# ────────────────────────────────────────────────
def _add_years(dates: pd.Series, years: pd.Series) -> pd.Series:
    """Calendar-exact deadline: date + N years (leap-safe), NaT where years == 0."""
    months = (years * 12).round().astype("Int64")
    out = pd.Series(pd.NaT, index=dates.index, dtype="datetime64[ns]")
    ok = months.notna() & (months > 0) & dates.notna()
    out.loc[ok] = [
        d + pd.DateOffset(months=int(m))
        for d, m in zip(dates.loc[ok].dt.normalize(), months.loc[ok])
    ]
    return out


def calculate_timelimits_vectorized(
    df: pd.DataFrame, tr_codes: set, eu_codes: set
) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame(columns=["ConnectionID", "IsTimeLimitL1", "IsTimeLimitL2"])

    df = df.copy()
    limit_cols = ["depL1", "arrL1", "depL2", "arrL2"]
    df[limit_cols] = df[limit_cols].fillna(0.0)

    # Normalise codes so they compare cleanly with the reference sets
    df["AirlineCode"] = df["AirlineCode"].astype("string").str.strip().str.upper()
    df["FromAirport"] = df["FromAirport"].astype("string").str.strip().str.upper()

    # Order by LegNo -> first row is truly leg 1, last row is the final leg.
    legs = df.sort_values(["ConnectionID", "LegNo"], kind="stable", na_position="last")
    first = legs.drop_duplicates("ConnectionID", keep="first").set_index("ConnectionID")

    # Journey date and carrier come from leg 1
    agg = first[["AirlineCode", "DepartureDate"]].copy()

    # EVERY leg is checked: flag German airports on each side of each leg
    legs_dep_de = legs["depCountry"].eq("Germany").fillna(False).astype(bool)
    legs_arr_de = legs["arrCountry"].eq("Germany").fillna(False).astype(bool)
    any_de = (
        (legs_dep_de | legs_arr_de)
        .groupby(legs["ConnectionID"]).any()
        .reindex(agg.index)
    )

    ger_deadline = pd.to_datetime({
        "year":  agg["DepartureDate"].dt.year + 3,
        "month": 12,
        "day":   31,
    })

    has_limit = (
        legs[limit_cols].gt(0).any(axis=1)
        .groupby(legs["ConnectionID"]).any()
        .reindex(agg.index)
    )
    no_limit = ~any_de & ~has_limit

    # ── Multi-leg test: LegNo > 1  OR  more than one row per ConnectionID
    #    OR  IsSingleFlight IS FALSE (NULL does not count)
    by_conn = legs["ConnectionID"]
    has_leg_gt1 = legs["LegNo"].gt(1).groupby(by_conn).any()
    has_many_rows = legs.groupby("ConnectionID").size().gt(1)
    not_single = (
        legs["IsSingleFlight"].astype("boolean").eq(False).fillna(False).astype(bool)
        .groupby(by_conn).any()
    )
    is_multi = (has_leg_gt1 | has_many_rows | not_single).reindex(agg.index).fillna(False)

    # ── TR rule: leg 1 departs outside EUAirports on a TR airline
    first_from = first["FromAirport"]
    tr_rule = (
        is_multi
        & first_from.notna()
        & ~first_from.isin(eu_codes)
        & first["AirlineCode"].isin(tr_codes)
    )
    log(f"TR-origin multi-leg rule applies to {int(tr_rule.sum()):,} connection(s)")

    for level, special, tr_years in (
        ("L1", SPECIAL_L1_MAP, TR_ORIGIN_LIMIT[0]),
        ("L2", SPECIAL_L2_MAP, TR_ORIGIN_LIMIT[1]),
    ):
        max_limit = (
            pd.concat(
                [legs[f"dep{level}"].mask(legs_dep_de, 0.0),
                 legs[f"arr{level}"].mask(legs_arr_de, 0.0)],
                axis=1,
            )
            .max(axis=1)
            .groupby(by_conn).max()
            .reindex(agg.index)
        )
        deadline = _add_years(agg["DepartureDate"], max_limit)

        german = ger_deadline.where(any_de)
        deadline = pd.concat([deadline, german], axis=1).max(axis=1)

        special_deadline = _add_years(
            agg["DepartureDate"], agg["AirlineCode"].map(special).fillna(0.0)
        )
        deadline = deadline.mask(no_limit, special_deadline)

        # TR-origin rule overrides everything: TK limit (2 years)
        tr_deadline = _add_years(
            agg["DepartureDate"],
            pd.Series(float(tr_years), index=agg.index),
        )
        deadline = deadline.mask(tr_rule, tr_deadline)

        agg[f"IsTimeLimit{level}"] = REFERENCE_DATE <= deadline

    return agg.reset_index()[["ConnectionID", "IsTimeLimitL1", "IsTimeLimitL2"]]


# ────────────────────────────────────────────────
# DATABASE UPDATE
# ────────────────────────────────────────────────
def set_time_limits(con: duckdb.DuckDBPyConnection, df_updates: pd.DataFrame) -> None:
    if df_updates.empty:
        log("No updates to apply")
        return

    log(f"Updating {len(df_updates):,} connection groups...")
    con.register("temp_updates", df_updates)
    try:
        con.execute("BEGIN")
        con.execute(f"""
            UPDATE {SOURCE_TABLE}
               SET IsTimeLimitL1 = NULL, IsTimeLimitL2 = NULL
             WHERE EUEligible IS TRUE
        """)
        con.execute(f"""
            UPDATE {SOURCE_TABLE} t
               SET IsTimeLimitL1 = u.IsTimeLimitL1,
                   IsTimeLimitL2 = u.IsTimeLimitL2
              FROM temp_updates u
             WHERE t.ConnectionID = u.ConnectionID
               AND t.EUEligible IS TRUE
        """)
        con.execute("COMMIT")
        log("Committed successfully")
    except Exception:
        con.execute("ROLLBACK")
        log("UPDATE failed — rolled back")
        raise
    finally:
        con.unregister("temp_updates")


# ────────────────────────────────────────────────
# MAIN
# ────────────────────────────────────────────────
def main():
    start_time = time.time()
    log("Starting process")

    con = get_connection()
    try:
        df = get_eueligible_data(con)
        if df is not None:
            tr_codes = tr_airlines(con)
            eu_codes = eu_airports(con)
            df_updates = calculate_timelimits_vectorized(df, tr_codes, eu_codes)
            set_time_limits(con, df_updates)
            log("──────────── DONE ────────────")
            log(f"Updated {len(df_updates):,} connection groups")
            log(f"Processed {len(df):,} legs")
            log(f"Finished in {time.time() - start_time:.2f} seconds")
        else:
            log("No data to process")
    finally:
        con.close()


if __name__ == "__main__":
    main()