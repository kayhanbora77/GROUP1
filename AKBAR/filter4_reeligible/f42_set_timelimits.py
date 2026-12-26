"""
AKBAR - EU261 TIME-LIMIT CALCULATION (single script)

Priority (one rule per ConnectionID, the first match wins):
  1. TURKEY   2 years from JourneyDate
       single flight (IsSingleFlight = 1): departs NonEU on a Turkish airline
       connecting    (IsSingleFlight = 0): LegNo 1 departs NonEU AND the first
                                           disrupted leg is a Turkish airline
  2. GERMANY  any leg departs or arrives in Germany:
              31 December of (JourneyYear + 3)
  3. MAX      MAX LimitL1 / LimitL2 over departure country, arrival country
              and airline country of every leg, added to JourneyDate
              (no limit found: TimeLimit = NULL, IsTimeLimit = FALSE)

JourneyDate  = DepartureDate of the lowest LegNo
IsTimeLimit  = REFERENCE_DATE <= Deadline
NonEU        = airport NOT IN (CodeIso2Country not null and not 'TR' / 'MA')
TimeLimit    = 2 (Turkey), 3 (Germany), configured maximum (MAX)
ExpireDate   = Deadline for L1 / L2 (no limit found: NULL)

Each run first sets the six output columns to NULL on ALL rows, then fills
EUEligible IS TRUE rows. Both steps are in one transaction.
An eligible row with no result (NULL ConnectionID, or a connection with a
missing LegNo / DepartureDate) is set to NULL.
"""

import time

import duckdb
import pandas as pd

DB_PATH = r"C:\DuckDB\my_db.duckdb"
TABLE = "TA_STANDARD_AKBAR_V2VF_EU"
THREADS = 8
MEMORY_LIMIT = "12GB"

REFERENCE_DATE = pd.Timestamp("2027-01-01")
TR_LIMIT_YEARS = 2
GERMANY_YEARS = 3
DISRUPTED_STATUSES = ["CANCEL", "CANCEL IN ADVANCE", "DIVERSION", "DELAY"]

OUTPUT_COLUMNS = {
    "IsTimeLimitL1": "BOOLEAN",
    "IsTimeLimitL2": "BOOLEAN",
    "TimeLimitL1": "DOUBLE",
    "TimeLimitL2": "DOUBLE",
    "ExpireDateL1": "DATE",
    "ExpireDateL2": "DATE",
}


def log(msg: str) -> None:
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}", flush=True)


def clean(s: pd.Series) -> pd.Series:
    return s.astype("string").str.strip().str.upper()


def is_true(s: pd.Series) -> pd.Series:
    """Works for BOOLEAN, numeric and text flags; NULL is False."""
    return clean(s).isin(["TRUE", "1", "1.0", "YES"]).fillna(False).astype(bool)


# ────────────────────────────────────────────────
# LOADING
# ────────────────────────────────────────────────
def load_reference(con):
    """Airport and airline lookups, one row per code."""
    limits = con.execute("SELECT Country, LimitL1, LimitL2 FROM TIME_LIMITS").df()
    limits["country"] = clean(limits["Country"])
    limits = limits.groupby("country")[["LimitL1", "LimitL2"]].max()

    airports = con.execute(
        "SELECT CodeIataAirport, NameCountry, CodeIso2Country FROM AIRPORTS"
    ).df()
    airports["code"] = clean(airports["CodeIataAirport"])
    airports["country"] = clean(airports["NameCountry"])
    airports["is_de"] = airports["country"].eq("GERMANY").fillna(False).astype(bool)
    iso = clean(airports["CodeIso2Country"])
    airports["is_eu"] = (iso.notna() & ~iso.isin(["TR", "MA"])).astype(bool)
    airports = (
        airports.join(limits, on="country")
        .groupby("code")
        .agg({"LimitL1": "max", "LimitL2": "max", "is_de": "any", "is_eu": "any"})
    )

    airlines = con.execute("SELECT IataCode, Country FROM AIRLINES").df()
    airlines["code"] = clean(airlines["IataCode"])
    airlines["country"] = clean(airlines["Country"])
    airlines["is_tr"] = airlines["country"].eq("TURKEY").fillna(False).astype(bool)
    airlines = (
        airlines.join(limits, on="country")
        .groupby("code")
        .agg({"LimitL1": "max", "LimitL2": "max", "is_tr": "any"})
    )
    return airports, airlines


def load_legs(con, has_single: bool) -> pd.DataFrame:
    """ALL legs of every connection that has an eligible row."""
    single = "IsSingleFlight" if has_single else "NULL AS IsSingleFlight"
    return con.execute(f"""
        SELECT ConnectionID, LegNo, DepartureDate, FromAirport, ToAirport,
               AirlineCode, Status, IsMissConnection, {single}
        FROM {TABLE}
        WHERE ConnectionID IN (
            SELECT ConnectionID FROM {TABLE}
            WHERE EUEligible IS TRUE AND ConnectionID IS NOT NULL
        )
    """).df()


# ────────────────────────────────────────────────
# BUSINESS LOGIC
# ────────────────────────────────────────────────
def add_years(dates: pd.Series, years: pd.Series) -> pd.Series:
    """Calendar-exact date + N years (leap-safe), NaT where there is no limit."""
    months = (years * 12).round()
    out = pd.Series(pd.NaT, index=dates.index, dtype="datetime64[ns]")
    for m in months[months > 0].unique():
        mask = months.eq(m)
        out.loc[mask] = dates.loc[mask] + pd.DateOffset(months=int(m))
    return out


def calculate(legs, airports, airlines, has_single: bool) -> pd.DataFrame:
    """One row per ConnectionID with the winning rule, flags and expiry dates."""
    legs = legs.copy()
    legs["LegNo"] = pd.to_numeric(legs["LegNo"], errors="coerce")
    legs["DepartureDate"] = pd.to_datetime(
        legs["DepartureDate"], errors="coerce"
    ).dt.normalize()

    # One bad leg invalidates the whole connection
    bad = legs["LegNo"].isna() | legs["DepartureDate"].isna()
    legs = legs[~legs["ConnectionID"].isin(legs.loc[bad, "ConnectionID"])]
    if legs.empty:
        return pd.DataFrame(columns=["ConnectionID", "rule", *OUTPUT_COLUMNS])

    legs = legs.sort_values(["ConnectionID", "LegNo"], kind="stable").reset_index(drop=True)

    from_code = clean(legs["FromAirport"])
    dep = airports.reindex(from_code)
    arr = airports.reindex(clean(legs["ToAirport"]))
    air = airlines.reindex(clean(legs["AirlineCode"]))

    def flag(frame, col):
        return pd.Series(frame[col].to_numpy(), index=legs.index).eq(True)

    tr_airline = flag(air, "is_tr")
    from_non_eu = from_code.fillna("").ne("").astype(bool) & ~flag(dep, "is_eu")
    disrupted = (
        clean(legs["Status"]).isin(DISRUPTED_STATUSES).fillna(False).astype(bool)
        | is_true(legs["IsMissConnection"])
    )

    legs["tr_hit"] = from_non_eu & tr_airline
    legs["leg1_non_eu"] = from_non_eu & legs["LegNo"].eq(1)
    legs["touches_de"] = flag(dep, "is_de") | flag(arr, "is_de")
    legs["single"] = is_true(legs["IsSingleFlight"])
    for level in ("L1", "L2"):
        legs[f"max_{level}"] = pd.concat(
            [pd.Series(f[f"Limit{level}"].to_numpy(), index=legs.index, dtype="float64")
             for f in (dep, arr, air)],
            axis=1,
        ).max(axis=1)

    conn = legs.groupby("ConnectionID").agg(
        journey_date=("DepartureDate", "first"),
        single=("single", "any"),
        leg_count=("LegNo", "size"),
        tr_hit=("tr_hit", "any"),
        leg1_non_eu=("leg1_non_eu", "any"),
        any_de=("touches_de", "any"),
        max_L1=("max_L1", "max"),
        max_L2=("max_L2", "max"),
    )
    if not has_single:
        conn["single"] = conn["leg_count"].eq(1)

    # Airline of the FIRST disrupted leg (legs are already in LegNo order)
    first_bad = legs[disrupted].drop_duplicates("ConnectionID")
    tr_first = first_bad.loc[tr_airline[first_bad.index], "ConnectionID"]
    tr_disrupted = conn.index.isin(tr_first)

    turkey = (conn["single"] & conn["tr_hit"]) | (
        ~conn["single"] & conn["leg1_non_eu"] & tr_disrupted
    )
    germany = ~turkey & conn["any_de"]

    conn["rule"] = "MAX"
    conn.loc[germany, "rule"] = "GERMANY"
    conn.loc[turkey, "rule"] = "TURKEY"

    german_deadline = pd.to_datetime({
        "year": conn["journey_date"].dt.year + GERMANY_YEARS,
        "month": 12,
        "day": 31,
    })

    for level in ("L1", "L2"):
        years = (
            conn[f"max_{level}"]
            .mask(germany, GERMANY_YEARS)
            .mask(turkey, TR_LIMIT_YEARS)
        )
        deadline = add_years(conn["journey_date"], years).mask(germany, german_deadline)
        conn[f"TimeLimit{level}"] = years
        conn[f"ExpireDate{level}"] = deadline
        conn[f"IsTimeLimit{level}"] = REFERENCE_DATE <= deadline

    return conn.reset_index()[["ConnectionID", "rule", *OUTPUT_COLUMNS]]


# ────────────────────────────────────────────────
# DATABASE UPDATE
# ────────────────────────────────────────────────
def write(con, results: pd.DataFrame) -> int:
    """Fill eligible rows. Returns rows filled."""
    assign = ", ".join(f"{c} = n.{c}" for c in OUTPUT_COLUMNS)
    changed = " OR ".join(f"t.{c} IS DISTINCT FROM n.{c}" for c in OUTPUT_COLUMNS)
    # CAST keeps types stable even when the result frame is empty or all-NULL
    select = ", ".join(f"CAST(r.{c} AS {t}) AS {c}" for c, t in OUTPUT_COLUMNS.items())

    con.register("results", results)
    try:
        return con.execute(f"""
            UPDATE {TABLE} AS t
               SET {assign}
              FROM (
                    SELECT s.rowid AS rid, {select}
                    FROM {TABLE} s
                    LEFT JOIN results r ON s.ConnectionID = r.ConnectionID
                    WHERE s.EUEligible IS TRUE
                   ) AS n
             WHERE t.rowid = n.rid
               AND ({changed})
        """).fetchone()[0]
    finally:
        con.unregister("results")


def apply_time_limits(con: duckdb.DuckDBPyConnection) -> int:
    cols = {r[0].lower() for r in con.execute(f"DESCRIBE {TABLE}").fetchall()}
    required = ["ConnectionID", "LegNo", "DepartureDate", "FromAirport",
                "ToAirport", "AirlineCode", "Status", "IsMissConnection",
                "EUEligible"]
    missing = [c for c in required if c.lower() not in cols]
    if missing:
        raise ValueError(f"Missing columns in {TABLE}: {missing}")

    has_single = "issingleflight" in cols
    if not has_single:
        log("WARNING: no IsSingleFlight column, using leg count")

    airports, airlines = load_reference(con)
    legs = load_legs(con, has_single)
    log(f"Loaded {len(legs):,} legs")

    results = calculate(legs, airports, airlines, has_single)
    for rule, count in results["rule"].value_counts().sort_index().items():
        log(f"{rule:<8} {count:,} connection(s)")

    con.execute("BEGIN")
    try:
        for name, sql_type in OUTPUT_COLUMNS.items():
            con.execute(f"ALTER TABLE {TABLE} ADD COLUMN IF NOT EXISTS {name} {sql_type}")
        # Clear ALL rows first, so no value from an earlier run survives
        reset = ", ".join(f"{c} = NULL" for c in OUTPUT_COLUMNS)
        con.execute(f"UPDATE {TABLE} SET {reset}")
        rows = write(con, results)

        # Eligible rows with no result were set to NULL; report them
        skipped = con.execute(f"""
            SELECT COUNT(*) FROM {TABLE}
            WHERE EUEligible IS TRUE AND IsTimeLimitL1 IS NULL
        """).fetchone()[0]
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        log("Failed - rolled back")
        raise

    if skipped:
        log(f"WARNING: {skipped:,} eligible row(s) have no result (NULL "
            f"ConnectionID, or missing/unreadable LegNo or DepartureDate)")
    return rows


def main() -> None:
    start = time.time()
    con = duckdb.connect(DB_PATH)
    try:
        con.execute(f"SET threads = {THREADS}")
        con.execute(f"SET memory_limit = '{MEMORY_LIMIT}'")
        rows = apply_time_limits(con)
        log(f"Filled {rows:,} row(s) in {time.time() - start:.2f} seconds")
    finally:
        con.close()


if __name__ == "__main__":
    main()