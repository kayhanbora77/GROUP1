import logging
import time
from typing import FrozenSet

import duckdb

logger = logging.getLogger(__name__)

DB_PATH = r"C:\DuckDB\my_db.duckdb"
TARGET_TABLE = "TA_STANDARD_AKBAR_VF_EU"

# TR time limits (years), same unit as SPECIAL_NON_EU_TIME_LIMITS["TK"] = (2, 2)
TR_LIMIT_L1_YEARS = 2
TR_LIMIT_L2_YEARS = 2

# Same reference date as the main time-limit script
REFERENCE_DATE = "2027-01-01"

DISRUPTED_STATUSES: FrozenSet[str] = frozenset(
    {"CANCEL", "DIVERSION", "DELAY", "CANCEL IN ADVANCE"}
)


def log(msg: str) -> None:
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}", flush=True)


def _code_set(con, query: str) -> frozenset:
    rows = con.execute(query).fetchall()
    return frozenset(str(r[0]).strip().upper() for r in rows if r[0] is not None)


def tr_airlines(con) -> frozenset:
    codes = _code_set(con, "SELECT IataCode FROM AIRLINES WHERE Country = 'Turkey'")
    log(f"Loaded {len(codes):,} TR airlines")
    return codes


def eu_airports(con) -> frozenset:
    """Same filter as the other scripts: every airport except TR / MA."""
    codes = _code_set(
        con,
        "SELECT CodeIataAirport FROM AIRPORTS "
        "WHERE CodeIso2Country IS NOT NULL AND CodeIso2Country NOT IN ('TR','MA')",
    )
    log(f"Loaded {len(codes):,} EU airports")
    return codes


def apply_tr_time_limits() -> None:
    con = duckdb.connect(DB_PATH)
    try:
        cols = {r[0] for r in con.execute(f"DESCRIBE {TARGET_TABLE}").fetchall()}
        has_single = "IsSingleFlight" in cols

        tr_codes = sorted(tr_airlines(con))
        eu_codes = sorted(eu_airports(con))
        if not tr_codes:
            log("No TR airlines loaded - nothing to do")
            return

        con.execute("CREATE OR REPLACE TEMP TABLE _eu_airports(code VARCHAR)")
        con.execute("CREATE OR REPLACE TEMP TABLE _tr_airlines(code VARCHAR)")
        con.executemany("INSERT INTO _eu_airports VALUES (?)", [[a] for a in eu_codes])
        con.executemany("INSERT INTO _tr_airlines VALUES (?)", [[a] for a in tr_codes])

        statuses = ", ".join(f"'{s}'" for s in sorted(DISRUPTED_STATUSES))

        # IsSingleFlight: real column if present, else derived from leg count
        single_expr = (
            "COALESCE(CAST(IsSingleFlight AS INTEGER), 0) = 1"
            if has_single
            else "COUNT(*) OVER (PARTITION BY ConnectionID) = 1"
        )

        # Connections caught by the TR rules, with the journey date (leg 1 /
        # earliest leg DepartureDate) used for the deadline calculation.
        con.execute(f"""
            CREATE OR REPLACE TEMP TABLE _tr_hits AS
            WITH leg AS (
                SELECT
                    ConnectionID,
                    LegNo,
                    CAST(DepartureDate AS DATE)       AS DepartureDate,
                    UPPER(TRIM(FromAirport))          AS FromAirport,
                    UPPER(TRIM(AirlineCode))          AS AirlineCode,
                    ({single_expr})                   AS IsSingle,
                    (UPPER(TRIM(Status)) IN ({statuses})
                        OR COALESCE(CAST(IsMissConnection AS BOOLEAN), FALSE)) AS IsDisrupted
                FROM {TARGET_TABLE}
                WHERE EUEligible IS TRUE
                  AND ConnectionID IS NOT NULL
            ),
            first_leg AS (
                SELECT ConnectionID,
                       arg_min(DepartureDate, LegNo) AS JourneyDate
                FROM leg
                GROUP BY ConnectionID
            ),
            first_disrupted AS (
                SELECT ConnectionID, arg_min(AirlineCode, LegNo) AS DisruptedAirline
                FROM leg
                WHERE IsDisrupted
                GROUP BY ConnectionID
            ),
            -- IsSingleFlight=1: NonEU origin + TR airline
            single_hits AS (
                SELECT DISTINCT ConnectionID
                FROM leg
                WHERE IsSingle
                  AND FromAirport NOT IN (SELECT code FROM _eu_airports)
                  AND AirlineCode IN (SELECT code FROM _tr_airlines)
            ),
            -- IsSingleFlight=0: LegNo=1 from NonEU, earliest disrupted leg on a TR airline
            multi_hits AS (
                SELECT DISTINCT l.ConnectionID
                FROM leg l
                JOIN first_disrupted d USING (ConnectionID)
                WHERE NOT l.IsSingle
                  AND l.LegNo = 1
                  AND l.FromAirport NOT IN (SELECT code FROM _eu_airports)
                  AND d.DisruptedAirline IN (SELECT code FROM _tr_airlines)
            ),
            hits AS (
                SELECT ConnectionID FROM single_hits
                UNION
                SELECT ConnectionID FROM multi_hits
            )
            SELECT
                h.ConnectionID,
                -- deadline = journey date + 2 years (calendar exact);
                -- IsTimeLimit = REFERENCE_DATE <= deadline
                (DATE '{REFERENCE_DATE}' <= f.JourneyDate + INTERVAL ({TR_LIMIT_L1_YEARS}) YEAR) AS IsTimeLimitL1,
                (DATE '{REFERENCE_DATE}' <= f.JourneyDate + INTERVAL ({TR_LIMIT_L2_YEARS}) YEAR) AS IsTimeLimitL2
            FROM hits h
            JOIN first_leg f USING (ConnectionID)
        """)

        caught = con.execute("SELECT COUNT(*) FROM _tr_hits").fetchone()[0]
        log(f"{caught:,} connection(s) caught by the TR rules")
        if not caught:
            return

        changed = con.execute(f"""
            SELECT COUNT(*) FROM {TARGET_TABLE} t
            JOIN _tr_hits u USING (ConnectionID)
            WHERE t.EUEligible IS TRUE
              AND (t.IsTimeLimitL1 IS DISTINCT FROM u.IsTimeLimitL1
                   OR t.IsTimeLimitL2 IS DISTINCT FROM u.IsTimeLimitL2)
        """).fetchone()[0]

        con.execute("BEGIN")
        try:
            con.execute(f"""
                UPDATE {TARGET_TABLE} t
                   SET IsTimeLimitL1 = u.IsTimeLimitL1,
                       IsTimeLimitL2 = u.IsTimeLimitL2
                  FROM _tr_hits u
                 WHERE t.ConnectionID = u.ConnectionID
                   AND t.EUEligible IS TRUE
                   AND (t.IsTimeLimitL1 IS DISTINCT FROM u.IsTimeLimitL1
                        OR t.IsTimeLimitL2 IS DISTINCT FROM u.IsTimeLimitL2)
            """)
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            log("UPDATE failed - rolled back")
            raise
        log(f"Updated {changed:,} row(s) in {TARGET_TABLE}")
    finally:
        con.close()


if __name__ == "__main__":
    start = time.time()
    apply_tr_time_limits()
    log(f"Finished in {time.time() - start:.2f} seconds")