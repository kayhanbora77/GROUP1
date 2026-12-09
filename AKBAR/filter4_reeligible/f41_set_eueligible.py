import logging
from typing import FrozenSet

import duckdb

logger = logging.getLogger(__name__)

DB_PATH = r"C:\DuckDB\my_db.duckdb"
TARGET_TABLE = "TA_STANDARD_AKBAR_VF_EU"

TR_TIME_LIMIT_L1 = 2
TR_TIME_LIMIT_L2 = 2

# Fallback if the AIRLINES table has no country column / returns nothing.
FALLBACK_TR_AIRLINES: FrozenSet[str] = frozenset({"TK", "PC", "XQ", "AJ", "VF"})

DISRUPTED_STATUSES = ("CANCEL", "DIVERSION", "DELAY", "CANCEL IN ADVANCE")


def load_eu_airports(con) -> frozenset:
    """Same definition as the EU eligibility script: every airport except TR and MA."""
    rows = con.execute("""
        SELECT CodeIataAirport FROM AIRPORTS
        WHERE CodeIso2Country NOT IN ('TR','MA')
    """).fetchall()
    return frozenset(r[0].strip().upper() for r in rows if r and r[0])


def load_tr_airlines(con) -> frozenset:
    """TR airlines. ASSUMPTION: AIRLINES has a CodeIso2Country column.
    Adjust the query if your column is named differently."""
    try:
        rows = con.execute("""
            SELECT IataCode FROM AIRLINES WHERE CodeIso2Country = 'TR'
        """).fetchall()
        airlines = frozenset(r[0].strip().upper() for r in rows if r and r[0])
        if airlines:
            return airlines
    except duckdb.Error as exc:
        logger.warning(f"Could not load TR airlines from AIRLINES ({exc}); using fallback")
    return FALLBACK_TR_AIRLINES


def apply_tr_time_limits():
    con = duckdb.connect(DB_PATH)
    try:
        cols = {r[0] for r in con.execute(f"DESCRIBE {TARGET_TABLE}").fetchall()}
        has_single = "IsSingleFlight" in cols
        has_num_limits = {"TimeLimitL1", "TimeLimitL2"} <= cols

        eu_airports = sorted(load_eu_airports(con))
        tr_airlines = sorted(load_tr_airlines(con))
        logger.info(f"{len(eu_airports):,} EU airports, {len(tr_airlines)} TR airlines")

        con.execute("CREATE OR REPLACE TEMP TABLE _eu_airports(code VARCHAR)")
        con.execute("CREATE OR REPLACE TEMP TABLE _tr_airlines(code VARCHAR)")
        con.executemany("INSERT INTO _eu_airports VALUES (?)", [[a] for a in eu_airports])
        con.executemany("INSERT INTO _tr_airlines VALUES (?)", [[a] for a in tr_airlines])

        statuses = ", ".join(f"'{s}'" for s in DISRUPTED_STATUSES)

        # IsSingleFlight: use the real column if present, else derive from leg count.
        single_expr = (
            "COALESCE(CAST(IsSingleFlight AS INTEGER), 0) = 1"
            if has_single
            else "COUNT(*) OVER (PARTITION BY ConnectionID) = 1"
        )

        # Rows caught by the TR rules. Keyed by ConnectionID.
        con.execute(f"""
            CREATE OR REPLACE TEMP TABLE _tr_hits AS
            WITH leg AS (
                SELECT
                    ConnectionID,
                    LegNo,
                    UPPER(TRIM(FromAirport)) AS FromAirport,
                    UPPER(TRIM(AirlineCode)) AS AirlineCode,
                    ({single_expr}) AS IsSingle,
                    (UPPER(TRIM(Status)) IN ({statuses})
                        OR COALESCE(CAST(IsMissConnection AS BOOLEAN), FALSE)) AS IsDisrupted
                FROM {TARGET_TABLE}
            ),
            -- IsSingleFlight = 1: NonEU origin + TR airline
            single_hits AS (
                SELECT DISTINCT ConnectionID
                FROM leg
                WHERE IsSingle
                  AND FromAirport NOT IN (SELECT code FROM _eu_airports)
                  AND AirlineCode IN (SELECT code FROM _tr_airlines)
            ),
            -- IsSingleFlight = 0: LegNo=1 from NonEU, and the (earliest) disrupted
            -- leg of the connection is operated by a TR airline
            first_disrupted AS (
                SELECT ConnectionID, arg_min(AirlineCode, LegNo) AS DisruptedAirline
                FROM leg
                WHERE IsDisrupted
                GROUP BY ConnectionID
            ),
            multi_hits AS (
                SELECT DISTINCT l.ConnectionID
                FROM leg l
                JOIN first_disrupted d USING (ConnectionID)
                WHERE NOT l.IsSingle
                  AND l.LegNo = 1
                  AND l.FromAirport NOT IN (SELECT code FROM _eu_airports)
                  AND d.DisruptedAirline IN (SELECT code FROM _tr_airlines)
            )
            SELECT ConnectionID FROM single_hits
            UNION
            SELECT ConnectionID FROM multi_hits
        """)

        caught = con.execute("SELECT COUNT(*) FROM _tr_hits").fetchone()[0]
        logger.info(f"{caught:,} connections caught by TR time-limit rules")
        if not caught:
            return

        set_clause = "IsTimeLimitL1 = TRUE, IsTimeLimitL2 = TRUE"
        change_check = "IsTimeLimitL1 IS DISTINCT FROM TRUE OR IsTimeLimitL2 IS DISTINCT FROM TRUE"
        if has_num_limits:
            set_clause += f", TimeLimitL1 = {TR_TIME_LIMIT_L1}, TimeLimitL2 = {TR_TIME_LIMIT_L2}"
            change_check += (
                f" OR TimeLimitL1 IS DISTINCT FROM {TR_TIME_LIMIT_L1}"
                f" OR TimeLimitL2 IS DISTINCT FROM {TR_TIME_LIMIT_L2}"
            )

        # Only EUEligible = TRUE rows carry time limits (FALSE/NULL are forced
        # to FALSE/NULL by the EU script). Only touch rows that actually change.
        before = con.execute(f"""
            SELECT COUNT(*) FROM {TARGET_TABLE}
            WHERE ConnectionID IN (SELECT ConnectionID FROM _tr_hits)
              AND EUEligible IS TRUE
              AND ({change_check})
        """).fetchone()[0]

        con.execute(f"""
            UPDATE {TARGET_TABLE}
            SET {set_clause}
            WHERE ConnectionID IN (SELECT ConnectionID FROM _tr_hits)
              AND EUEligible IS TRUE
              AND ({change_check})
        """)
        logger.info(f"Updated {before:,} rows in {TARGET_TABLE}")
    finally:
        con.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    apply_tr_time_limits()