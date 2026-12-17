"""
f21_set_eueligible_new.py
=====================
Runs AFTER f13. TA_STANDARD_AKBAR_V2 already has ConnectionID, LegNo and
LastLegAirport. This step fills EUEligible (BOOLEAN) and IsSingleFlight
(BOOLEAN) on every leg row. The decision is made per journey (ConnectionID),
so every leg of a journey gets the same value. The logic runs in pandas.

Journey-level inputs (same formulas for single and multi-leg journeys):
    first_ap  = FromAirport of the leg with the lowest LegNo
    last_ap   = LastLegAirport (ToAirport of the last leg; for a single
                flight this is simply its ToAirport)
    airline1  = airline of the first leg (LegNo = 1)
    any leg   = any airline on the journey

Rule priority (first match wins):
    P1  first TR  and last TR                                   -> False
    P2  first EU                                                -> True
    P3  any leg airline in SPECIAL_AIRLINES                     -> True
    P4  first TR  and airline1 in (LH, XQ, QR)                  -> True
    P5  first NonEU and last NonEU                              -> False
    P6  first NonEU and last EU and any leg airline in
        ref.eu_carriers                                             -> True
    --  nothing matched                                         -> False

"EU airport"    = AIRPORTS row whose CodeIso2Country is not TR / MA.
"EU airline"    = AIRLINES row with IsInUnion = 1 (loaded by ReferenceData).
"TR airport"    = AIRPORTS row whose CodeIso2Country is TR.
"NonEU airport" = anything that is not an EU airport (TR, MA, unknown codes).

IsSingleFlight = journey has exactly one leg.
Rows with no ConnectionID keep EUEligible = NULL.
"""

import logging

import duckdb
import numpy as np
import pandas as pd

DB_PATH = r"C:\DuckDB\my_db.duckdb"
TABLE = "TA_STANDARD_AKBAR_V2"
THREADS = 8
MEMORY_LIMIT = "8GB"
TEMP_DIR = r"C:\DuckDB\temp"

SPECIAL_AIRLINES = frozenset({"BA", "TK", "PC", "JU", "FH", "VF", "VS", "XQ"})
TR_DEPARTURE_AIRLINES = frozenset({"LH", "XQ", "QR"})

REQUIRED_COLUMNS = {"ConnectionID", "LegNo", "FromAirport", "LastLegAirport",
                    "AirlineCode", "FlightNumber", "EUEligible"}

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-8s | %(message)s",
                    datefmt="%H:%M:%S")
logger = logging.getLogger(__name__)


def quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


# ==================================================
# REFERENCE DATA
# ==================================================
class ReferenceData:
    __slots__ = ("eu_airports", "eu_carriers", "tr_airports")

    def __init__(self, con: duckdb.DuckDBPyConnection):
        self.eu_airports: frozenset = self._load_airports(con)
        self.eu_carriers: frozenset = self._load_carriers(con)
        self.tr_airports: frozenset = self._load_tr_airports(con)        
        logger.info(
            f"Loaded {len(self.eu_airports):,} EU airports, {len(self.eu_carriers):,} EU carriers | "
            f"Loaded {len(self.tr_airports):,} TR airports"
        )

    @staticmethod
    def _codes(con, sql: str) -> frozenset:
        rows = con.execute(sql).fetchall()
        return frozenset(r[0].strip().upper() for r in rows if r and r[0])

    @staticmethod
    def _load_airports(con) -> frozenset:
        return ReferenceData._codes(con, """
            SELECT CodeIataAirport
            FROM AIRPORTS
            WHERE CodeIso2Country NOT IN ('TR','MA')
        """)

    @staticmethod
    def _load_carriers(con) -> frozenset:
        return ReferenceData._codes(con, """
            SELECT IataCode
            FROM AIRLINES
            WHERE IsInUnion = 1
        """)

    @staticmethod
    def _load_tr_airports(con) -> frozenset:
        return ReferenceData._codes(con, """
            SELECT CodeIataAirport
            FROM AIRPORTS
            WHERE CodeIso2Country = 'TR'
        """)


def load_legs(con, tbl: str, has_to_airport: bool) -> pd.DataFrame:
    to_col = 'UPPER(TRIM(ToAirport))' if has_to_airport else 'NULL'
    legs = con.execute(f"""
        SELECT ConnectionID,
               TRY_CAST(LegNo AS BIGINT)      AS leg_no,
               UPPER(TRIM(FromAirport))       AS from_ap,
               {to_col}                       AS to_ap,
               UPPER(TRIM(LastLegAirport))    AS last_ap,
               UPPER(TRIM(AirlineCode))       AS airline_code,
               UPPER(TRIM(FlightNumber))      AS flight_no
        FROM {tbl}
        WHERE ConnectionID IS NOT NULL
    """).df()

    # Airline = AirlineCode, falling back to the prefix of FlightNumber
    code = legs["airline_code"].astype("string")
    prefix = legs["flight_no"].astype("string").str.extract(r"^([A-Z]{2,3})", expand=False)
    legs["airline"] = code.where(code.notna() & (code != ""), prefix)
    legs["airline"] = legs["airline"].where(legs["airline"] != "", pd.NA)
    return legs.drop(columns=["airline_code", "flight_no"])


def build_journeys(legs: pd.DataFrame, ref: ReferenceData) -> pd.DataFrame:
    eu, tr, eu_carriers = ref.eu_airports, ref.tr_airports, ref.eu_carriers
    """One row per ConnectionID with EUEligible, IsSingleFlight and the rule hit."""
    legs = legs.sort_values(["ConnectionID", "leg_no"], kind="stable", na_position="last")
    grp = legs.groupby("ConnectionID", sort=False)

    first = legs.drop_duplicates("ConnectionID", keep="first").set_index("ConnectionID")
    last = legs.drop_duplicates("ConnectionID", keep="last").set_index("ConnectionID")

    j = pd.DataFrame(index=first.index)
    j["first_ap"] = first["from_ap"]
    j["airline1"] = first["airline"]
    # LastLegAirport as in the table; fall back to the last leg's ToAirport
    j["last_ap"] = grp["last_ap"].max().reindex(j.index).fillna(last["to_ap"])
    j["leg_count"] = grp.size().reindex(j.index)
    j["any_special"] = legs["airline"].isin(SPECIAL_AIRLINES).groupby(legs["ConnectionID"]).any()
    j["any_eu_airline"] = legs["airline"].isin(eu_carriers).groupby(legs["ConnectionID"]).any()

    first_tr = j["first_ap"].isin(tr)
    last_tr = j["last_ap"].isin(tr)
    first_eu = j["first_ap"].isin(eu)
    last_eu = j["last_ap"].isin(eu)
    first_non_eu = ~first_eu
    last_non_eu = ~last_eu

    conditions = [
        first_tr & last_tr,                                              # P1 -> False
        first_eu,                                                        # P2 -> True
        j["any_special"],                                                # P3 -> True
        first_tr & j["airline1"].isin(TR_DEPARTURE_AIRLINES),            # P4 -> True
        first_non_eu & last_non_eu,                                      # P5 -> False
        first_non_eu & last_eu & j["any_eu_airline"],                    # P6 -> True
    ]
    j["rule"] = np.select(conditions, [1, 2, 3, 4, 5, 6], default=0)
    j["EUEligible"] = j["rule"].isin([2, 3, 4, 6])
    j["IsSingleFlight"] = j["leg_count"] == 1
    return j.reset_index()[["ConnectionID", "EUEligible", "IsSingleFlight", "rule"]]


def calc_eu_eligibility(db_path: str = DB_PATH, table_name: str = TABLE,
                        temp_dir: str = TEMP_DIR) -> None:
    con = duckdb.connect(db_path)
    try:
        con.execute(f"SET threads={THREADS}")
        con.execute(f"SET memory_limit='{MEMORY_LIMIT}'")
        con.execute(f"SET temp_directory='{temp_dir}'")

        cols = {r[0] for r in con.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_name = ?",
            [table_name]).fetchall()}
        missing = REQUIRED_COLUMNS - cols
        if missing:
            raise RuntimeError(f"{table_name} is missing column(s): {sorted(missing)}")

        tbl = quote_identifier(table_name)
        tmp = quote_identifier(f"{table_name}__eu_tmp")

        before = con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
        no_key = con.execute(
            f"SELECT COUNT(*) FROM {tbl} WHERE ConnectionID IS NULL").fetchone()[0]
        if no_key:
            logger.warning(f"{no_key:,} row(s) have no ConnectionID -> EUEligible stays NULL")

        # ---- pandas: decide eligibility per journey -----------------------
        ref = ReferenceData(con)
        legs = load_legs(con, tbl, has_to_airport="ToAirport" in cols)
        journeys = build_journeys(legs, ref)
        del legs

        logger.info(f"{len(journeys):,} journeys evaluated; rule hits:")
        for rule, n in journeys["rule"].value_counts().sort_index().items():
            label = f"P{rule}" if rule else "default (False)"
            logger.info(f"  {label}: {n:,} journeys")

        con.register("_elig", journeys[["ConnectionID", "EUEligible", "IsSingleFlight"]])

        # ---- write back: same columns, same order -------------------------
        if "IsSingleFlight" in cols:
            replace = ("e.EUEligible AS EUEligible, "
                       "COALESCE(e.IsSingleFlight, t.IsSingleFlight) AS IsSingleFlight")
            extra = ""
        else:
            replace = "e.EUEligible AS EUEligible"
            extra = ", e.IsSingleFlight AS IsSingleFlight"

        con.execute("BEGIN TRANSACTION")
        try:
            con.execute(f"""
                CREATE OR REPLACE TABLE {tmp} AS
                SELECT t.* REPLACE ({replace}){extra}
                FROM {tbl} t
                LEFT JOIN _elig e ON t.ConnectionID = e.ConnectionID
            """)
            after = con.execute(f"SELECT COUNT(*) FROM {tmp}").fetchone()[0]
            if after != before:
                raise RuntimeError(f"Row-count mismatch: before={before:,}, after={after:,}")
            con.execute(f"DROP TABLE {tbl}")
            con.execute(f"ALTER TABLE {tmp} RENAME TO {quote_identifier(table_name)}")
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        finally:
            con.unregister("_elig")

        logger.info(f"Updated EUEligible on {after:,} rows of {table_name}")
        for val, n in con.execute(
                f"SELECT EUEligible, COUNT(*) FROM {tbl} GROUP BY 1 ORDER BY 1").fetchall():
            logger.info(f"  EUEligible={val}: {n:,} rows")
    finally:
        con.close()


if __name__ == "__main__":
    calc_eu_eligibility()