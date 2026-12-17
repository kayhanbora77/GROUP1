
"""
===============================================================
AKBAR - EU261 ELIGIBILITY
===============================================================
PROCESSING ARCHITECTURE
-----------------------
1. DuckDB is used only to read source/reference tables and
   write the final target table.
2. All eligibility calculations use pandas/numpy.
3. Each connection receives one eligibility verdict.
4. The verdict is propagated to every leg of that connection.
5. Connections without disruption retain NULL eligibility.
SOURCE / TARGET
---------------
SOURCE_TABLE = TA_STANDARD_AKBAR_V2VF
TARGET_TABLE = TA_STANDARD_AKBAR_V2VF_EU
===============================================================
DISRUPTION DETECTION
===============================================================
A leg is considered disrupted when:
- Status = CANCEL, CANCEL IN ADVANCE, DIVERSION, DELAY
- IsMissConnection = TRUE
The existing disruption detection implementation is authoritative.
===============================================================
EU261 ELIGIBILITY RULES - PRIORITY 1 TO 5
===============================================================
IMPORTANT:
- Rules are evaluated in priority order: P1 -> P2 -> P3 -> P4 -> P5.
- Only the FIRST disrupted leg of a connection is evaluated.
- If multiple legs are disrupted, subsequent disrupted legs
  are ignored.
- IsSingleFlight is obtained from the source table.
- The source IsSingleFlight value is used; leg count is only
  a fallback when the source value is NULL.

PRIORITY 1 (HIGHEST)
--------------------
Single Flight:
    Disrupted = TRUE
    FromAirport = EU
    Result: EUEligible = TRUE
Connecting Flight:
    Any leg is disrupted.
    FirstLegFromAirport = EU
    Result: EUEligible = TRUE

PRIORITY 2
----------
SPECIAL_NON_EU_CARRIERS:
    BA, TK, PC, JU, FH, VF, VS, XQ
Single Flight:
    LegNo = 1
    Disrupted = TRUE
    AirlineCode belongs to SPECIAL_NON_EU_CARRIERS
    Result: EUEligible = TRUE

Connecting Flight:
    First disrupted leg AirlineCode belongs to
    SPECIAL_NON_EU_CARRIERS
    Result: EUEligible = TRUE

PRIORITY 3
---------
SPECIAL_CARRIERS:
    LH, XQ, QR

Single Flight:
    LegNo = 1
    FromAirport = TR
    Disrupted = TRUE
    AirlineCode belongs to SPECIAL_CARRIERS
    Result: EUEligible = TRUE

Connecting Flight:
    LegNo = 1
    FromAirport = TR
    Disrupted = TRUE
    AirlineCode belongs to SPECIAL_CARRIERS
    Result: EUEligible = TRUE

PRIORITY 4
----------
Single Flight:
    FromAirport = NonEU
    ToAirport = NonEU
    Result: EUEligible = FALSE

Connecting Flight:
    FirstLegFromAirport = NonEU
    LastLegToAirport = NonEU
    Result: EUEligible = FALSE

PRIORITY 5 (LOWEST)
-------------------
SINGLE FLIGHT:
    FromAirport = NonEU
    ToAirport = EU
    AirlineCode belongs to:
        EU Airlines OR SPECIAL_NON_EU_CARRIERS

    Result:
        Matching carrier     -> TRUE
        Other carrier        -> FALSE

CONNECTING FLIGHT:
    FirstLegFromAirport = NonEU
    LastLegToAirport = EU
    Only the FIRST disrupted leg is evaluated.

    CASE 1: FIRST LEG DISRUPTED
    --------------------------
    FromAirport = NonEU
    ToAirport = NonEU
        Special carrier -> TRUE
        Other carrier   -> FALSE

    FromAirport = NonEU
    ToAirport = EU
        EU/Special carrier -> TRUE
        Other carrier      -> FALSE

    CASE 2: LAST LEG DISRUPTED
    -------------------------
    FromAirport = EU
        TRUE
    FromAirport = NonEU
    ToAirport = EU
        EU/Special carrier -> TRUE
        Other carrier      -> FALSE

    CASE 3: MIDDLE LEG DISRUPTED
    ----------------------------
    FromAirport = EU
        TRUE
    FromAirport = NonEU
    ToAirport = NonEU
        EU/Special carrier -> TRUE
        Other carrier      -> FALSE

    FromAirport = NonEU
    ToAirport = EU
        EU/Special carrier -> TRUE
        Other carrier      -> FALSE

Time limits are calculated by the separate time-limit script.

===============================================================
FINAL OUTPUT COLUMNS
===============================================================
EUEligible
EURule
===============================================================
"""
import logging

import duckdb
import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

DB_PATH = r"C:\DuckDB\my_db.duckdb"
SOURCE_TABLE = "TA_STANDARD_AKBAR_V2VF"
TARGET_TABLE = "TA_STANDARD_AKBAR_V2VF_EU"

# Priority 2 and 5.
SPECIAL_NON_EU_CARRIERS = frozenset({"BA", "TK", "PC", "JU", "FH", "VF", "VS", "XQ"})
# Priority 3: TR departure + one of these on leg 1.
SPECIAL_CARRIERS = frozenset({"LH", "XQ", "QR"})

ANY_LEG_STATUSES = {"CANCEL", "CANCEL IN ADVANCE", "DIVERSION", "DELAY"}

RESULT_COLS = ["EUEligible", "EURule"]


def _code(s: pd.Series) -> pd.Series:
    return s.fillna("").astype(str).str.strip().str.upper()


def _flag(s: pd.Series) -> pd.Series:
    return _code(s.astype(object)).isin({"TRUE", "1", "1.0", "YES"})


class ReferenceData:
    __slots__ = (
        "eu_airports",
        "eu_carriers",
        "tr_airports",
    )

    def __init__(self, con: duckdb.DuckDBPyConnection):
        self.eu_airports: frozenset = self._load_airports(con)
        self.eu_carriers: frozenset = self._load_carriers(con)
        self.tr_airports: frozenset = self._load_tr_airports(con)
        logger.info(
            f"Loaded {len(self.eu_airports):,} EU airports, {len(self.eu_carriers):,} EU carriers | "
            f"Loaded {len(self.tr_airports):,} TR airports"
        )

    @staticmethod
    def _load_airports(con) -> frozenset:
        rows = con.execute("""
            SELECT CodeIataAirport,timezone
            FROM AIRPORTS
            WHERE CodeIso2Country NOT IN ('TR','MA')
        """).fetchall()
        return frozenset(r[0].strip().upper() for r in rows if r and r[0])

    @staticmethod
    def _load_carriers(con) -> frozenset:
        rows = con.execute("""
            SELECT IataCode
            FROM AIRLINES
            WHERE IsInUnion = 1
        """).fetchall()
        return frozenset(r[0].strip().upper() for r in rows if r and r[0])

    @staticmethod
    def _load_tr_airports(con) -> frozenset:
        rows = con.execute("""
            SELECT CodeIataAirport
            FROM AIRPORTS
            WHERE CodeIso2Country = 'TR'
        """).fetchall()
        return frozenset(r[0].strip().upper() for r in rows if r and r[0])


def prepare_legs(df: pd.DataFrame, ref: ReferenceData) -> pd.DataFrame:
    """Normalise columns and add per-leg and per-connection flags."""
    legs = pd.DataFrame({
        "_rid": df["_rid"],
        # A row without ConnectionID is treated as its own single flight.
        "cid": df["ConnectionID"].astype(object).where(
            df["ConnectionID"].notna(), "_row_" + df["_rid"].astype(str)).astype(str),
        "leg": pd.to_numeric(df["LegNo"], errors="raise"),
        "frm": _code(df["FromAirport"]),
        "to": _code(df["ToAirport"]),
        "airline": _code(df["AirlineCode"]),
        "status": _code(df["Status"]),
        "miss": _flag(df["IsMissConnection"]),
        "single_col": df["IsSingleFlight"].astype("boolean"),
    }).sort_values(["cid", "leg"], kind="stable").reset_index(drop=True)

    if legs["leg"].isna().any():
        raise ValueError("LegNo contains NULLs")
    if legs.duplicated(["cid", "leg"]).any():
        raise ValueError("Duplicate (ConnectionID, LegNo) rows found")

    g = legs.groupby("cid", sort=False)
    legs["is_first"] = g.cumcount().eq(0)
    legs["is_last"] = g.cumcount(ascending=False).eq(0)

    # IsSingleFlight comes from the table; leg count is used only where it is NULL.
    by_count = g["leg"].transform("size").eq(1).astype("boolean")
    legs["is_single"] = legs["single_col"].fillna(by_count).astype(bool)
    bad = int((legs["single_col"].notna() & (legs["single_col"] != by_count)).sum())
    if bad:
        logger.warning(f"{bad:,} rows where IsSingleFlight disagrees with leg count "
                       "(column used)")

    legs["from_eu"] = legs["frm"].isin(ref.eu_airports)
    legs["to_eu"] = legs["to"].isin(ref.eu_airports)
    legs["first_from_eu"] = g["from_eu"].transform("first")
    legs["last_to_eu"] = g["to_eu"].transform("last")

    legs["disrupted"] = (
        legs["status"].isin(ANY_LEG_STATUSES)       
        | legs["miss"]
    )
    return legs


def compute_eligibility(
    legs: pd.DataFrame,
    ref: ReferenceData
) -> pd.DataFrame:
    """
    EU261 eligibility using Priority 1-5.
    Only the FIRST disrupted leg of each connection is evaluated.
    All legs of that connection receive the resulting verdict.
    """
    # --------------------------------------------------
    # 1. Select FIRST disrupted leg per connection
    # --------------------------------------------------
    disrupted = (
        legs.loc[legs["disrupted"]]
        .drop_duplicates("cid", keep="first")
        .copy()
    )
    # --------------------------------------------------
    # 2. Airline classifications
    # --------------------------------------------------
    special = disrupted["airline"].isin(SPECIAL_NON_EU_CARRIERS)
    carrier_ok = (
        special
        | disrupted["airline"].isin(ref.eu_carriers)
    )
    # --------------------------------------------------
    # 3. Priority 1
    # --------------------------------------------------
    # Single:
    #   Disrupted flight departs EU.
    #
    # Connecting:
    #   First itinerary departure is EU.
    #   Any leg disruption qualifies.
    p1 = disrupted["first_from_eu"]
    # --------------------------------------------------
    # 4. Priority 2
    # --------------------------------------------------
    # Single:
    #   LegNo = 1 and disrupted airline is special.
    #
    # Connecting:
    #   First disrupted leg airline is special.
    p2 = (
        special
        & (
            ~disrupted["is_single"]
            | disrupted["leg"].eq(1)
        )
    )
    # --------------------------------------------------
    # 5. Priority 3
    # --------------------------------------------------
    # LegNo = 1, FromAirport = TR,
    # AirlineCode = LH, XQ or QR.
    p3 = (
        disrupted["leg"].eq(1)
        & disrupted["frm"].isin(ref.tr_airports)
        & disrupted["airline"].isin(SPECIAL_CARRIERS)
    )
    # --------------------------------------------------
    # 6. Priority 4
    # --------------------------------------------------
    # Single:
    #   FromAirport = NonEU and ToAirport = NonEU.
    #
    # Connecting:
    #   First departure = NonEU
    #   Last destination = NonEU.
    p4 = (
        ~disrupted["first_from_eu"]
        & ~disrupted["last_to_eu"]
    )
    # --------------------------------------------------
    # 7. Priority 5 - Single flight
    # --------------------------------------------------
    # NonEU -> EU
    # Airline must be EU or Special Carrier.
    p5_single = (
        disrupted["is_single"]
        & ~disrupted["from_eu"]
        & disrupted["to_eu"]
        & carrier_ok
    )
    # --------------------------------------------------
    # 8. Priority 5 - Connecting flights
    # --------------------------------------------------
    # Only applies when:
    # First departure = NonEU
    # Last destination = EU
    p5_route = (
        ~disrupted["is_single"]
        & ~disrupted["first_from_eu"]
        & disrupted["last_to_eu"]
    )
    # Case 1: First disrupted leg (LegNo = 1)
    #
    # NonEU -> NonEU: Special carrier only.
    # NonEU -> EU: EU or Special carrier.
    p5_first = (
        disrupted["is_first"]
        & ~disrupted["from_eu"]
        & (
            (~disrupted["to_eu"] & special)
            | (disrupted["to_eu"] & carrier_ok)
        )
    )
    # Case 2: Last disrupted leg
    #
    # From EU: Always eligible.
    # NonEU -> EU: EU or Special carrier.
    p5_last = (
        disrupted["is_last"]
        & (
            disrupted["from_eu"]
            | (~disrupted["from_eu"] & disrupted["to_eu"] & carrier_ok)
        )
    )
    # Case 3: Middle disrupted leg
    #
    # From EU: Always eligible.
    # NonEU -> NonEU: EU or Special carrier.
    # NonEU -> EU: EU or Special carrier.
    p5_middle = (
        ~disrupted["is_first"]
        & ~disrupted["is_last"]
        & (
            disrupted["from_eu"]
            | carrier_ok
        )
    )
    p5_multi = (
        p5_route
        & (p5_first | p5_last | p5_middle)
    )
    # --------------------------------------------------
    # 9. Final P5
    # --------------------------------------------------
    p5 = p5_single | p5_multi
    # --------------------------------------------------
    # 10. Final verdict - Priority 1 to 5
    # --------------------------------------------------
    disrupted["EUEligible"] = np.select(
        [p1, p2, p3, p4],
        [True, True, True, False],
        default=p5
    ).astype(bool)

    disrupted["EURule"] = np.select(
        [p1, p2, p3, p4],
        ["P1", "P2", "P3", "P4"],
        default="P5"
    )
    return disrupted[["cid", "EUEligible", "EURule"]]


def run():
    con = duckdb.connect(DB_PATH)
    try:
        ref = ReferenceData(con)

        cols = [r[0] for r in con.execute(f"DESCRIBE {SOURCE_TABLE}").fetchall()]
        needed = ["ConnectionID", "LegNo", "FromAirport", "ToAirport",
                  "AirlineCode", "Status", "IsMissConnection", "IsSingleFlight"]
        df = con.execute(
            f"SELECT rowid AS _rid, {', '.join(needed)} FROM {SOURCE_TABLE}").df()

        legs = prepare_legs(df, ref)
        verdict = compute_eligibility(legs, ref)

        # Every leg of a connection gets the verdict; undisrupted ones stay NULL.
        legs = legs.merge(verdict, on="cid", how="left")
        legs["EUEligible"] = legs["EUEligible"].astype("boolean")

        result = legs[["_rid", *RESULT_COLS]]
        con.register("_result", result)

        old = [c for c in cols if c in RESULT_COLS]
        exclude = f"EXCLUDE ({', '.join(old)})" if old else ""
        con.execute(f"""
            CREATE OR REPLACE TABLE {TARGET_TABLE} AS
            SELECT s.* {exclude}, r.* EXCLUDE (_rid)
            FROM {SOURCE_TABLE} s
            LEFT JOIN _result r ON s.rowid = r._rid
        """)

        logger.info(f"{len(result):,} rows written to {TARGET_TABLE}")
        logger.info("Verdicts per connection:\n%s",
                    verdict.value_counts(["EURule", "EUEligible"]).sort_index().to_string())
    finally:
        con.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run()