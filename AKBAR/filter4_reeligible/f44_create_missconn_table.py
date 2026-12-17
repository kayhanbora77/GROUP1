"""
=======================================================================
AKBAR - MISSED-CONNECTION ELIGIBILITY DOWNGRADE (PANDAS + DUCKDB)
=======================================================================

PURPOSE
-------
Re-evaluate EU261 eligibility for connections where a missed
connection (IsMissConnection = TRUE) occurred on an EU-eligible
connection, and downgrade EUEligible to FALSE for connections that
fail one of three quality thresholds.

The script does NOT create new eligibility. It only flips existing
EUEligible = TRUE rows to FALSE. Rows that are already FALSE or NULL
are preserved (with time-limit fields aligned to EUEligible, see
"TIME-LIMIT ALIGNMENT" below).


SOURCE / TARGET
---------------
SOURCE_TABLE = TA_STANDARD_AKBAR_V2VF_EU
TARGET_TABLE = TA_STANDARD_AKBAR_V2VF_MISSCONN
DB_PATH      = C:\\DuckDB\\my_db.duckdb

The target table is dropped and recreated on every run from the
subset of source rows fetched by Rule 1.


PROCESSING ARCHITECTURE
-----------------------
1. DuckDB reads the relevant rows from SOURCE_TABLE (Rule 1).
2. pandas evaluates Rules 2, 3, 4 on the fetched subset.
3. Triggered rules set EUEligible = FALSE (row-level or
   connection-level, depending on APPLY_AT_CONNECTION_LEVEL).
4. Time-limit flags (IsTimeLimitL1, IsTimeLimitL2) are aligned with
   the final EUEligible value.
5. The result is written to TARGET_TABLE (drop + create).


ROW SELECTION - RULE 1
----------------------
Every row of every ConnectionID that contains AT LEAST ONE leg with:

    EUEligible = TRUE
    IsMissConnection = TRUE

Rationale: the quality rules are only meaningful for connections
where the missed connection is itself EU-eligible. Rows of those
connections are pulled together so the per-row rules (Rules 2-4)
can be evaluated across legs (e.g. layover between leg X and X+1).


QUALITY RULES (evaluated per row, then applied per connection)
--------------------------------------------------------------

RULE 2 - LOW DELAY ON MISSED CONNECTION
    IsMissConnection = TRUE
    AND DelayInSecond < MIN_DELAY_SECONDS (120)

    If the incoming delay is less than 2 minutes, the missed
    connection is not considered a qualifying disruption.

RULE 3 - SHORT LAYOVER TO NEXT LEG
    IsMissConnection = TRUE on leg X
    AND ScheduledDeparture(X+1) - ScheduledArrival(X)
        < MIN_CONNECTION_SECONDS (2400 = 40 minutes)

    If the scheduled layover between the missed leg and the next
    leg is under 40 minutes, the miss is not considered a
    qualifying disruption.

    Leg X+1 is looked up by (ConnectionID, LegNo+1), NOT by row
    position, so gaps in LegNo are handled safely.

RULE 4 - LARGE DELAY DIFFERENCE AFTER MISSED CONNECTION
    IsMissConnection = TRUE
    AND DelayInSecond IS NOT NULL
    AND DelayMissConnection IS NOT NULL
    AND abs(DelayInSecond) - abs(DelayMissConnection)
        > THRESHOLD_MISSCONN (11000 seconds)

    If the actual delay exceeds the missed-connection delay by more
    than the threshold, the miss is not considered a qualifying
    disruption.


APPLICATION SCOPE - ROW vs CONNECTION LEVEL
-------------------------------------------
APPLY_AT_CONNECTION_LEVEL = True

    True  -> If ANY leg of a ConnectionID triggers any rule, the
             WHOLE ConnectionID has EUEligible set to FALSE.
    False -> Only the triggering rows are flipped; other legs of
             the same connection keep their original EUEligible.

Default is True, matching the upstream pipeline convention that
EUEligible is a connection-level flag.


RULE TRIGGER SEMANTICS
----------------------
Rules are OR-combined:

    trigger = Rule2 OR Rule3 OR Rule4

A row triggers if ANY rule fires. The trigger is then optionally
expanded to the whole connection (see above). Finally:

    EUEligible = FALSE   where trigger is TRUE
    EUEligible unchanged where trigger is FALSE

Only rows that were EUEligible = TRUE and become FALSE are counted
as "flipped" in the log.


TIME-LIMIT ALIGNMENT (post-processing)
--------------------------------------
After the rules are applied, the time-limit flags are aligned with
EUEligible as follows:

    EUEligible IS NULL  -> IsTimeLimitL1 = NULL, IsTimeLimitL2 = NULL
    EUEligible = FALSE  -> IsTimeLimitL1 = FALSE, IsTimeLimitL2 = FALSE
    EUEligible = TRUE   -> IsTimeLimitL1/L2 kept as-is from source
                           (TRY_CAST, so bad values become NULL)

This matches the convention used by the upstream EU eligibility
pipeline: time-limit flags are only meaningful for eligible rows;
ineligible rows carry FALSE; undisrupted rows carry NULL.


NULL HANDLING SUMMARY
---------------------
    DelayInSecond = NULL        -> Rule 2 does not fire (NaN < 120 is False)
    ScheduledArrival = NULL     -> Rule 3 does not fire (NaT layover)
    ScheduledDeparture = NULL   -> Rule 3 does not fire
    DelayInSecond = NULL        -> Rule 4 does not fire (both_present gate)
    DelayMissConnection = NULL  -> Rule 4 does not fire
    IsMissConnection = NULL     -> treated as FALSE (fillna(False))


OUTPUT COLUMNS
--------------
The target table has the SAME columns as the fetched source subset,
with these columns replaced:

    EUEligible     - recomputed (possibly downgraded to FALSE)
    IsTimeLimitL1  - aligned to EUEligible (NULL / FALSE / as-is)
    IsTimeLimitL2  - aligned to EUEligible (NULL / FALSE / as-is)

All other source columns are preserved unchanged.


CONFIGURATION CONSTANTS
-----------------------
    MIN_DELAY_SECONDS        = 120    Rule 2 threshold (seconds)
    MIN_CONNECTION_SECONDS   = 2400   Rule 3 threshold (seconds)
    THRESHOLD_MISSCONN       = 11000  Rule 4 threshold (seconds)
    APPLY_AT_CONNECTION_LEVEL = True  Rule application scope

Change these constants to retune the rules; no other code changes
are required.


LOGGING
-------
    "Fetched N rows / M connections"  - Rule 1 selection size
    "Rows flipped to EUEligible=False: N (M connections)"
                                      - effect of Rules 2-4

=======================================================================
"""

import logging

import duckdb
import pandas as pd

logger = logging.getLogger(__name__)

# Tables
SOURCE_TABLE = "TA_STANDARD_AKBAR_V2VF_EU"
TARGET_TABLE = "TA_STANDARD_AKBAR_V2VF_MISSCONN"

DB_PATH = r"C:\DuckDB\my_db.duckdb"

# Rule thresholds
MIN_DELAY_SECONDS = 120        # Rule 2: DelayInSecond < 120 -> not eligible
MIN_CONNECTION_SECONDS = 2400  # Rule 3: layover < 40 min -> not eligible
# Rule 4: IsMissConnection AND abs(DelayInSecond) - abs(DelayMissConnection) > THRESHOLD_MISSCONN -> not eligible
THRESHOLD_MISSCONN = 11000   


# EUEligible is a connection-level flag in the upstream pipeline
# (see _enforce_connection_level_consistency in the RIYAUSA script).
# True  -> a triggered rule flips EUEligible to False for the WHOLE ConnectionID.
# False -> only the triggering rows are flipped.
APPLY_AT_CONNECTION_LEVEL = True


def _fetch_rows(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Rule 1: every row of each ConnectionID that has a leg with
    EUEligible = TRUE AND IsMissConnection = TRUE."""
    return con.execute(f"""
        SELECT * FROM {SOURCE_TABLE}
        WHERE ConnectionID IN (
            SELECT ConnectionID FROM {SOURCE_TABLE}
            WHERE EUEligible IS TRUE AND IsMissConnection IS TRUE
        )
        ORDER BY ConnectionID, LegNo
    """).fetchdf()


def _rule2_low_delay(df: pd.DataFrame, is_miss: pd.Series) -> pd.Series:
    """Rule 2: IsMissConnection = True AND DelayInSecond < 120."""
    delay = pd.to_numeric(df["DelayInSecond"], errors="coerce")
    return is_miss & (delay < MIN_DELAY_SECONDS)  # NaN delay -> False


def _rule3_short_layover(df: pd.DataFrame, is_miss: pd.Series) -> pd.Series:
    """Rule 3: IsMissConnection = True at LegNo=X and, for LegNo=X+1 in the
    same connection,
        ScheduledDeparture(X+1) - ScheduledArrival(X) < 2400 seconds.
    """
    sched_arr = pd.to_datetime(df["ScheduledArrival"], errors="coerce")
    sched_dep = pd.to_datetime(df["ScheduledDeparture"], errors="coerce")

    # Look up leg X+1 by key (not by row position) so gaps in LegNo are safe.
    nxt = df[["ConnectionID", "LegNo"]].copy()
    nxt["LegNo"] = nxt["LegNo"] - 1  # leg X+1 lines up with leg X
    nxt["next_dep"] = sched_dep.values
    nxt = nxt.drop_duplicates(["ConnectionID", "LegNo"])

    keys = df[["ConnectionID", "LegNo"]].merge(
        nxt, on=["ConnectionID", "LegNo"], how="left"
    )
    next_dep = pd.Series(keys["next_dep"].values, index=df.index)

    layover_sec = (next_dep - sched_arr).dt.total_seconds()
    return is_miss & (layover_sec < MIN_CONNECTION_SECONDS)  # NaT -> False


def _rule4_large_delay_after_connection(
    df: pd.DataFrame,
    is_miss: pd.Series
) -> pd.Series:
    """
    Rule 4:
    IsMissConnection = TRUE
    AND DelayInSecond IS NOT NULL AND DelayMissConnection IS NOT NULL
    AND abs(DelayInSecond) - abs(DelayMissConnection) > THRESHOLD_MISSCONN
    """

    delay = pd.to_numeric(df["DelayInSecond"], errors="coerce")
    miss_delay = pd.to_numeric(df["DelayMissConnection"], errors="coerce")

    both_present = delay.notna() & miss_delay.notna()

    adjusted_delay = delay.abs() - miss_delay.abs()

    return (
        is_miss
        & both_present
        & (adjusted_delay > THRESHOLD_MISSCONN)
    )


def _apply_rules(df: pd.DataFrame) -> pd.DataFrame:
    is_miss = df["IsMissConnection"].fillna(False).astype(bool)

    trigger = (
    _rule2_low_delay(df, is_miss)
    | _rule3_short_layover(df, is_miss)
    | _rule4_large_delay_after_connection(df, is_miss)
)

    if APPLY_AT_CONNECTION_LEVEL:
        trigger = trigger.groupby(df["ConnectionID"], sort=False).transform("any")

    was_true = df["EUEligible"].eq(True)
    df["EUEligible"] = df["EUEligible"].mask(trigger, False)

    changed = trigger & was_true
    logger.info(
        f"Rows flipped to EUEligible=False: {int(changed.sum()):,} "
        f"({df.loc[changed, 'ConnectionID'].nunique():,} connections)"
    )
    return df


def process_table():
    con = duckdb.connect(DB_PATH)
    try:
        df = _fetch_rows(con)
        logger.info(f"Fetched {len(df):,} rows / {df['ConnectionID'].nunique():,} connections")

        df = _apply_rules(df)

        # Plain Python None/bool for DuckDB (same approach as the RIYAUSA script)
        df["EUEligible"] = pd.Series(
            [None if pd.isna(v) else bool(v) for v in df["EUEligible"]],
            index=df.index,
            dtype=object,
        )

        # Keep the time-limit rule consistent with the upstream pipeline:
        #   EUEligible IS NULL -> L1/L2 NULL
        #   EUEligible = FALSE -> L1/L2 FALSE
        #   EUEligible = TRUE  -> leave as-is
        con.register("res_df", df)
        con.execute(f"DROP TABLE IF EXISTS {TARGET_TABLE}")
        con.execute(f"""
            CREATE TABLE {TARGET_TABLE} AS
            SELECT * REPLACE (
                CAST(EUEligible AS BOOLEAN) AS EUEligible,
                CASE
                    WHEN EUEligible IS NULL THEN NULL
                    WHEN CAST(EUEligible AS BOOLEAN) = FALSE THEN FALSE
                    ELSE TRY_CAST(IsTimeLimitL1 AS BOOLEAN)
                END AS IsTimeLimitL1,
                CASE
                    WHEN EUEligible IS NULL THEN NULL
                    WHEN CAST(EUEligible AS BOOLEAN) = FALSE THEN FALSE
                    ELSE TRY_CAST(IsTimeLimitL2 AS BOOLEAN)
                END AS IsTimeLimitL2
            )
            FROM res_df
        """)
        con.unregister("res_df")
    finally:
        con.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    process_table()