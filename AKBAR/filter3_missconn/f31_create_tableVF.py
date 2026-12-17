import os
import shutil
import duckdb

# =====================================================
# CONFIG
# =====================================================
CSV_FILE = r"C:\Users\cagri\Desktop\Group1_REAnalyse\AkbarV2\VF\TA4_STANDARD_AKBAR04_V2VF\TA4_STANDARD_AKBAR04_V2VF.csv"
DB_PATH = r"C:\DuckDB\my_db.duckdb"
TABLE_NAME = "TA_STANDARD_AKBAR_V2VF"
RAW_TABLE = TABLE_NAME + "_raw"   # staging table used for de-duplication

# =====================================================
# CSV HEADER
# =====================================================
HEADER = (
    "Id,ConnectionID,PaxName,AgencyRefNumber,ETicketNo,FlightNumber,"
    "DepartureDate,FileName,BookingRef,AirlineCode,FromAirport,ToAirport,"
    "LastLegAirport,EUEligible,EUEligibleDuration,"
    "ExtraNote,FlightFound,LegNo,IsTimeLimitL1,IsTimeLimitL2,"
    "EUFlights_Id,Link_Id,DelayInSecond,Status,IsSingleFlight,"
    "IsMultiSegment,OperatingFlightNo,ScheduledDeparture,ScheduledArrival,"
    "ActualDeparture,ActualArrival,SourceData"
)

# =====================================================
# ADD HEADER IF MISSING
# =====================================================

with open(CSV_FILE, "r", encoding="utf-8-sig", errors="ignore") as f:
    first_line = f.readline().strip()

if not first_line.startswith("Id,ConnectionID"):
    print("Adding CSV header...")
    temp_file = CSV_FILE + ".tmp"
    with open(temp_file, "w", encoding="utf-8", newline="") as outfile:
        outfile.write(HEADER + "\n")
        with open(CSV_FILE, "r", encoding="utf-8-sig", errors="ignore") as infile:
            shutil.copyfileobj(infile, outfile)
    os.replace(temp_file, CSV_FILE)
    print("Header added successfully.")
else:
    print("Header already exists.")

con = duckdb.connect(DB_PATH)
con.execute(f"DROP TABLE IF EXISTS {TABLE_NAME}")
con.execute(f"DROP TABLE IF EXISTS {RAW_TABLE}")

print("Loading CSV into DuckDB (raw staging table)...")

def ts_expr(col):
    """Parse M/D/YYYY H:mm, M/D/YYYY H:mm:ss, M/D/YYYY, or ISO into TIMESTAMP."""
    c = f"TRIM({col})"
    return f"""COALESCE(
            TRY_STRPTIME({c}, '%m/%d/%Y %H:%M'),
            TRY_STRPTIME({c}, '%m/%d/%Y %H:%M:%S'),
            TRY_STRPTIME({c}, '%m/%d/%Y'),
            TRY_CAST({c} AS TIMESTAMP)
        )"""

# SQL macro expression equivalent to fix_scientific_notation logic:
# Matches patterns like 6.00E+11, 6.0E+18 and simplifies them to 6E11, 6E18
flight_clean_expr = """
    CASE 
        WHEN FlightNumber IS NULL THEN NULL
        ELSE REGEXP_REPLACE(TRIM(CAST(FlightNumber AS VARCHAR)), '(?i)^(\\d+)\\.0+E\\+?(\\d+)$', '\\1E\\2')
    END
"""

op_flight_clean_expr = """
    CASE 
        WHEN OperatingFlightNo IS NULL THEN NULL
        ELSE REGEXP_REPLACE(TRIM(CAST(OperatingFlightNo AS VARCHAR)), '(?i)^(\\d+)\\.0+E\\+?(\\d+)$', '\\1E\\2')
    END
"""

# =====================================================
# STEP 1: Load CSV into a RAW staging table (no de-dup yet)
# =====================================================
con.execute(f"""
    CREATE TABLE {RAW_TABLE} AS
    SELECT 
        CAST(Id AS VARCHAR)                                     AS Id,
        CAST(ConnectionID AS VARCHAR)                           AS ConnectionID,
        CAST(PaxName AS VARCHAR)                                AS PaxName,
        CAST(AgencyRefNumber AS VARCHAR)                        AS AgencyRefNumber,
        CAST(ETicketNo AS VARCHAR)                              AS ETicketNo,
        
        -- Clean FlightNumber
        {flight_clean_expr}                                     AS FlightNumber,
        {ts_expr('DepartureDate')}                              AS DepartureDate,
        CAST(FileName AS VARCHAR)                               AS FileName,
        CAST(BookingRef AS VARCHAR)                             AS BookingRef,
        CAST(AirlineCode AS VARCHAR)                            AS AirlineCode,
        CAST(FromAirport AS VARCHAR)                            AS FromAirport,
        CAST(ToAirport AS VARCHAR)                              AS ToAirport,
        CAST(LastLegAirport AS VARCHAR)                         AS LastLegAirport,
        TRY_CAST(EUEligible AS BOOLEAN)                         AS EUEligible,
        TRY_CAST(EUEligibleDuration AS INTEGER)                 AS EUEligibleDuration,
        CAST(ExtraNote AS VARCHAR)                              AS ExtraNote,
        TRY_CAST(FlightFound AS BOOLEAN)                        AS FlightFound,
        TRY_CAST(LegNo AS INTEGER)                              AS LegNo,
        TRY_CAST(IsTimeLimitL1 AS BOOLEAN)                      AS IsTimeLimitL1,
        TRY_CAST(IsTimeLimitL2 AS BOOLEAN)                      AS IsTimeLimitL2,
        CAST(EUFlights_Id AS VARCHAR)                           AS EUFlights_Id,
        CAST(Link_Id AS VARCHAR)                                AS Link_Id,
        TRY_CAST(DelayInSecond AS INTEGER)                      AS DelayInSecond,
        CAST(Status AS VARCHAR)                                 AS Status,
        TRY_CAST(IsSingleFlight AS BOOLEAN)                     AS IsSingleFlight,
        TRY_CAST(IsMultiSegment AS BOOLEAN)                     AS IsMultiSegment,
        
        -- Clean OperatingFlightNo
        {op_flight_clean_expr}                                  AS OperatingFlightNo,
        
        {ts_expr('ScheduledDeparture')}                         AS ScheduledDeparture,
        {ts_expr('ScheduledArrival')}                           AS ScheduledArrival,
        {ts_expr('ActualDeparture')}                            AS ActualDeparture,
        {ts_expr('ActualArrival')}                              AS ActualArrival,
        CAST(SourceData AS VARCHAR)                             AS SourceData
    FROM read_csv(
        '{CSV_FILE}',
        header=true,
        delim=',',
        quote='"',
        escape='"',
        all_varchar=true,
        nullstr=['', 'NULL', 'null'],
        ignore_errors=true,
        null_padding=true,
        strict_mode=false,
        sample_size=-1
    )
""")

raw_count = con.execute(f"SELECT COUNT(*) FROM {RAW_TABLE}").fetchone()[0]
print(f"Raw rows loaded : {raw_count:,}")

# =====================================================
# STEP 2: Report duplicates (same logic as your SQL query)
# =====================================================
dup_groups = con.execute(f"""
    SELECT ConnectionID, LegNo, COUNT(*) AS DuplicateCount
    FROM {RAW_TABLE}
    WHERE ConnectionID IS NOT NULL
    GROUP BY ConnectionID, LegNo
    HAVING COUNT(*) > 1
    ORDER BY DuplicateCount DESC
    LIMIT 100
""").fetchall()

total_dup_rows = con.execute(f"""
    SELECT COALESCE(SUM(cnt - 1), 0)
    FROM (
        SELECT ConnectionID, LegNo, COUNT(*) AS cnt
        FROM {RAW_TABLE}
        WHERE ConnectionID IS NOT NULL
        GROUP BY ConnectionID, LegNo
        HAVING COUNT(*) > 1
    )
""").fetchone()[0]

print(f"Duplicate groups (ConnectionID, LegNo) : {len(dup_groups):,}")
print(f"Duplicate rows to remove               : {total_dup_rows:,}")
if dup_groups:
    print("\nTop duplicate groups (ConnectionID | LegNo | Count):")
    for cid, leg, cnt in dup_groups[:20]:
        print(f"  {cid} | {leg} | {cnt}")

# =====================================================
# STEP 3: De-duplicate -> final table
#
# Definition of "duplicate" matches your SQL exactly:
#   rows that share the same (ConnectionID, LegNo)
#   where ConnectionID IS NOT NULL.
#
# - For rows with ConnectionID IS NOT NULL we keep exactly ONE
#   row per (ConnectionID, LegNo) group. Rows whose LegNo is NULL
#   are treated as one group per ConnectionID (standard SQL grouping).
# - Rows with ConnectionID IS NULL are NOT de-duplicated (your SQL
#   filters them out with WHERE ConnectionID IS NOT NULL), so we
#   keep all of them unchanged.
#
# The surviving row in each group is the one with the smallest Id
# (deterministic tie-breaker). Replace ORDER BY Id with any other
# column if you prefer a different survivor.
# =====================================================
print("\nDe-duplicating into final table...")

con.execute(f"""
    CREATE TABLE {TABLE_NAME} AS
    SELECT * EXCLUDE (_rn) FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY ConnectionID, LegNo
                ORDER BY Id
            ) AS _rn
        FROM {RAW_TABLE}
        WHERE ConnectionID IS NOT NULL
    )
    WHERE _rn = 1
    UNION ALL
    SELECT * FROM {RAW_TABLE}
    WHERE ConnectionID IS NULL
""")

# Drop the staging table now that the final table is built
con.execute(f"DROP TABLE IF EXISTS {RAW_TABLE}")

# =====================================================
# STEP 4: Reset EUEligible to NULL (as in your original script)
# =====================================================
print("Resetting EUEligible to NULL...")
con.execute(f"UPDATE {TABLE_NAME} SET EUEligible = NULL")
print("EUEligible reset successfully.")

# =====================================================
# STEP 5: Summary
# =====================================================
row_count = con.execute(f"SELECT COUNT(*) FROM {TABLE_NAME}").fetchone()[0]
eu_null_count = con.execute(f"""
    SELECT COUNT(*) FROM {TABLE_NAME} WHERE EUEligible IS NULL
""").fetchone()[0]

# Sanity check: no duplicates should remain
remaining_dups = con.execute(f"""
    SELECT COALESCE(SUM(cnt - 1), 0)
    FROM (
        SELECT ConnectionID, LegNo, COUNT(*) AS cnt
        FROM {TABLE_NAME}
        WHERE ConnectionID IS NOT NULL
        GROUP BY ConnectionID, LegNo
        HAVING COUNT(*) > 1
    )
""").fetchone()[0]

print()
print("=" * 60)
print(f"Table created       : {TABLE_NAME}")
print(f"Raw rows loaded     : {raw_count:,}")
print(f"Rows after de-dup   : {row_count:,}")
print(f"Duplicates removed  : {raw_count - row_count:,}")
print(f"Remaining duplicates: {remaining_dups:,}  (should be 0)")
print(f"EUEligible NULL     : {eu_null_count:,}")
print("=" * 60)

# =====================================================
# COLUMNS (Showing Types)
# =====================================================
print("\nColumns:")
for row in con.execute(f"DESCRIBE {TABLE_NAME}").fetchall():
    print(f"{row[0]} ({row[1]})")

print("\nSample Rows:")
print(con.execute(f"SELECT * FROM {TABLE_NAME} LIMIT 5").fetchdf())
con.close()
print("\nDone.")
