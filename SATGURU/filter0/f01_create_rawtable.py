"""
process_flight_excel.py (Multi-file Excel Loader for DuckDB)

1. Reads every Excel file matching EXCEL_GLOB from EXCEL_FOLDER using Polars.
2. Normalizes column names (trim + uppercase).
3. Converts all columns to String to preserve ticket numbers, codes and
   leading zeros.
4. Trims text values and converts blank/null-like values to NULL.
5. Adds a UUID ("Id") and source filename ("SOURCEFILE") to every row.
6. Cleans FLIGHTNUMBER1-4 and extracts AIRLINECODE1-4.
7. Parses DEPARTUREDATE1-4 (day first: 02/01/2023 = 2 January 2023).
8. Combines data from all Excel files into a single Polars DataFrame.
9. Loads the consolidated dataset into a DuckDB table.
10. Removes the trailing 'A' from flight numbers matching '^BS\\d+A$'.
"""

import glob
import os
import re
import uuid

import duckdb
import polars as pl

# ----------------------------------------------------------------------
# CONFIG
# ----------------------------------------------------------------------

EXCEL_FOLDER = r"C:\Users\cagri\Desktop\Group1_REAnalyse\SatGuru\filter0"
EXCEL_GLOB = "*.xlsx"  # Change to "*.xls" if your files use that extension

DB_PATH = r"C:\DuckDB\my_db.duckdb"
TABLE_NAME = "SATGURU_RAW"

TRUNCATE_BEFORE_LOAD = True

FLIGHT_NUMBER_COLS = [f"FLIGHTNUMBER{i}" for i in range(1, 5)]
DATE_COLS = [f"DEPARTUREDATE{i}" for i in range(1, 5)]
AIRPORT_COLS = [f"AIRPORT{i}" for i in range(1, 6)]

# Day-first only. Do not add %m/%d/%Y: it would silently swap day and month.
DATE_FORMATS = [
    "%d/%m/%Y", "%d/%m/%Y %H:%M:%S", "%d/%m/%Y %H:%M",
    "%d-%b-%y", "%d-%b-%Y",
    "%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M", "%Y-%m-%d",  # real Excel date cells
]

# These columns must remain VARCHAR in DuckDB (names are upper-cased on read).
VARCHAR_COLS = {
    "PAXNAME", "BOOKINGREF", "BRANCHID", "TRIPTYPE", "GDSPNR", "AIRLINEPNR",
    "AIRLINECODE", "ETICKETNO", *FLIGHT_NUMBER_COLS, *AIRPORT_COLS,
}

NULL_WORDS = ["nan", "none", "null"]
NO_NULLWORD_COLS = set(AIRPORT_COLS)   # "NAN" = Nadi is a valid IATA code

IATA_RE = r"^([A-Za-z][A-Za-z0-9]|[0-9][A-Za-z])"

# ----------------------------------------------------------------------
# HELPERS
# ----------------------------------------------------------------------
def quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def validate_table_name(name: str) -> None:
    parts = name.split(".")
    if not parts or any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", p) for p in parts):
        raise ValueError(f"Invalid DuckDB table name: {name!r}")

# ----------------------------------------------------------------------
# STEP 1 - FIND + READ EXCEL FILES
# ----------------------------------------------------------------------
def list_excel_files(folder: str, pattern: str) -> list[str]:
    if not os.path.isdir(folder):
        raise FileNotFoundError(f"Folder not found: {folder}")
    files = sorted(
        f for f in glob.glob(os.path.join(folder, pattern))
        if not os.path.basename(f).startswith("~$")   # Excel lock files
    )
    if not files:
        raise FileNotFoundError(f"No files matching {pattern!r} in {folder}")
    return files


def read_excel_file(path: str) -> pl.DataFrame:
    """Read an Excel file with every column as String."""
    df = pl.read_excel(path, engine="calamine", read_options={"dtypes": "string"})

    # Normalise header names: trim + upper-case
    df = df.rename({c: c.strip().upper() for c in df.columns})
    df = df.with_columns([pl.col(c).cast(pl.String) for c in df.columns])

    missing = [c for c in [*FLIGHT_NUMBER_COLS, *DATE_COLS, *AIRPORT_COLS] if c not in df.columns]
    if missing:
        print(f"WARNING [{os.path.basename(path)}]: missing column(s): {', '.join(missing)}")

    print(f"  {os.path.basename(path)}: {df.height:,} rows, {df.width} cols")
    return df

# ----------------------------------------------------------------------
# STEP 2 - TRIM TEXT, BLANK -> NULL, ADD Id / SourceFile
# ----------------------------------------------------------------------
def clean_text_columns(df: pl.DataFrame) -> pl.DataFrame:
    exprs = []
    for c in df.columns:
        s = pl.col(c).str.strip_chars()
        if c in NO_NULLWORD_COLS:
            is_null = (s == "") | (s == "NULL")        # exact upper-case NULL text only
        else:
            is_null = (s == "") | s.str.to_lowercase().is_in(NULL_WORDS)
        exprs.append(pl.when(is_null).then(None).otherwise(s).alias(c))
    return df.with_columns(exprs)


def check_ticket_numbers(df: pl.DataFrame, source_name: str) -> pl.DataFrame:
    """Drop a trailing '.0' and warn about tickets stored as scientific notation."""
    if "ETICKETNO" not in df.columns:
        return df
    df = df.with_columns(pl.col("ETICKETNO").str.replace(r"\.0$", ""))
    bad = df.filter(pl.col("ETICKETNO").str.contains(r"(?i)^\d+(\.\d+)?E\+?\d+$"))
    if bad.height:
        print(f"\nWARNING [{source_name}]: {bad.height:,} ETICKETNO value(s) are in "
              "scientific notation. Digits may be lost; check the source file.")
    return df


def add_uuid_and_source(df: pl.DataFrame, source_name: str) -> pl.DataFrame:
    if "Id" in df.columns:
        raise ValueError("Source file already contains an 'Id' column.")
    ids = pl.Series("Id", [str(uuid.uuid4()) for _ in range(df.height)], dtype=pl.String)
    df = df.with_columns(ids, pl.lit(source_name).alias("SOURCEFILE"))
    return df.select(["Id", "SOURCEFILE", *[c for c in df.columns if c not in ("Id", "SOURCEFILE")]])

# ----------------------------------------------------------------------
# STEP 3 - NORMALIZE FLIGHT NUMBERS AND EXTRACT AIRLINE CODES
# ----------------------------------------------------------------------
def process_flight_columns(df: pl.DataFrame) -> pl.DataFrame:
    expressions = []
    for col in FLIGHT_NUMBER_COLS:
        if col not in df.columns:
            continue
        suffix = col.removeprefix("FLIGHTNUMBER")

        no_space = pl.col(col).str.replace_all(r"\s+", "")
        cleaned = (
            pl.when(no_space.str.to_lowercase().is_in(NULL_WORDS))
            .then(None)
            .otherwise(no_space)
        )
        # AIRLINECODE1-4; the source AIRLINECODE column is left unchanged.
        expressions.append(cleaned.str.extract(IATA_RE, 1).alias(f"AIRLINECODE{suffix}"))
        expressions.append(cleaned.alias(col))
    return df.with_columns(expressions)

# ----------------------------------------------------------------------
# STEP 4 - PARSE DATES
# ----------------------------------------------------------------------
def parse_dates(df: pl.DataFrame, source_name: str) -> pl.DataFrame:
    for col in DATE_COLS:
        if col not in df.columns:
            continue

        parsed = pl.coalesce([
            pl.col(col).str.strptime(pl.Datetime("us"), format=fmt, strict=False, exact=True)
            for fmt in DATE_FORMATS
        ])
        result = df.with_columns(parsed.alias("__parsed"))

        bad = result.filter(pl.col(col).is_not_null() & pl.col("__parsed").is_null()).select(col)
        if bad.height:
            print(f"\nWARNING [{source_name}]: {bad.height:,} invalid date value(s) in {col}:")
            print(bad.unique().head(20))

        df = result.with_columns(pl.col("__parsed").alias(col)).drop("__parsed")
    return df

# ----------------------------------------------------------------------
# STEP 5 - INSERT INTO DUCKDB
# ----------------------------------------------------------------------
def insert_into_duckdb(df: pl.DataFrame, db_path: str, table_name: str) -> None:
    validate_table_name(table_name)
    active_varchar_cols = VARCHAR_COLS.intersection(df.columns)

    con = duckdb.connect(db_path)
    try:
        con.register("flight_data_df", df)
        table_sql = ".".join(quote_identifier(p) for p in table_name.split("."))
        columns_sql = ", ".join(quote_identifier(c) for c in df.columns)
        select_sql = ", ".join(
            f"CAST({quote_identifier(c)} AS VARCHAR) AS {quote_identifier(c)}"
            if c in active_varchar_cols else quote_identifier(c)
            for c in df.columns
        )

        con.execute("BEGIN TRANSACTION")
        try:
            if TRUNCATE_BEFORE_LOAD:
                con.execute(f"DROP TABLE IF EXISTS {table_sql}")
            con.execute(
                f"CREATE TABLE IF NOT EXISTS {table_sql} AS "
                f"SELECT {select_sql} FROM flight_data_df WHERE FALSE"
            )

            before = con.execute(f"SELECT COUNT(*) FROM {table_sql}").fetchone()[0]
            con.execute(
                f"INSERT INTO {table_sql} ({columns_sql}) SELECT {select_sql} FROM flight_data_df"
            )
            after = con.execute(f"SELECT COUNT(*) FROM {table_sql}").fetchone()[0]

            if after - before != df.height:
                raise RuntimeError(f"Row-count mismatch: source={df.height:,}, "
                                   f"inserted={after - before:,}")
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise

        print(f"\nSuccessfully loaded: {table_name}")
        print(f"Source rows:   {df.height:,}")
        print(f"Target rows:   {after:,}")
    finally:
        con.close()

# ----------------------------------------------------------------------
# STEP 6 - FIX BS FLIGHT NUMBERS ('^BS\d+A$')
# ----------------------------------------------------------------------
def fix_flightno_suffix(db_path: str, table_name: str) -> None:
    """Strip the stray trailing 'A' from BS flight numbers (e.g. BS123A -> BS123)."""
    validate_table_name(table_name)
    table_sql = ".".join(quote_identifier(p) for p in table_name.split("."))
    pattern = r"^BS\d+A$"

    con = duckdb.connect(db_path)
    try:
        existing = {r[0] for r in con.execute(f"DESCRIBE {table_sql}").fetchall()}
        for col in FLIGHT_NUMBER_COLS:
            if col not in existing:
                continue
            col_sql = quote_identifier(col)
            n = con.execute(
                f"SELECT COUNT(*) FROM {table_sql} WHERE regexp_matches({col_sql}, ?)", [pattern]
            ).fetchone()[0]
            if n:
                con.execute(
                    f"UPDATE {table_sql} SET {col_sql} = regexp_replace({col_sql}, 'A$', '') "
                    f"WHERE regexp_matches({col_sql}, ?)", [pattern]
                )
            print(f"{col} fix: {n:,} row(s) updated")
    finally:
        con.close()

# ----------------------------------------------------------------------
# MAIN
# ----------------------------------------------------------------------
def main() -> None:
    files = list_excel_files(EXCEL_FOLDER, EXCEL_GLOB)
    print(f"Found {len(files)} Excel file(s) in {EXCEL_FOLDER}")

    frames: list[pl.DataFrame] = []
    for path in files:
        name = os.path.basename(path)
        df = read_excel_file(path)
        if df.height == 0:
            print(f"  {name}: empty, skipped")
            continue
        df = clean_text_columns(df)
        df = check_ticket_numbers(df, name)
        df = add_uuid_and_source(df, name)
        df = process_flight_columns(df)
        df = parse_dates(df, name)
        frames.append(df)

    if not frames:
        raise RuntimeError("All files were empty - nothing to load.")

    combined = pl.concat(frames, how="diagonal")

    print(f"\nProcessed rows (all files combined): {combined.height:,}")
    insert_into_duckdb(combined, DB_PATH, TABLE_NAME)
    fix_flightno_suffix(DB_PATH, TABLE_NAME)

if __name__ == "__main__":
    main()