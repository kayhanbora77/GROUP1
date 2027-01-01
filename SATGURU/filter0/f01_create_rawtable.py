"""
process_flight_excel.py (Multi-file Excel Loader for DuckDB)

1.Excel ingestion: Reads multiple .xlsx files using Polars and calamine.
2.Data cleaning: Trims whitespace, converts NULL-like values to actual NULL, and removes trailing .0 from selected columns.
3.Metadata: Generates UUIDs and records source filenames.
4.Flight normalization: Converts BS0346 to BS346 and extracts airline codes.
5.Date parsing: Converts departure dates using day-first formats.
6.Data consolidation: Combines all files using pl.concat(..., how="diagonal").
7.DuckDB loading: Drops and recreates SATGURU_RAW, inserts the data, and verifies row counts inside a transaction.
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

NUMERIC_TEXT_COLS = { "TDNR", "ORIT", "ORIGINALTKTNO", "YEAR", "HOUR", "MIN",}
NULL_WORDS = {"null", "none", "nan", "n/a"}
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


def normalize_flight_number(value: str | None) -> str | None:
    """
    Airline IATA code is always exactly 2 characters.

    Examples:
        BI097   -> BI97,  Airline Iata Code=BI
        AC057   -> AC57,  Airline Iata Code=AC
        BG048   -> BG48,  Airline Iata Code=BG
        P0915   -> P915,  Airline Iata Code=P9
        8U0438  -> 8U438, Airline Iata Code=8U
        4Z0179  -> 4Z179, Airline Iata Code=4Z
        8M0233  -> 8M233, Airline Iata Code=8M
        EK0008  -> EK8,   Airline Iata Code=EK
    """

    if value is None:
        return None

    value = re.sub(r"\s+", "", str(value)).upper()

    if not value or value.lower() in NULL_WORDS:
        return None

    # Special handling for P followed by zero-padded flight digits For SATGURU only
    if re.fullmatch(r"P0[0-9]+", value):
        return "P" + value[1:].lstrip("0")

    # At least 2 characters: airline code + flight number
    if len(value) < 3:
        return value

    airline_code = value[:2]
    flight_number = value[2:]

    # Validate airline code: letter/digit combinations
    if not re.fullmatch(IATA_RE, airline_code):
        return value

    # Validate numeric flight number
    if not flight_number.isdigit():
        return value

    # Remove leading zeros
    flight_number = flight_number.lstrip("0")

    # Reject flight numbers containing only zeros
    if not flight_number:
        return airline_code

    return airline_code + flight_number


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
# STEP 2 - TRIM TEXT, BLANK -> NULL
# ----------------------------------------------------------------------
def clean_text_and_number_columns(df: pl.DataFrame) -> pl.DataFrame:
    exprs = []

    for c in df.columns:
        s = pl.col(c).str.strip_chars()
        # Remove trailing .0 from numeric-text columns
        if c in NUMERIC_TEXT_COLS:
            s = s.str.replace(r"\.0$", "")
        # Convert blank and NULL-like strings to actual NULL
        is_null = (
            (s == "") |
            s.str.to_lowercase().is_in(NULL_WORDS)
        )
        exprs.append(
            pl.when(is_null)
            .then(None)
            .otherwise(s)
            .alias(c)
        )
    return df.with_columns(exprs)


def add_uuid_and_source(df: pl.DataFrame, source_name: str) -> pl.DataFrame:
    if any(c.upper() == "ID" for c in df.columns):
        raise ValueError("Source file already contains an ID column.")

    if any(c.upper() == "SOURCEFILE" for c in df.columns):
        raise ValueError("Source file already contains a SOURCEFILE column.")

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

        # Normalize flight numbers using Python function
        cleaned = pl.col(col).map_elements(
            normalize_flight_number,
            return_dtype=pl.String
        )
        # Extract airline code
        expressions.append(
            cleaned.str.extract(IATA_RE, 1)
            .alias(f"AIRLINECODE{suffix}")
        )
        # Store normalized flight number
        expressions.append(
            cleaned.alias(col)
        )

    return df.with_columns(expressions)


# ----------------------------------------------------------------------
# STEP 4 - PARSE DATES
# ----------------------------------------------------------------------
def parse_dates(df: pl.DataFrame, source_name: str) -> tuple[pl.DataFrame, int]:
    """Parse departure dates and return (DataFrame, total invalid date cells)."""
    invalid_date_count = 0

    for col in DATE_COLS:
        if col not in df.columns:
            continue

        parsed = pl.coalesce([
            pl.col(col).str.strptime(pl.Datetime("us"), format=fmt, strict=False, exact=True)
            for fmt in DATE_FORMATS
        ])
        result = df.with_columns(parsed.alias("__parsed"))

        bad = result.filter(
            pl.col(col).is_not_null() & pl.col("__parsed").is_null()
        ).select(col)
        invalid_count = bad.height
        invalid_date_count += invalid_count

        if invalid_count:
            print(f"\nWARNING [{source_name}]: {invalid_count:,} invalid date value(s) in {col}:")
            print(bad.unique().head(20))

        df = result.with_columns(pl.col("__parsed").alias(col)).drop("__parsed")

    return df, invalid_date_count


def print_file_summary(
    source_name: str,
    df: pl.DataFrame,
    invalid_date_count: int,
) -> None:
    """Print per-file quality metrics after cleaning and normalization."""
    row_count = df.height

    # Count missing flight-number cells across all expected flight columns.
    # A missing column contributes one missing value per source row.
    missing_flight_cells = 0
    for col in FLIGHT_NUMBER_COLS:
        if col in df.columns:
            missing_flight_cells += df.get_column(col).null_count()
        else:
            missing_flight_cells += row_count

    # Also report rows where none of the expected flight numbers is populated.
    available_flight_cols = [c for c in FLIGHT_NUMBER_COLS if c in df.columns]
    if available_flight_cols:
        rows_without_any_flight = df.select(
            pl.all_horizontal([pl.col(c).is_null() for c in available_flight_cols]).sum()
        ).item()
        # If an expected column is absent, the available columns still determine
        # whether a row has any flight number; missing-column cells are counted above.
    else:
        rows_without_any_flight = row_count

    duplicate_ids = (
        df.get_column("Id").is_duplicated().sum()
        if "Id" in df.columns else 0
    )

    print(f"\n--- FILE QUALITY SUMMARY: {source_name} ---")
    print(f"Rows processed:                  {row_count:,}")
    print(f"Invalid departure-date values:   {invalid_date_count:,}")
    print(f"Missing flight-number cells:     {missing_flight_cells:,}")
    print(f"Rows with no flight number:      {rows_without_any_flight:,}")
    print(f"Duplicate generated IDs:         {duplicate_ids:,}")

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
        df = clean_text_and_number_columns(df)        
        df = add_uuid_and_source(df, name)
        df = process_flight_columns(df)
        df, invalid_date_count = parse_dates(df, name)
        print_file_summary(name, df, invalid_date_count)
        frames.append(df)

    if not frames:
        raise RuntimeError("All files were empty - nothing to load.")

    combined = pl.concat(frames, how="diagonal")

    print(f"\nProcessed rows (all files combined): {combined.height:,}")
    insert_into_duckdb(combined, DB_PATH, TABLE_NAME)
    
if __name__ == "__main__":
    main()