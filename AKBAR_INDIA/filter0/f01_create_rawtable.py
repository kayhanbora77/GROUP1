"""
process_flight_excel.py (Multi-file, multi-sheet Excel Loader for DuckDB)

1.  Reads EVERY sheet of every Excel file matching EXCEL_GLOB in EXCEL_FOLDER (Polars + calamine).
2.  Normalizes column names (trim + uppercase) and reads everything as String.
3.  Trims text, converts blank/null-like values to NULL.
4.  Adds a UUID ("Id", DuckDB UUID type), SOURCEFILE and SHEETNAME.
5.  FLIGHTNO1-4:
      - removes "-" / spaces and leading zeros   (AA-0542 -> AA542, JL-0061 -> JL61)
      - digit-only values get the airline code of the same ticket (nearest leg)
      - extracts AIRLINECODE1-4
      - BS123A -> BS123
6.  AIRPORT1-4 ("ORD/LHR","LHR/DEL",...) -> AIRPORT1-5 (ORD, LHR, DEL, LHR, PHL),
    dropping an airport that repeats the previous one.
7.  Dates (DAIS, FIRSTSECTORDATE, LASTSECTORDATE, FLIGHTDATE1-4) -> DATE.
    FLIGHTDATEn without a year ("16-Jan") takes the year of the previous leg
    (FLIGHTDATE1 uses the FIRSTSECTORDATE year). If that makes the date earlier
    than the previous leg, the year is bumped by one (28-Dec-26 -> 03-Jan = 03-Jan-27).
8.  Loads the combined data into DuckDB table AKBARINDIA_RAW.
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

EXCEL_FOLDER = r"C:\Users\cagri\Desktop\Group1_REAnalyse\Akbar_India\filter0"           
EXCEL_GLOB = "*.xlsx"  # Change to "*.xls" if your files use that extension

DB_PATH = r"C:\DuckDB\my_db.duckdb"
TABLE_NAME = "AKBARINDIA_RAW"

TRUNCATE_BEFORE_LOAD = True

# NOTE: column names are upper-cased on read, so every name below must be UPPER CASE.
FLIGHT_NUMBER_COLS = ["FLIGHTNO1", "FLIGHTNO2", "FLIGHTNO3", "FLIGHTNO4"]
AIRPORT_COLS = ["AIRPORT1", "AIRPORT2", "AIRPORT3", "AIRPORT4"]
MAX_AIRPORTS = 5

HEADER_DATE_COLS = ["DAIS", "FIRSTSECTORDATE", "LASTSECTORDATE"]
FLIGHT_DATE_COLS = ["FLIGHTDATE1", "FLIGHTDATE2", "FLIGHTDATE3", "FLIGHTDATE4"]
DATE_COLS = HEADER_DATE_COLS + FLIGHT_DATE_COLS

DATE_FORMATS = [
    "%m/%d/%Y %H:%M:%S", "%m/%d/%Y %H:%M", "%m/%d/%Y",   # 5/9/2018 = 9 May 2018
    "%d-%b-%y", "%d-%b-%Y",                              # 5-Jan-20 / 5-Jan-2020
    "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d",
    "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S%.f",
    "%d/%m/%Y", "%Y-%m-%d %H:%M:%S%.f",                  # last resort
]

# "16-Jan", "16 Jan", "16/Jan"  (day + month name, no year)
NO_YEAR_RE = r"^\d{1,2}[-\s/]?[A-Za-z]{3}$"

# These columns must remain VARCHAR in DuckDB.
VARCHAR_COLS = {
    "TRNN", "TDNR", "STAT", "PNRR", "PAXNAME", "ORIT", "ORIGINALTKTNO",
    "FLIGHTNO1", "FLIGHTNO2", "FLIGHTNO3", "FLIGHTNO4",
    "AIRPORT1", "AIRPORT2", "AIRPORT3", "AIRPORT4", "AIRPORT5",
}
UUID_COLS = {"Id"}

NULL_WORDS = ["nan", "none", "null"]
NO_NULLWORD_COLS = set(AIRPORT_COLS)   # "NAN" = Nadi is a valid IATA code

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
# STEP 1 - FIND + READ EXCEL FILES (ALL SHEETS)
# ----------------------------------------------------------------------

def list_excel_files(folder: str, pattern: str) -> list[str]:
    if not os.path.isdir(folder):
        raise FileNotFoundError(f"Folder not found: {folder}")
    files = sorted(glob.glob(os.path.join(folder, pattern)))
    # skip Excel temp/lock files such as ~$file.xlsx
    files = [f for f in files if not os.path.basename(f).startswith("~$")]
    if not files:
        raise FileNotFoundError(f"No files matching {pattern!r} in {folder}")
    return files


def read_excel_file(path: str) -> list[tuple[str, pl.DataFrame]]:
    """Read ALL sheets of a workbook. Everything is read as String."""
    sheets = pl.read_excel(
        path, sheet_id=0, engine="calamine", read_options={"dtypes": "string"}
    )  # sheet_id=0 -> dict {sheet_name: DataFrame}

    result = []
    for sheet_name, df in sheets.items():
        if df.height == 0 or df.width == 0:
            print(f"  {os.path.basename(path)} [{sheet_name}]: empty, skipped")
            continue
        df = df.rename({c: c.strip().upper() for c in df.columns})
        df = df.with_columns([pl.col(c).cast(pl.String) for c in df.columns])
        df = df.with_columns(pl.lit(sheet_name).alias("SHEETNAME"))
        print(f"  {os.path.basename(path)} [{sheet_name}]: {df.height:,} rows, {df.width} cols")
        result.append((sheet_name, df))
    return result

# ----------------------------------------------------------------------
# STEP 2 - TRIM TEXT, BLANK -> NULL, ADD Id / SOURCEFILE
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


def add_uuid_and_source(df: pl.DataFrame, source_name: str) -> pl.DataFrame:
    if "Id" in df.columns:
        raise ValueError("Source file already contains an 'Id' column.")
    ids = pl.Series("Id", [str(uuid.uuid4()) for _ in range(df.height)], dtype=pl.String)
    df = df.with_columns(ids, pl.lit(source_name).alias("SOURCEFILE"))
    first = ["Id", "SOURCEFILE"]
    return df.select([*first, *[c for c in df.columns if c not in first]])

# ----------------------------------------------------------------------
# STEP 3 - FLIGHT NUMBERS
# ----------------------------------------------------------------------

IATA_RE = r"^([A-Z][A-Z0-9]|[0-9][A-Z])"


def process_flight_columns(df: pl.DataFrame, source_name: str) -> pl.DataFrame:
    present = [c for c in FLIGHT_NUMBER_COLS if c in df.columns]
    if not present:
        return df

    # a) remove "-" and whitespace, upper-case, empty -> NULL
    df = df.with_columns([
        pl.when(pl.col(c).str.replace_all(r"[\s\-]+", "") == "")
        .then(None)
        .otherwise(pl.col(c).str.replace_all(r"[\s\-]+", "").str.to_uppercase())
        .alias(c)
        for c in present
    ])

    # b) airline code of every leg that has one (digit-only values have none)
    code_cols = {c: f"__code_{c}" for c in present}
    df = df.with_columns([
        pl.when(~pl.col(c).str.contains(r"^\d+$"))
        .then(pl.col(c).str.extract(IATA_RE, 1))
        .alias(code_cols[c])
        for c in present
    ])

    # c) final value + AIRLINECODE (digit-only legs borrow the nearest leg's airline code)
    exprs = []
    for i, c in enumerate(present):
        order = sorted(range(len(present)), key=lambda j: (abs(j - i), j))
        fill_code = pl.coalesce([pl.col(code_cols[present[j]]) for j in order])

        digits_only = pl.col(c).str.contains(r"^\d+$")
        num_stripped = pl.col(c).str.replace(r"^0+(\d)", "${1}")                 # 0542 -> 542
        coded_stripped = pl.col(c).str.replace(r"^([A-Z0-9]{2})0+(\d)", "${1}${2}")  # EK0542 -> EK542

        value = (
            pl.when(digits_only)
            .then(pl.concat_str([fill_code, num_stripped], ignore_nulls=True))
            .otherwise(coded_stripped)
        )
        suffix = c.replace("FLIGHTNO", "")
        exprs.append(value.alias(c))
        exprs.append(
            pl.when(pl.col(c).is_not_null()).then(fill_code).alias(f"AIRLINECODE{suffix}")
        )
    df = df.with_columns(exprs)

    # d) former f12: BS123A -> BS123
    df = df.with_columns([
        pl.col(c).str.replace(r"^(BS\d+)A$", "${1}").alias(c) for c in present
    ])

    df = df.drop(list(code_cols.values()))

    # e) report digit-only values for which no airline code could be found
    for c in present:
        n = df.filter(pl.col(c).str.contains(r"^\d+$")).height
        if n:
            print(f"WARNING [{source_name}]: {n:,} value(s) in {c} have no airline code to prefix.")
    return df

# ----------------------------------------------------------------------
# STEP 4 - AIRPORTS: AIRPORT1-4 ("ORD/LHR") -> AIRPORT1-5
# ----------------------------------------------------------------------

def split_airports(df: pl.DataFrame, source_name: str) -> pl.DataFrame:
    present = [c for c in AIRPORT_COLS if c in df.columns]
    if not present:
        return df

    tokens = pl.concat_list([
        pl.col(c).fill_null("").str.to_uppercase().str.split("/") for c in present
    ])
    airports = (
        tokens
        .list.eval(pl.element().str.strip_chars())
        .list.eval(pl.element().filter(~pl.element().is_in(["", "NULL"])))
        # drop an airport that repeats the previous one (LHR,LHR -> LHR)
        .list.eval(
            pl.element().filter(
                pl.element().shift(1).is_null() | (pl.element() != pl.element().shift(1))
            )
        )
    )
    df = df.with_columns(airports.alias("__airports"))

    longest = df.select(pl.col("__airports").list.len().max()).item()
    if longest and longest > MAX_AIRPORTS:
        print(f"WARNING [{source_name}]: a row has {longest} airports; only {MAX_AIRPORTS} are kept.")

    df = df.with_columns([
        pl.col("__airports").list.get(i, null_on_oob=True).alias(f"AIRPORT{i + 1}")
        for i in range(MAX_AIRPORTS)
    ])
    return df.drop("__airports")

# ----------------------------------------------------------------------
# STEP 5 - DATES
# ----------------------------------------------------------------------

def _parse_text_date(col: str) -> pl.Expr:
    """Try every known format on a String column; result is a Date."""
    return pl.coalesce([
        pl.col(col).str.strptime(pl.Datetime, format=fmt, strict=False, exact=True)
        for fmt in DATE_FORMATS
    ]).dt.date()


def _warn_invalid(df_before: pl.DataFrame, parsed: pl.Expr, col: str, source_name: str) -> None:
    check = df_before.with_columns(parsed.alias("__parsed"))
    bad = check.filter(pl.col(col).is_not_null() & pl.col("__parsed").is_null()).select(col)
    if bad.height:
        print(f"\nWARNING [{source_name}]: {bad.height:,} invalid date value(s) in {col}:")
        print(bad.unique().head(20))


def parse_dates(df: pl.DataFrame, source_name: str) -> pl.DataFrame:
    # a) header dates: full dates only
    for col in HEADER_DATE_COLS:
        if col not in df.columns:
            continue
        parsed = _parse_text_date(col)
        _warn_invalid(df, parsed, col, source_name)
        df = df.with_columns(parsed.alias(col))

    # b) flight dates. Three kinds of input:
    #    "12-Jan-23" / "2023-01-12"  full date
    #    "16-Jan", "05MAR"           no year
    #    "2026-03-05"                Excel turned "5-Mar" into a date of the CURRENT year (wrong year)
    # The year is therefore taken from the ticket: previous leg, or FIRSTSECTORDATE for leg 1.
    # A full date is kept only if its year lies between that reference year and the
    # LASTSECTORDATE year; otherwise only its day+month are used.
    done: list[str] = []
    for col in FLIGHT_DATE_COLS:
        if col not in df.columns:
            continue

        text = pl.col(col)
        full = _parse_text_date(col)
        no_year = text.str.contains(NO_YEAR_RE)

        prev_dates = [pl.col(p) for p in reversed(done)]       # nearest previous leg first
        ref_dates = prev_dates + ([pl.col("FIRSTSECTORDATE")] if "FIRSTSECTORDATE" in df.columns else [])

        if not ref_dates:
            parsed = pl.when(no_year).then(None).otherwise(full)
        else:
            ref_year = pl.coalesce(ref_dates).dt.year()
            last_year = (
                pl.col("LASTSECTORDATE").dt.year()
                if "LASTSECTORDATE" in df.columns else pl.lit(None, dtype=pl.Int32)
            )
            upper = pl.max_horizontal(ref_year + 1, last_year.fill_null(ref_year + 1))

            # day + month text, from either "05MAR"/"16-Jan" or from a full date
            md_text = (
                pl.when(no_year)
                .then(
                    text.str.replace(r"^(\d{1,2})[-\s/]?([A-Za-z]{3})$", "${1}-${2}")
                    .str.replace(r"^(\d)-", "0${1}-")
                )
                .otherwise(full.dt.strftime("%d-%b"))
            )
            with_year = (
                pl.concat_str([md_text, ref_year.cast(pl.String)], separator="-")
                .str.to_titlecase()
                .str.strptime(pl.Date, format="%d-%b-%Y", strict=False)
            )
            if prev_dates:                                      # 28-Dec then 03-Jan -> next year
                prev_ref = pl.coalesce(prev_dates)
                with_year = (
                    pl.when(with_year < prev_ref).then(with_year.dt.offset_by("1y")).otherwise(with_year)
                )
            keep_full = full.is_not_null() & (full.dt.year() >= ref_year) & (full.dt.year() <= upper)
            parsed = pl.when(keep_full).then(full).otherwise(with_year)

        fixed = df.filter(text.is_not_null()).select(
            (parsed.is_not_null() & ((full != parsed) | full.is_null())).sum()
        ).item()
        _warn_invalid(df, parsed, col, source_name)
        df = df.with_columns(parsed.alias(col))
        if fixed:
            print(f"  [{source_name}] {col}: year corrected/added on {fixed:,} value(s)")
        done.append(col)

    return df

# ----------------------------------------------------------------------
# STEP 6 - INSERT INTO DUCKDB
# ----------------------------------------------------------------------

def insert_into_duckdb(df: pl.DataFrame, db_path: str, table_name: str) -> None:
    validate_table_name(table_name)

    active_varchar_cols = VARCHAR_COLS.intersection(df.columns)

    def select_item(c: str) -> str:
        q = quote_identifier(c)
        if c in UUID_COLS:
            return f"CAST({q} AS UUID) AS {q}"
        if c in active_varchar_cols:
            return f"CAST({q} AS VARCHAR) AS {q}"
        return q

    con = duckdb.connect(db_path)
    try:
        con.register("flight_data_df", df)
        table_sql = ".".join(quote_identifier(p) for p in table_name.split("."))
        columns_sql = ", ".join(quote_identifier(c) for c in df.columns)
        select_sql = ", ".join(select_item(c) for c in df.columns)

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
                raise RuntimeError(
                    f"Row-count mismatch: source={df.height:,}, inserted={after - before:,}"
                )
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
        for sheet_name, df in read_excel_file(path):
            label = f"{name}:{sheet_name}"
            df = clean_text_columns(df)
            df = add_uuid_and_source(df, name)
            df = process_flight_columns(df, label)
            df = split_airports(df, label)
            df = parse_dates(df, label)
            frames.append(df)

    if not frames:
        raise RuntimeError("All files/sheets were empty - nothing to load.")

    combined = pl.concat(frames, how="diagonal")
    print(f"\nProcessed rows (all files and sheets combined): {combined.height:,}")
    insert_into_duckdb(combined, DB_PATH, TABLE_NAME)


if __name__ == "__main__":
    main()