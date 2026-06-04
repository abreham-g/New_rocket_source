import csv
import logging
import sys
import psycopg
import os
import json
import shutil
import traceback
from datetime import datetime
from pathlib import Path
from typing import List, Dict
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import time
import uuid
import tempfile

# Load environment variables from .env file
from dotenv import load_dotenv
load_dotenv(override=True)

# Try to load .env from parent directory if not found
env_path = Path("../.env")
if env_path.exists():
    load_dotenv(env_path, override=True)
else:
    print("Parent .env not found, using current directory")

from Script.config import RocketSourceConfig
from Script.client import RocketSourceClient
from Script.db_service import _db_url

# Setup simple progress logging
class ProgressLogger:
    """Simple logger that only shows progress information."""
    
    def __init__(self, name: str):
        self.logger = logging.getLogger(name)
        self.logger.setLevel(logging.INFO)
        self.session_id = datetime.now().strftime("%Y%m%d_%H%M%S")
        self.stats = {
            'total_asins': 0,
            'processed': 0,
            'success': 0,
            'errors': 0,
            'skipped': 0,
            'start_time': None,
            'end_time': None
        }
        self.setup_logger()
    
    def setup_logger(self):
        """Setup simple progress logging."""
        formatter = logging.Formatter('%(message)s')
        console_handler = logging.StreamHandler()
        console_handler.setFormatter(formatter)
        self.logger.addHandler(console_handler)
    
    def info(self, message: str, **kwargs):
        """Only show important info messages."""
        # Filter out debug messages
        if any(keyword in message for keyword in ['🔍', 'DEBUG', 'Available columns', 'Found columns']):
            return
        self.logger.info(message)
    
    def success(self, message: str, **kwargs):
        """Show success messages."""
        self.logger.info(f"✅ {message}")
    
    def warning(self, message: str, **kwargs):
        """Show warning messages."""
        self.logger.info(f"⚠️ {message}")
    
    def error(self, message: str, **kwargs):
        """Show error messages."""
        self.logger.info(f"❌ {message}")
    
    def progress(self, current: int, total: int, asin: str = "", status: str = ""):
        """Show progress update."""
        percentage = (current / total * 100) if total > 0 else 0
        self.logger.info(f"📊 Progress: {current}/{total} ({percentage:.1f}%)")
    
    def scan_start(self, asin: str):
        """Skip scan start messages."""
        pass
    
    def scan_complete(self, asin: str, scan_id: str, duration: float):
        """Skip scan completion messages."""
        pass
    
    def scan_error(self, asin: str, error: str):
        """Skip scan error messages."""
        pass
    
    def update_stats(self, success: bool = False, error: bool = False):
        """Update processing statistics."""
        self.stats['processed'] += 1
        if success:
            self.stats['success'] += 1
        if error:
            self.stats['errors'] += 1
    
    def save_session_summary(self):
        """Skip saving session summary."""
        pass
    
    def print_summary(self):
        """Print final session summary."""
        self.logger.info("=" * 50)
        self.logger.info("📊 FINAL SUMMARY")
        self.logger.info("=" * 50)
        self.logger.info(f"Total ASINs: {self.stats['total_asins']}")
        self.logger.info(f"Processed: {self.stats['processed']}")
        self.logger.info(f"Success: {self.stats['success']}")
        self.logger.info(f"Errors: {self.stats['errors']}")
        
        if self.stats['processed'] > 0:
            success_rate = (self.stats['success'] / self.stats['processed']) * 100
            self.logger.info(f"Success Rate: {success_rate:.1f}%")
        
        if 'duration_seconds' in self.stats:
            self.logger.info(f"Duration: {self.stats['duration_seconds']:.1f} seconds")
            if self.stats['processed'] > 0:
                avg_time = self.stats['duration_seconds'] / self.stats['processed']
                self.logger.info(f"Avg Time per ASIN: {avg_time:.1f} seconds")
        
        self.logger.info("=" * 50)

# Initialize progress logger
log = ProgressLogger("rocketsource_simple")

# Thread-safe counter for progress tracking
class ThreadSafeCounter:
    def __init__(self):
        self._value = 0
        self._lock = threading.Lock()
    
    def increment(self):
        with self._lock:
            self._value += 1
            return self._value
    
    @property
    def value(self):
        with self._lock:
            return self._value

# Global counter for progress
progress_counter = ThreadSafeCounter()


def _temp_parent_dir() -> Path | None:
    """Return an explicit temp parent only when ROCKETSOURCE_TEMP_DIR is set."""
    override = os.getenv("ROCKETSOURCE_TEMP_DIR")
    if not override:
        return None

    temp_parent = Path(override).expanduser().resolve()
    temp_parent.mkdir(parents=True, exist_ok=True)
    return temp_parent


def _create_batch_temp_dir(batch_id: int) -> Path:
    """Create a one-off batch temp directory that is removed after the scan."""
    return Path(
        tempfile.mkdtemp(
            prefix=f"rocketsource_batch_{batch_id}_{uuid.uuid4().hex[:8]}_",
            dir=_temp_parent_dir(),
        )
    )
 
def process_batch_asins(asin_batch: list[str], asin_to_info: dict[str, str], full_output_table: str, cfg, db_url: str, scan_timeout: int, batch_id: int):
    """Process a batch of ASINs and store results immediately."""
    try:
        batch_start_time = datetime.now()
        log.info(f"Starting batch {batch_id} with {len(asin_batch)} ASINs: {', '.join(asin_batch[:3])}{'...' if len(asin_batch) > 3 else ''}")
        
        # Create temporary CSV for batch
        tmp_dir = _create_batch_temp_dir(batch_id)
        try:
            input_csv = tmp_dir / "input.csv"
            raw_results = tmp_dir / "raw_results.csv"
            
            # Write batch ASINs to CSV
            write_asin_price_csv(input_csv, asin_batch, 0.001)
            
            # Run RocketSource scan for batch
            client = RocketSourceClient(cfg)
            try:
                # Run the batch scan
                upload_id, scan_id, results_bytes = client.run_csv_scan(input_csv, raw_results)
                scan_duration = (datetime.now() - batch_start_time).total_seconds()
                log.info(f"Batch {batch_id} completed: {scan_id} (Duration: {scan_duration:.1f}s, ASINs: {len(asin_batch)})")
                
                # Write raw results
                raw_results.write_bytes(results_bytes)
                
                # Collect all results for batch insertion
                batch_data = []
                returned_asins: set[str] = set()
                run_timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                
                with raw_results.open("r", encoding="utf-8") as f:
                    reader = csv.DictReader(f)
                    
                    for row in reader:
                        asin = row.get("ASIN", "").strip()
                        if asin in asin_to_info:
                            # Extract the fields we need
                            created_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                            
                            # Convert empty strings to None for numeric fields
                            numeric_fields = {
                                'Buybox Price', 'Weight', 'FBA Fees', 'Referral Fee',
                                '# Variations', 'Amazon Monthly Sold', 'Sales Rank Drops 30d',
                                'Sales_Rank_Drops_30d', 'BSR Drop 30d', 'BSR_Drop_30d'
                            }
                            
                            values = {}
                            for field in reader.fieldnames:
                                value = row.get(field, "").strip()
                                if field in numeric_fields:
                                    values[field] = float(value) if value else None
                                else:
                                    values[field] = value if value else None
                            
                            # Helper function to pick first non-empty value (from reference file)
                            def pick(row_dict: dict, keys: list[str]) -> str:
                                for k in keys:
                                    v = row_dict.get(k)
                                    if isinstance(v, str) and v.strip() != "":
                                        return v
                                return ""
                            
                            # Helper function to pick numeric value or None
                            def pick_numeric(row_dict: dict, keys: list[str]):
                                for k in keys:
                                    v = row_dict.get(k)
                                    if v is not None and v != "" and str(v).strip() != "":
                                        try:
                                            return float(v)
                                        except ValueError:
                                            continue
                                return None
                            
                            # Map RocketSource fields to the same column shape as sfs_Rocketsource_scan
                            db_values = {
                                "asin": asin,
                                "status": asin_to_info[asin].get("status", ""),
                                "product_title": values.get("Amazon Title", "") or asin_to_info[asin].get("product_title", ""),
                                "ean": _extract_first_ean(values.get("EAN", "")) or asin_to_info[asin].get("ean", ""),
                                "image": values.get("Image", ""),
                                "us_bb_price": values.get("Buybox Price"),
                                "package_weight": values.get("Weight"),
                                "fba_fee": values.get("FBA Fees"),
                                "referral_fee": values.get("Referral Fee"),
                                "category": values.get("Category", ""),
                                "brand": values.get("Brand", ""),
                                "variations": _safe_numeric(_pick_first_value(values, ["# Variations"]), 0),
                                "amazon_monthly_sold": _safe_numeric(values.get("Amazon Monthly Sold"), 0),
                                "rank_drops_30d": _safe_numeric(values.get("Sales Rank Drops 30d"), 0),
                                "created_at": asin_to_info[asin].get("created_at") or created_at,
                                "last_updated": run_timestamp,
                            }
                            
                            batch_data.append(db_values)
                            returned_asins.add(asin)
                            # log.info(f"✅ Prepared result: {asin}")  # Commented out to reduce verbosity
                
                table_cfg = _get_table_config()
                same_table_mode = (
                    table_cfg["source_schema"] == table_cfg["output_schema"]
                    and table_cfg["source_table"] == table_cfg["output_table"]
                )
                if same_table_mode:
                    missing_asins = [asin for asin in asin_batch if asin not in returned_asins]
                    if missing_asins:
                        log.warning(f"RocketSource returned no row for {len(missing_asins)} ASINs in batch {batch_id}; defaulting amazon_monthly_sold to 0")
                        for asin in missing_asins:
                            product_info = asin_to_info.get(asin, {})
                            batch_data.append({
                                "asin": asin,
                                "status": product_info.get("status", ""),
                                "product_title": product_info.get("product_title", ""),
                                "ean": product_info.get("ean", ""),
                                "image": None,
                                "us_bb_price": None,
                                "package_weight": None,
                                "fba_fee": None,
                                "referral_fee": None,
                                "category": None,
                                "brand": None,
                                "variations": 0,
                                "amazon_monthly_sold": 0,
                                "rank_drops_30d": 0,
                                "created_at": product_info.get("created_at") or run_timestamp,
                                "last_updated": run_timestamp,
                            })

                success_count = len(batch_data)

                # Batch insert all results at once
                if batch_data:
                    if store_batch_results(full_output_table, batch_data):
                        log.info(f"✅ Batch {batch_id}: Successfully inserted {len(batch_data)} records")
                        return success_count, 0, len(asin_batch), scan_duration
                    else:
                        log.error(f"❌ Batch {batch_id}: Failed to insert {len(batch_data)} records")
                        return 0, len(batch_data), len(asin_batch), scan_duration
                else:
                    log.warning(f"⚠️ Batch {batch_id}: No data to insert")
                    return 0, 0, len(asin_batch), scan_duration
                
            finally:
                client.close()
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)
                
    except Exception as e:
        log.error(f"Error processing batch {batch_id}: {e}")
        return 0, len(asin_batch), len(asin_batch), 0.0

def store_batch_results(table_name: str, batch_data: list[dict]) -> bool:
    """Upsert batch results in the target table using a single staged statement."""
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        return False
    verify_batch_upserts = os.getenv("ROCKETSOURCE_VERIFY_BATCH_UPSERTS", "false").strip().lower() in {"1", "true", "yes", "on"}
    
    try:
        with psycopg.connect(db_url, connect_timeout=10) as conn:
            conn.autocommit = False  # Ensure autocommit is False for transaction control
            with conn.cursor() as cur:
                persisted_target = _upsert_results_batch(cur, table_name, batch_data)
                conn.commit()  # Explicit commit
                
                if not verify_batch_upserts:
                    return True

                full_table_ref = _quote_table_name(table_name)
                batch_asins = [row["asin"] for row in _dedupe_result_rows(batch_data)]
                cur.execute(
                    f"SELECT COUNT(*) FROM {full_table_ref} WHERE asin = ANY(%s)",
                    (batch_asins,),
                )
                persisted_count = cur.fetchone()[0]
                log.info(
                    f"Batch upsert verified: {persisted_count}/{persisted_target} batch records present"
                )
                total_count = persisted_count

                log.info(f"✅ Target table now has {total_count} total records")
                
                return persisted_count == persisted_target
                
    except Exception as e:
        log.error(f"Error storing batch results in database: {e}")
        return False

# Debug: Check if .env file exists and print all env vars
env_file = Path(".env")
if env_file.exists():
    log.info(f"DEBUG: .env file found at {env_file.absolute()}")
else:
    log.error("DEBUG: .env file NOT found!")

# Print all relevant env vars for debugging
relevant_vars = [
    "ROCKETSOURCE_TARGET_SCHEMA",
    "ROCKETSOURCE_INPUT_TABLE",
    "ROCKETSOURCE_OUTPUT_TABLE",
    "ROCKETSOURCE_SOURCE_SCHEMA",
    "ROCKETSOURCE_SOURCE_TABLE",
    "ROCKETSOURCE_SCANNED_SCHEMA",
    "ROCKETSOURCE_SCANNED_TABLE",
    "ROCKETSOURCE_OUTPUT_SCHEMA",
]
for var in relevant_vars:
    value = os.getenv(var)
    log.info(f"DEBUG: {var} = '{value}'")


def _env_value(*names: str, default: str = "") -> str:
    """Return the first non-empty environment variable from the provided names."""
    for name in names:
        value = os.getenv(name)
        if value and value.strip():
            return value.strip()
    return default


def _get_table_config() -> dict[str, str]:
    """Load source, scanned, and output table configuration from environment."""
    source_schema = _env_value("ROCKETSOURCE_SOURCE_SCHEMA", "ROCKETSOURCE_TARGET_SCHEMA", default="sfs")
    source_table = _env_value("ROCKETSOURCE_SOURCE_TABLE", "ROCKETSOURCE_INPUT_TABLE", default="unified_seller_classification")

    output_schema = _env_value("ROCKETSOURCE_OUTPUT_SCHEMA", "ROCKETSOURCE_TARGET_SCHEMA", default=source_schema)
    default_scan_table = _env_value("ROCKETSOURCE_SCANNED_TABLE", default="sfs_Rocketsource_scan")
    output_table = _env_value("ROCKETSOURCE_OUTPUT_TABLE", default=default_scan_table)

    scanned_schema = _env_value("ROCKETSOURCE_SCANNED_SCHEMA", default=output_schema)
    scanned_table = _env_value("ROCKETSOURCE_SCANNED_TABLE", default=output_table)

    return {
        "source_schema": source_schema,
        "source_table": source_table,
        "scanned_schema": scanned_schema,
        "scanned_table": scanned_table,
        "output_schema": output_schema,
        "output_table": output_table,
        "full_source_table": f'"{source_schema}"."{source_table}"',
        "full_scanned_table": f'"{scanned_schema}"."{scanned_table}"',
        "full_output_table": f'"{output_schema}"."{output_table}"',
    }


def _split_table_name(table_name: str) -> tuple[str | None, str]:
    """Split an optionally schema-qualified table name and remove identifier quotes."""
    cleaned = table_name.replace('"', "")
    if "." in cleaned:
        schema, actual_table = cleaned.split(".", 1)
        return schema, actual_table
    return None, cleaned


def _quote_table_name(table_name: str) -> str:
    """Return a safely quoted Postgres table reference."""
    schema, actual_table = _split_table_name(table_name)
    if schema:
        return f'"{schema}"."{actual_table}"'
    return f'"{actual_table}"'


RESULT_UPSERT_COLUMNS: list[tuple[str, str]] = [
    ("asin", "TEXT"),
    ("status", "TEXT"),
    ("product_title", "TEXT"),
    ("ean", "TEXT"),
    ("image", "TEXT"),
    ("us_bb_price", "NUMERIC"),
    ("package_weight", "NUMERIC"),
    ("fba_fee", "NUMERIC"),
    ("referral_fee", "NUMERIC"),
    ("category", "TEXT"),
    ("brand", "TEXT"),
    ("variations", "NUMERIC"),
    ("amazon_monthly_sold", "NUMERIC"),
    ("rank_drops_30d", "NUMERIC"),
    ("created_at", "TIMESTAMP"),
    ("last_updated", "TIMESTAMP"),
]


def _dedupe_result_rows(batch_data: list[dict]) -> list[dict]:
    """Keep the last row for each ASIN so batch upserts stay deterministic."""
    deduped: dict[str, dict] = {}
    for row in batch_data:
        asin = str(row.get("asin", "")).strip()
        if not asin:
            continue
        deduped[asin] = row
    return list(deduped.values())


def _result_row_tuple(row: dict) -> tuple:
    """Return a row ordered for batch COPY operations."""
    return tuple(row.get(name) for name, _ in RESULT_UPSERT_COLUMNS)


def _upsert_results_batch(cur, table_name: str, batch_data: list[dict]) -> int:
    """Upsert a batch of results using a temp table and COPY for speed."""
    rows = _dedupe_result_rows(batch_data)
    if not rows:
        return 0

    full_table_ref = _quote_table_name(table_name)
    stage_table = f'_rocketsource_stage_{uuid.uuid4().hex[:12]}'
    quoted_stage_table = f'"{stage_table}"'
    column_names = ", ".join(name for name, _ in RESULT_UPSERT_COLUMNS)
    select_columns = ", ".join(f"src.{name}" for name, _ in RESULT_UPSERT_COLUMNS)

    cur.execute(
        f"""
        CREATE TEMP TABLE {quoted_stage_table}
        AS SELECT {column_names}
        FROM {full_table_ref}
        WITH NO DATA
        """
    )

    with cur.copy(
        f"COPY {quoted_stage_table} ({column_names}) FROM STDIN"
    ) as copy:
        for row in rows:
            copy.write_row(_result_row_tuple(row))

    cur.execute(
        f"""
        UPDATE {full_table_ref} AS target
        SET
            amazon_monthly_sold = src.amazon_monthly_sold,
            last_updated = src.last_updated
        FROM {quoted_stage_table} AS src
        WHERE target.asin = src.asin
        """
    )

    cur.execute(
        f"""
        INSERT INTO {full_table_ref} (
            {column_names}
        )
        SELECT
            {select_columns}
        FROM {quoted_stage_table} AS src
        WHERE NOT EXISTS (
            SELECT 1
            FROM {full_table_ref} AS target
            WHERE target.asin = src.asin
        )
        """
    )
    return len(rows)


def _upsert_results_sql(table_name: str) -> str:
    """Build the common ASIN persistence query used by historical scan writers.

    The production table may not have a unique constraint on asin, so avoid
    ON CONFLICT and use update-then-insert instead.
    """
    full_table_ref = _quote_table_name(table_name)
    return f"""
        WITH updated AS (
            UPDATE {full_table_ref} AS target
            SET
                amazon_monthly_sold = %(amazon_monthly_sold)s,
                last_updated = %(last_updated)s
            WHERE target.asin = %(asin)s
            RETURNING target.asin
        )
        INSERT INTO {full_table_ref} (
            asin,
            status,
            product_title,
            ean,
            image,
            us_bb_price,
            package_weight,
            fba_fee,
            referral_fee,
            category,
            brand,
            variations,
            amazon_monthly_sold,
            rank_drops_30d,
            created_at,
            last_updated
        )
        SELECT
            %(asin)s,
            %(status)s,
            %(product_title)s,
            %(ean)s,
            %(image)s,
            %(us_bb_price)s,
            %(package_weight)s,
            %(fba_fee)s,
            %(referral_fee)s,
            %(category)s,
            %(brand)s,
            %(variations)s,
            %(amazon_monthly_sold)s,
            %(rank_drops_30d)s,
            %(created_at)s,
            %(last_updated)s
        WHERE NOT EXISTS (SELECT 1 FROM updated)
    """


def _get_table_columns(cur, schema_name: str, table_name: str) -> list[str]:
    """Fetch the actual column names for a table."""
    cur.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        ORDER BY ordinal_position
        """,
        (schema_name, table_name),
    )
    return [row[0] for row in cur.fetchall()]


def _find_column(columns: list[str], exact_matches: list[str], contains_matches: list[str] | None = None) -> str | None:
    """Find a preferred column name while preserving original case."""
    normalized = {col.lower(): col for col in columns}
    for candidate in exact_matches:
        match = normalized.get(candidate.lower())
        if match:
            return match

    if contains_matches:
        for col in columns:
            lower_col = col.lower()
            if any(token.lower() in lower_col for token in contains_matches):
                return col

    return None


def _safe_numeric(value, default: float = 0) -> float:
    """Return a non-null numeric value for database writes."""
    if value is None:
        return default
    if isinstance(value, str):
        stripped = value.strip()
        if stripped == "":
            return default
        try:
            return float(stripped)
        except ValueError:
            return default
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _safe_optional_numeric(value) -> float | None:
    """Return a numeric value when present, otherwise None."""
    if value is None:
        return None
    if isinstance(value, str):
        stripped = value.strip()
        if stripped == "":
            return None
        try:
            return float(stripped)
        except ValueError:
            return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _pick_first_value(row_dict: dict, keys: list[str]):
    """Return the first non-empty value for any of the provided field names."""
    for key in keys:
        value = row_dict.get(key)
        if value is None:
            continue
        if isinstance(value, str):
            stripped = value.strip()
            if stripped == "":
                continue
            return stripped
        return value
    return None


def _extract_first_ean(value: str | None) -> str:
    """Return the first EAN from a comma-separated EAN string."""
    if not value:
        return ""
    return value.split(",")[0].strip()


def _fetch_unscanned_asins(limit: int | None = None, offset: int = 0) -> Dict[str, Dict[str, str]]:
    """Fetch distinct ASINs from the source table, excluding already scanned ASINs."""
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        log.error("DATABASE_URL not found in environment variables")
        return {}

    table_cfg = _get_table_config()
    source_schema = table_cfg["source_schema"]
    source_table = table_cfg["source_table"]
    scanned_schema = table_cfg["scanned_schema"]
    scanned_table = table_cfg["scanned_table"]
    full_source_table = table_cfg["full_source_table"]
    full_scanned_table = table_cfg["full_scanned_table"]
    compare_against_scanned = full_source_table != full_scanned_table

    log.info(f"DEBUG: ROCKETSOURCE_SOURCE_SCHEMA = '{source_schema}'")
    log.info(f"DEBUG: ROCKETSOURCE_SOURCE_TABLE = '{source_table}'")
    log.info(f"DEBUG: ROCKETSOURCE_SCANNED_SCHEMA = '{scanned_schema}'")
    log.info(f"DEBUG: ROCKETSOURCE_SCANNED_TABLE = '{scanned_table}'")
    log.info(f"DEBUG: ROCKETSOURCE_TARGET_SCHEMA = '{table_cfg['output_schema']}'")
    log.info(f"DEBUG: ROCKETSOURCE_TARGET_TABLE = '{table_cfg['output_table']}'")

    try:
        with psycopg.connect(db_url, connect_timeout=10) as conn:
            with conn.cursor() as cur:
                source_columns = _get_table_columns(cur, source_schema, source_table)
                if not source_columns:
                    log.error(f"No columns found in source table {source_schema}.{source_table}")
                    return {}

                asin_col = _find_column(source_columns, ["asin"], ["asin"])
                status_col = _find_column(source_columns, ["status", "seller", "seller_name", "vendor"])
                title_col = _find_column(
                    source_columns,
                    ["amazon_title", "title", "product_title", "amazon title", "product_name", "name", "description"],
                )
                ean_col = _find_column(source_columns, ["ean", "ean_code", "upc_ean", "upc", "isbn", "barcode"])
                created_at_col = _find_column(source_columns, ["created_at", "createdat", "created_on", "created date", "created"])

                if not asin_col:
                    log.error(f"Required ASIN column not found in {source_schema}.{source_table}: {source_columns}")
                    return {}

                scanned_asin_col = None
                if compare_against_scanned:
                    scanned_columns = _get_table_columns(cur, scanned_schema, scanned_table)
                    if not scanned_columns:
                        log.error(f"No columns found in scanned table {scanned_schema}.{scanned_table}")
                        return {}
                    scanned_asin_col = _find_column(scanned_columns, ["asin"], ["asin"])
                    if not scanned_asin_col:
                        log.error(f"Required ASIN column not found in {scanned_schema}.{scanned_table}: {scanned_columns}")
                        return {}

                log.info(f"Source table: {source_schema}.{source_table}")
                if compare_against_scanned:
                    log.info(f"Already scanned table: {scanned_schema}.{scanned_table}")
                else:
                    log.info("Scan mode: in-place update from input table without scanned-table comparison")
                log.info(f"Using columns: ASIN={asin_col}, Status={status_col}, Title={title_col}, EAN={ean_col}, CreatedAt={created_at_col}")

                select_parts = [f'TRIM(CAST(src."{asin_col}" AS TEXT)) AS asin']
                if status_col:
                    select_parts.append(f'COALESCE(TRIM(CAST(src."{status_col}" AS TEXT)), \'\') AS status')
                else:
                    select_parts.append("'' AS status")
                if title_col:
                    select_parts.append(f'COALESCE(TRIM(CAST(src."{title_col}" AS TEXT)), \'\') AS amazon_title')
                else:
                    select_parts.append("'' AS amazon_title")
                if ean_col:
                    select_parts.append(f'COALESCE(TRIM(CAST(src."{ean_col}" AS TEXT)), \'\') AS ean')
                else:
                    select_parts.append("'' AS ean")
                if created_at_col:
                    select_parts.append(f'CAST(src."{created_at_col}" AS TEXT) AS created_at')
                else:
                    select_parts.append("NULL AS created_at")

                if compare_against_scanned:
                    query = f"""
                        SELECT DISTINCT ON (TRIM(CAST(src."{asin_col}" AS TEXT)))
                            {", ".join(select_parts)}
                        FROM {full_source_table} src
                        WHERE TRIM(CAST(src."{asin_col}" AS TEXT)) <> ''
                          AND NOT EXISTS (
                              SELECT 1
                              FROM {full_scanned_table} scanned
                              WHERE TRIM(CAST(scanned."{scanned_asin_col}" AS TEXT)) = TRIM(CAST(src."{asin_col}" AS TEXT))
                          )
                        ORDER BY TRIM(CAST(src."{asin_col}" AS TEXT))
                    """
                else:
                    query = f"""
                        SELECT DISTINCT ON (TRIM(CAST(src."{asin_col}" AS TEXT)))
                            {", ".join(select_parts)}
                        FROM {full_source_table} src
                        WHERE TRIM(CAST(src."{asin_col}" AS TEXT)) <> ''
                        ORDER BY TRIM(CAST(src."{asin_col}" AS TEXT))
                    """

                params: list[int] = []
                if limit is not None:
                    query += " LIMIT %s OFFSET %s"
                    params.extend([limit, offset])

                cur.execute(query, params)
                rows = cur.fetchall()

                results: Dict[str, Dict[str, str]] = {}
                idx = {desc[0].lower(): i for i, desc in enumerate(cur.description)}

                for row in rows:
                    asin = str(row[idx["asin"]]).strip() if row[idx["asin"]] else ""
                    if not asin:
                        continue

                    results[asin] = {
                        "status": str(row[idx["status"]]).strip() if row[idx.get("status")] else "",
                        "product_title": str(row[idx["amazon_title"]]).strip() if row[idx.get("amazon_title")] else "",
                        "ean": str(row[idx["ean"]]).strip() if row[idx.get("ean")] else "",
                        "created_at": str(row[idx["created_at"]]).strip() if row[idx.get("created_at")] else None,
                    }

                if compare_against_scanned:
                    log.info(f"Found {len(results)} unscanned distinct ASINs from {source_schema}.{source_table}")
                else:
                    log.info(f"Found {len(results)} distinct ASINs from {source_schema}.{source_table} for in-place updates")
                return results

    except Exception as e:
        log.error(f"Error fetching ASINs from database: {e}")
        return {}

def count_source_asins() -> int:
    """Count distinct non-empty ASINs in the configured source table."""
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        return 0

    table_cfg = _get_table_config()
    source_schema = table_cfg["source_schema"]
    source_table = table_cfg["source_table"]
    full_source_table = table_cfg["full_source_table"]

    try:
        with psycopg.connect(db_url, connect_timeout=10) as conn:
            with conn.cursor() as cur:
                source_columns = _get_table_columns(cur, source_schema, source_table)
                asin_col = _find_column(source_columns, ["asin"], ["asin"])
                if not asin_col:
                    return 0

                cur.execute(
                    f"""
                        SELECT COUNT(*)
                        FROM (
                            SELECT DISTINCT TRIM(CAST(src."{asin_col}" AS TEXT)) AS asin
                            FROM {full_source_table} src
                            WHERE TRIM(CAST(src."{asin_col}" AS TEXT)) <> ''
                        ) counted
                    """
                )
                return int(cur.fetchone()[0] or 0)
    except Exception as e:
        log.error(f"Error counting ASINs in source table: {e}")
        return 0

def fetch_asins_from_database_table() -> Dict[str, Dict[str, str]]:
    """Fetch ASINs with product info from database table using .env configuration."""
    return _fetch_unscanned_asins()

    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        log.error("DATABASE_URL not found in environment variables")
        return {}
    
    # Get schema and table names from environment (no defaults)
    target_schema = os.getenv("ROCKETSOURCE_TARGET_SCHEMA")
    input_table = os.getenv("ROCKETSOURCE_INPUT_TABLE")
    output_table = os.getenv("ROCKETSOURCE_OUTPUT_TABLE")
    
    # Debug: Print what we're reading
    log.info(f"DEBUG: ROCKETSOURCE_TARGET_SCHEMA = '{target_schema}'")
    log.info(f"DEBUG: ROCKETSOURCE_INPUT_TABLE = '{input_table}'")
    log.info(f"DEBUG: ROCKETSOURCE_OUTPUT_TABLE = '{output_table}'")
    
    # Get other configuration from environment
    batch_size = int(os.getenv("ROCKETSOURCE_DB_BATCH_SIZE"))
    scan_timeout = int(os.getenv("ROCKETSOURCE_SCAN_TIMEOUT"))
    
    # Validate required environment variables
    if not all([target_schema, input_table, output_table]):
        log.error("Missing required environment variables: ROCKETSOURCE_TARGET_SCHEMA, ROCKETSOURCE_INPUT_TABLE, ROCKETSOURCE_OUTPUT_TABLE")
        return {}
    
    # Construct full table names with schema
    full_input_table = f"{target_schema}.{input_table}"
    full_output_table = f"{target_schema}.{output_table}"
    
    log.info(f"🔗 Connecting to database...")
    log.info(f"📋 Target schema: {target_schema}")
    log.info(f"📋 Input table: {full_input_table}")
    log.info(f"📋 Output table: {full_output_table}")
    
    try:
        with psycopg.connect(db_url, connect_timeout=10) as conn:
            with conn.cursor() as cur:
                # Get ASINs from input table
                log.info(f"📊 Fetching ASINs from {full_input_table}...")
                
                # Try different column names for flexibility
                try:
                    cur.execute(f'SELECT * FROM {full_input_table} LIMIT 1')
                    if cur.description:
                        available_columns = [desc[0] for desc in cur.description]

                        # figure out the real column names (case preserved)
                        asin_col = next((c for c in available_columns if c.lower() == 'asin'), None)
                        title_col = next((c for c in available_columns if c.lower() in ['amazon_title', 'title', 'product_title', 'amazon title', 'product_name', 'name', 'description']), None)
                        ean_col = next((c for c in available_columns if c.lower() in ['ean', 'ean_code', 'upc_ean', 'upc', 'isbn', 'barcode']), None)

                        # DEBUG: Show all available columns and what we found
                        log.info(f"COLUMNS: Available columns count: {len(available_columns)}")
                        log.info(f"COLUMNS: Found ASIN column: {asin_col}")
                        log.info(f"COLUMNS: Found title column: {title_col}")
                        log.info(f"COLUMNS: Found EAN column: {ean_col}")
                        
                        # Show first 10 columns to help identify
                        log.info(f"COLUMNS: First 10 columns: {available_columns[:10]}")

                        # Check for seller column
                        seller_column = None
                        for col in available_columns:
                            if col.lower() in ['seller', 'seller_name', 'vendor']:
                                seller_column = col
                                break

                        if not asin_col:
                            log.error(f"Required ASIN column not found in {full_input_table}: {available_columns}")
                            return {}

                        # build SELECT list; substitute empty string for missing columns and alias to lower-case
                        select_parts = [f'"{asin_col}" AS asin']
                        if title_col:
                            select_parts.append(f'"{title_col}" AS amazon_title')
                        else:
                            select_parts.append("'' AS amazon_title")
                        if ean_col:
                            select_parts.append(f'"{ean_col}" AS ean')
                        else:
                            select_parts.append("'' AS ean")
                        if seller_column:
                            select_parts.append(f'"{seller_column}" AS seller')

                        cols_sql = ", ".join(select_parts)
                        order_sql = f'"{asin_col}"'
                        cur.execute(f"SELECT DISTINCT {cols_sql} FROM {full_input_table} ORDER BY {order_sql}")

                        # store mapping for later use (all keys are lowercase now)
                        column_mapping = {'asin': 'asin', 'product_title': 'amazon_title', 'ean': 'ean'}
                        if seller_column:
                            column_mapping['seller'] = 'seller'
                    else:
                        log.error(f"❌ Could not get column description for {full_input_table}")
                        return {}
                        
                except psycopg.Error as e:
                    log.error(f"❌ Query failed: {e}")
                    return {}
                
                rows = cur.fetchall()
                results = {}

                # map column names from cursor description to indexes
                idx = {desc[0].lower(): i for i, desc in enumerate(cur.description)}

                for row in rows:
                    asin = str(row[idx.get('asin')]).strip() if row[idx.get('asin')] else ""
                    product_title = str(row[idx.get('amazon_title')]).strip() if idx.get('amazon_title') is not None and row[idx.get('amazon_title')] else ""
                    ean = str(row[idx.get('ean')]).strip() if idx.get('ean') is not None and row[idx.get('ean')] else ""

                    seller = ""
                    if 'seller' in idx and row[idx['seller']]:
                        seller = str(row[idx['seller']]).strip()

                    if asin:
                        results[asin] = {
                            'product_title': product_title,
                            'ean': ean,
                            'seller': seller or ''
                        }
                
                log.info(f"✅ Found {len(results)} ASINs in {full_input_table}")
                return results
                
    except Exception as e:
        log.error(f"❌ Error fetching data from database: {e}")
        return {}

def write_asin_price_csv(path: Path, asins: list[str], price: float) -> None:
    """Write ASINs to CSV format for RocketSource."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["ASIN", "PRICE"])
        for asin in asins:
            w.writerow([asin, price])

def normalize_results_csv(in_path: Path, out_path: Path, asin_to_info: Dict[str, Dict[str, str]], now: datetime) -> None:
    """Normalize RocketSource results to a cleaner format with optimized processing."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    created_at = now.strftime("%Y-%m-%d %H:%M:%S")

    def pick(row: dict[str, str], keys: list[str]) -> str:
        """Optimized field picker - returns first non-empty value."""
        for k in keys:
            v = row.get(k)
            if isinstance(v, str) and v.strip() != "":
                return v
        return ""

    # Pre-compile field mappings for faster lookup
    image_keys = ["Image", "Product Image", "Picture", "Photo URL"]
    brand_keys = ["Brand", "Manufacturer", "Producer"]
    variations_keys = ["# Variations", "#Variations", "Variations", "Number of Variations"]
    rank_drops_keys = ["Rank Drops 60d", "Sales Rank Drops 60d", "60d Rank Drops"]

    with in_path.open("r", newline="", encoding="utf-8") as f_in:
        r = csv.DictReader(f_in)
        with out_path.open("w", newline="", encoding="utf-8") as f_out:
            w = csv.DictWriter(
                f_out,
                fieldnames=[
                    "asin",
                    "status",
                    "product_title",
                    "ean",
                    "image",
                    "us_bb_price",
                    "package_weight",
                    "fba_fee",
                    "referral_fee",
                    "category",
                    "brand",
                    "variations",
                    "amazon_monthly_sold",
                    "rank_drops_30d",
                    "created_at",
                    "last_updated",
                ],
            )
            w.writeheader()
            
            # Process rows in batches for better memory usage
            batch_size = 1000
            batch_rows = []
            
            for row in r:
                asin = (row.get("ASIN") or "").strip()
                
                # Only process ASINs that exist in input table
                if asin not in asin_to_info:
                    continue
                
                # Get product info from input table (preserve original data)
                product_info = asin_to_info.get(asin, {})
                original_product_title = product_info.get('product_title', '')
                original_ean = product_info.get('ean', '')

                # Optimized field extraction
                batch_rows.append({
                    "asin": asin,
                    "status": product_info.get("status", ""),
                    "product_title": pick(row, ["Amazon Title", "Title", "Product Title"]) or original_product_title,
                    "ean": _extract_first_ean(pick(row, ["EAN", "EAN-13", "GTIN"])) or original_ean,
                    "image": pick(row, image_keys),
                    "us_bb_price": pick(row, ["Buybox Price", "Buybox Price New", "Lowest Price New FBA"]),
                    "package_weight": pick(row, ["Weight"]),
                    "fba_fee": pick(row, ["FBA Fees"]),
                    "referral_fee": pick(row, ["Referral Fee"]),
                    "category": pick(row, ["Category"]),
                    "brand": pick(row, brand_keys),
                    "variations": _safe_numeric(pick(row, variations_keys), 0),
                    "amazon_monthly_sold": _safe_numeric((row.get("Amazon Monthly Sold") or "").strip(), 0),
                    "rank_drops_30d": _safe_numeric(pick_sales_rank_drops_30d(row), 0),
                    "created_at": product_info.get("created_at") or created_at,
                    "last_updated": created_at,
                })
                
                # Write batch when batch size reached
                if len(batch_rows) >= batch_size:
                    w.writerows(batch_rows)
                    batch_rows = []
            
            # Write remaining rows
            if batch_rows:
                w.writerows(batch_rows)

def pick_amazon_monthly_sold(row: dict[str, str]) -> str:
    """Extract the raw Amazon Monthly Sold value from scan fields."""
    return (row.get("Amazon Monthly Sold") or "").strip()

def pick_sales_rank_drops_30d(row: dict[str, str]) -> str:
    """Extract Sales Rank Drops 30d - use the exact field name from raw data."""
    # Use the exact field name from the raw RocketSource data
    value = row.get("Sales Rank Drops 30d", "").strip()
    if value and value != "" and value != "0":
        return value
    
    return ""


def store_results_in_database(csv_path: Path) -> None:
    """Store results in database table using .env configuration with batch processing."""
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        log.error("DATABASE_URL not found in environment variables")
        return

    table_cfg = _get_table_config()
    output_schema = table_cfg["output_schema"]
    output_table = table_cfg["output_table"]

    if not all([output_schema, output_table]):
        log.error("Missing required environment variables: ROCKETSOURCE_OUTPUT_SCHEMA/ROCKETSOURCE_TARGET_SCHEMA and ROCKETSOURCE_OUTPUT_TABLE")
        return
    batch_size = int(os.getenv("ROCKETSOURCE_DB_BATCH_SIZE"))

    full_output_table = table_cfg["full_output_table"]
    
    log.info(f"Storing results in: {full_output_table}")
    log.info(f"Batch size: {batch_size}")
    
    with csv_path.open("r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        
        with psycopg.connect(db_url, connect_timeout=10) as conn:
            # Set autocommit to False for batch operations
            conn.autocommit = False
            with conn.cursor() as cur:
                # Create table if not exists
                log.info(f"🔧 Creating table {full_output_table} if not exists...")
                cur.execute(f"""
                    CREATE TABLE IF NOT EXISTS {full_output_table} (
                        asin TEXT PRIMARY KEY,
                        status TEXT,
                        product_title TEXT,
                        ean TEXT,
                        image TEXT,
                        us_bb_price NUMERIC,
                        package_weight NUMERIC,
                        fba_fee NUMERIC,
                        referral_fee NUMERIC,
                        category TEXT,
                        brand TEXT,
                        variations NUMERIC NOT NULL DEFAULT 0,
                        amazon_monthly_sold NUMERIC,
                        rank_drops_30d NUMERIC NOT NULL DEFAULT 0,
                        created_at TIMESTAMP,
                        last_updated TIMESTAMP
                    )
                """)
                
                # Prepare batch insert 
                batch_data = []
                numeric_fields = {
                    'us_bb_price', 'package_weight', 'fba_fee', 'referral_fee',
                    'variations', 'amazon_monthly_sold', 'rank_drops_30d'
                }
                
                rows_processed = 0
                for row in reader:
                    asin = row.get("asin", "").strip()
                    if not asin:
                        continue
                    
                    # Convert empty strings to None for numeric fields
                    values = {}
                    for field in reader.fieldnames:
                        value = row.get(field, "").strip()
                        if field in numeric_fields:
                            values[field] = float(value) if value else None
                        else:
                            values[field] = value if value else None

                    values["variations"] = _safe_numeric(values.get("variations"), 0)
                    values["amazon_monthly_sold"] = _safe_numeric(values.get("amazon_monthly_sold"), 0)
                    values["rank_drops_30d"] = _safe_numeric(values.get("rank_drops_30d"), 0)
                    
                    batch_data.append(values)
                    rows_processed += 1
                    
                    # Execute batch when batch size reached
                    if len(batch_data) >= batch_size:
                        execute_batch_insert(cur, full_output_table, batch_data)
                        conn.commit()
                        log.info(f"Processed {rows_processed} rows...")
                        batch_data = []
                
                # Process remaining rows
                if batch_data:
                    execute_batch_insert(cur, full_output_table, batch_data)
                    conn.commit()
                
                log.info(f"Successfully stored {rows_processed} rows in {full_output_table}")

def execute_batch_insert(cur, table_name: str, batch_data: list[dict]) -> None:
    """Execute batch upsert operations efficiently."""
    if not batch_data:
        return
    
    _upsert_results_batch(cur, table_name, batch_data)

def get_progress_from_table() -> int:
    """Get the last processed ASIN count from progress table."""
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        return 0
    
    progress_schema = os.getenv("ROCKETSOURCE_PROGRESS_SCHEMA")
    progress_table = os.getenv("ROCKETSOURCE_PROGRESS_TABLE")
    
    if not all([progress_schema, progress_table]):
        log.warning("Progress tracking not configured - starting from 0")
        return 0
    
    try:
        with psycopg.connect(db_url, connect_timeout=10) as conn:
            conn.autocommit = True  # Use autocommit for progress table operations
            with conn.cursor() as cur:
                # Create progress table if it doesn't exist
                cur.execute(f'''
                    CREATE TABLE IF NOT EXISTS "{progress_schema}"."{progress_table}" (
                        id SERIAL PRIMARY KEY,
                        last_processed_asin_count INTEGER DEFAULT 0,
                        last_asin_processed TEXT,
                        total_asins INTEGER DEFAULT 403000,
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )
                ''')
                
                # Get the latest progress
                cur.execute(f'''
                    SELECT last_processed_asin_count, last_asin_processed 
                    FROM "{progress_schema}"."{progress_table}" 
                    ORDER BY updated_at DESC 
                    LIMIT 1
                ''')
                
                result = cur.fetchone()
                if result:
                    processed_count, last_asin = result
                    log.info(f" RESUME: Found progress - {processed_count:,} ASINs processed, last ASIN: {last_asin}")
                    return processed_count
                else:
                    log.info(" START: No progress found - starting from 0")
                    return 0
                    
    except Exception as e:
        log.error(f"Error reading progress table: {e}")
        return 0

def update_progress_table(processed_count: int, last_asin: str) -> bool:
    """Update the progress table with current progress."""
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        return False
    
    progress_schema = os.getenv("ROCKETSOURCE_PROGRESS_SCHEMA")
    progress_table = os.getenv("ROCKETSOURCE_PROGRESS_TABLE")
    
    if not all([progress_schema, progress_table]):
        return False
    
    try:
        with psycopg.connect(db_url, connect_timeout=10) as conn:
            conn.autocommit = True  # Use autocommit for progress table operations
            with conn.cursor() as cur:
                # Insert or update progress
                cur.execute(f'''
                    INSERT INTO "{progress_schema}"."{progress_table}" 
                    (last_processed_asin_count, last_asin_processed, updated_at)
                    VALUES (%s, %s, CURRENT_TIMESTAMP)
                ''', (processed_count, last_asin))
                
                log.info(f" PROGRESS: Updated - {processed_count:,} ASINs processed, last ASIN: {last_asin}")
                
                # Verify the insert worked
                cur.execute(f'''
                    SELECT COUNT(*) FROM "{progress_schema}"."{progress_table}"
                ''')
                count = cur.fetchone()[0]
                log.info(f" PROGRESS: Table now has {count} records")
                
                return True
                
    except Exception as e:
        log.error(f"Error updating progress table: {e}")
        return False

def fetch_asins_from_database_table_with_limit(limit: int, offset: int) -> Dict[str, Dict[str, str]]:
    """Fetch ASINs from database table with limit and offset for progress tracking."""
    table_cfg = _get_table_config()
    source_ref = f"{table_cfg['source_schema']}.{table_cfg['source_table']}"
    if table_cfg["full_source_table"] == table_cfg["full_scanned_table"]:
        log.info(f"Fetching up to {limit:,} ASINs from {source_ref} with offset {offset:,} for in-place updates")
    else:
        log.info(f"Fetching up to {limit:,} unscanned ASINs from {source_ref} with offset {offset:,}")
    return _fetch_unscanned_asins(limit=limit, offset=offset)

    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        log.error("DATABASE_URL not found in environment variables")
        return {}
    
    target_schema = os.getenv("ROCKETSOURCE_TARGET_SCHEMA")
    input_table = os.getenv("ROCKETSOURCE_INPUT_TABLE")
    
    if not all([target_schema, input_table]):
        log.error("Missing required environment variables: ROCKETSOURCE_TARGET_SCHEMA, ROCKETSOURCE_INPUT_TABLE")
        return {}
    
    full_input_table = f"{target_schema}.{input_table}"
    log.info(f"📥 Fetching {limit:,} ASINs from {full_input_table} with offset {offset:,}")
    
    try:
        with psycopg.connect(db_url, connect_timeout=10) as conn:
            conn.autocommit = True  # Use autocommit to avoid transaction issues
            with conn.cursor() as cur:
                # First, check what columns actually exist in the input table
                cur.execute(f'''
                    SELECT column_name 
                    FROM information_schema.columns 
                    WHERE table_schema = %s AND table_name = %s
                ''', (target_schema, input_table))
                
                columns = [row[0] for row in cur.fetchall()]
                
                # Check if seller column exists
                seller_column = None
                for col in ['seller', 'seller_name', 'vendor']:
                    if col in columns:
                        seller_column = col
                        break
                
                # Minimal column logging
                if len(columns) > 0:  # Only log if we got data
                    log.info(f"✅ Found {len(columns)} columns, using seller column: {seller_column}")
                
                if seller_column:
                    log.info(f"✅ Found seller column: {seller_column}")
                else:
                    log.info("ℹ️ No seller column found (checked: seller, seller_name, vendor)")
                
                # Find ASIN column (might be uppercase or lowercase)
                asin_column = None
                title_column = None
                ean_column = None
                
                for col in columns:
                    col_lower = col.lower()
                    if 'asin' in col_lower:
                        asin_column = col
                    elif 'title' in col_lower and 'amazon' in col_lower:
                        title_column = col
                    elif 'ean' in col_lower:
                        ean_column = col
                
                if not asin_column:
                    log.error(f"❌ No ASIN column found in {full_input_table}")
                    return {}
                
                log.info(f"✅ Query: ASIN={asin_column}, Seller={seller_column}")
                
                # Build dynamic query based on available columns
                select_columns = [f'"{asin_column}"']
                if title_column:
                    select_columns.append(f'"{title_column}"')
                else:
                    select_columns.append("''")
                if ean_column:
                    select_columns.append(f'"{ean_column}"')
                else:
                    select_columns.append("''")
                if seller_column:
                    select_columns.append(f'"{seller_column}"')
                
                # Fetch ASINs with limit and offset
                query = f'''
                    SELECT {', '.join(select_columns)}
                    FROM {full_input_table} 
                    ORDER BY "{asin_column}" 
                    LIMIT %s OFFSET %s
                '''
                
                cur.execute(query, (limit, offset))
                rows = cur.fetchall()
                
                asin_to_info = {}
                for row in rows:
                    asin = str(row[0]).strip()
                    if asin:
                        asin_to_info[asin] = {
                            'product_title': str(row[1]).strip() if len(row) > 1 and title_column else '',
                            'ean': str(row[2]).strip() if len(row) > 2 and ean_column else '',
                            'seller': str(row[3]).strip() if len(row) > 3 and seller_column else ''
                        }
                
                log.info(f"📥 Fetched {len(asin_to_info):,} ASINs")
                return asin_to_info
                
    except Exception as e:
        log.error(f"Error fetching ASINs from database: {e}")
        return {}

def run_cron_mode(cfg, cron_batch_size: int) -> int:
    """Run in cron mode - process up to the configured ASIN count per run and stop."""
    try:
        table_cfg = _get_table_config()

        # Get configuration
        target_schema = table_cfg["output_schema"]
        input_table = table_cfg["source_table"]
        output_table = table_cfg["output_table"]
        
        if not all([target_schema, input_table, output_table]):
            log.error("❌ Missing required environment variables")
            return 1
        
        full_input_table = f"{table_cfg['source_schema']}.{input_table}"
        full_output_table = f"{target_schema}.{output_table}"
        
        log.info(f"📊 Target: {full_output_table}")
        
        # Ensure output table exists before processing
        log.info("🔧 Setting up output table for cron mode")
        ensure_output_table_exists(full_output_table)
        align_output_table_schema(full_output_table)
        
        # Verify table actually exists and is accessible
        if not verify_table_exists(full_output_table):
            log.error(f"❌ Table {full_output_table} verification failed")
            return 1
        
        log.info(f"✅ Output table {full_output_table} is ready for use")
        
        total_asins = count_source_asins()

        # Get progress from progress table
        processed_count = get_progress_from_table()
        
        # Fetch exactly 50k ASINs starting from current position
        log.info(f"📥 Fetching {cron_batch_size:,} ASINs from offset {processed_count:,}")
        asin_to_info = fetch_asins_from_database_table_with_limit(cron_batch_size, processed_count)
        if not asin_to_info:
            if table_cfg["full_source_table"] == table_cfg["full_scanned_table"]:
                log.info(f"No ASINs found in {table_cfg['full_source_table']} for in-place updates.")
            else:
                log.info(
                    f"All ASINs in {table_cfg['full_source_table']} are already present in "
                    f"{table_cfg['full_scanned_table']}."
                )
            log.info("CRON JOB COMPLETED SUCCESSFULLY - No more ASINs to process")
            return 0
        
        if not asin_to_info:
            log.info("✅ All ASINs have been processed!")
            log.info("🎉 CRON JOB COMPLETED SUCCESSFULLY - No more ASINs to process")
            return 0
        
        # Check if we got fewer ASINs than requested (means we're at the end)
        if len(asin_to_info) < cron_batch_size:
            log.info(f"🏁 FINAL BATCH: Got {len(asin_to_info):,} ASINs (less than {cron_batch_size:,} requested)")
            log.info("🎉 This is the final batch - all ASINs will be processed")
        
        log.info(f"📋 Found {len(asin_to_info):,} ASINs to process in this run")
        
        # ENSURE exactly 50k limit - truncate if we got more
        if len(asin_to_info) > cron_batch_size:
            log.warning(f"🔧 LIMITING to {cron_batch_size:,} ASINs (got {len(asin_to_info):,})")
            asin_list = list(asin_to_info.keys())
            truncated_asins = asin_list[:cron_batch_size]
            asin_to_info = {asin: asin_to_info[asin] for asin in truncated_asins}
            log.warning(f"📋 Final count: {len(asin_to_info):,} ASINs")
        
        # Process the selected ASINs in smaller internal batches for RocketSource.
        scan_timeout = int(os.getenv("ROCKETSOURCE_SCAN_TIMEOUT", "3600"))
        batch_size = int(os.getenv("ROCKETSOURCE_BATCH_SIZE", "100"))
        
        log.info(f"🚀 Starting cron scan ({len(asin_to_info):,} ASINs across internal batches of {batch_size})")

        selected_asins = list(asin_to_info.keys())
        selected_batches = [selected_asins[i:i + batch_size] for i in range(0, len(selected_asins), batch_size)]
        processed_this_run = 0
        success = True
        error = ""

        for internal_batch_id, batch in enumerate(selected_batches, 1):
            success_count, error_count, total_processed, _ = process_batch_asins(
                batch,
                asin_to_info,
                full_output_table,
                cfg,
                os.getenv("DATABASE_URL"),
                scan_timeout,
                internal_batch_id,
            )

            if error_count > 0 or success_count < len(batch):
                success = False
                error = f"Batch {internal_batch_id} failed (success={success_count}, errors={error_count}, size={len(batch)})"
                log.error(error)
                break

            processed_this_run += len(batch)
            update_progress_table(processed_count + processed_this_run, batch[-1])
        
        # Final progress report
        final_processed = get_progress_from_table()
        remaining = max(0, total_asins - final_processed)
        runs_left = (remaining + cron_batch_size - 1) // cron_batch_size  # Ceiling division
        
        log.info(f"🎯 CRON RUN COMPLETE:")
        if success:
            log.info(f"  ✅ Processed this run: {processed_this_run:,} ASINs")
            log.info(f"  📍 Total processed: {final_processed:,} ASINs")
            log.info(f"  📊 Remaining: {remaining:,} ASINs")
            log.info(f"  🔄 Estimated runs left: {runs_left}")
            
            # Check if all ASINs are processed and exit properly
            if remaining == 0:
                log.info("🎉 ALL ASINs PROCESSED - Job completed successfully!")
                log.info("🛑 Script will now exit")
                return 0
        else:
            log.error(f"  ❌ Failed this run: {len(asin_to_info):,} ASINs")
            log.error(f"  ❌ Error: {error}")
        
        return 0 if success else 1
        
    except Exception as e:
        log.error(f"❌ Error in cron mode: {e}")
        return 1

def run_scan_from_memory(asin_list: list[str], asin_to_info: dict[str, str], full_output_table: str, cfg, scan_timeout: int, batch_id: int) -> tuple[bool, str]:
    """Run scan using memory-based approach (same as process_batch_asins but for cron mode)."""
    try:
        success_count, error_count, total_processed, scan_duration = process_batch_asins(asin_list, asin_to_info, full_output_table, cfg, os.getenv("DATABASE_URL"), scan_timeout, batch_id)
        
        # Return success if we processed at least some ASINs successfully
        success = success_count > 0 and error_count == 0
        error = f"Success: {success_count}, Errors: {error_count}" if not success else ""
        
        return success, error
    except Exception as e:
        log.error(f"Error in run_scan_from_memory: {e}")
        return False, str(e)

def main():
    """Main function to run batch ASIN scans with clean logging."""
    try:
        # Start session
        log.stats['start_time'] = datetime.now().isoformat()
        log.info("Starting RocketSource BATCH Scanner", session_id=log.session_id)
        
        # Load configuration
        cfg = RocketSourceConfig.from_env()
        
        # Optional cron mode; ignored unless explicitly enabled.
        cron_mode = os.getenv("ROCKETSOURCE_CRON_MODE", "false").lower() == "true"
        if cron_mode:
            cron_batch_size = int(os.getenv("ROCKETSOURCE_CRON_BATCH_SIZE", "50000"))
            log.info(f" Running in CRON MODE - Processing {cron_batch_size:,} ASINs per run")
            return run_cron_mode(cfg, cron_batch_size)

        log.info(" Running in NORMAL MODE")
        
        # Get configuration from environment (no defaults)
        scan_timeout = int(os.getenv("ROCKETSOURCE_SCAN_TIMEOUT"))
        db_url = os.getenv("DATABASE_URL")
        batch_size = int(os.getenv("ROCKETSOURCE_BATCH_SIZE", "3"))  # Default to 3 ASINs per batch
        
        log.info("Configuration loaded")
        log.info(f"Scan timeout: {scan_timeout}s, Batch size: {batch_size}")

        table_cfg = _get_table_config()
        target_schema = table_cfg["output_schema"]
        output_table = table_cfg["output_table"]

        # The unscanned query checks this table, so it must exist before fetching.
        if not all([target_schema, output_table]):
            log.error("Missing required environment variables: ROCKETSOURCE_TARGET_SCHEMA, ROCKETSOURCE_OUTPUT_TABLE")
            return 1
        full_output_table = f"{target_schema}.{output_table}"

        log.info("Setting up output table", table=full_output_table)
        ensure_output_table_exists(full_output_table)
        align_output_table_schema(full_output_table)
        if not verify_table_exists(full_output_table):
            log.error(f" Table {full_output_table} verification failed")
            return 1
        
        # Fetch ASINs from input table
        log.info("Fetching ASINs from database...")
        asin_to_info = fetch_asins_from_database_table()
        asins = sorted(asin_to_info.keys())
        if not asins:
            table_cfg = _get_table_config()
            if table_cfg["full_source_table"] == table_cfg["full_scanned_table"]:
                log.info(f"No ASINs found in {table_cfg['full_source_table']} for in-place updates.")
            else:
                log.info(
                    f"All ASINs in {table_cfg['full_source_table']} are already present in "
                    f"{table_cfg['full_scanned_table']}."
                )
            return 0
        
        if not asins:
            log.error("No ASINs found in input table")
            return 1

        log.stats['total_asins'] = len(asins)
        log.info(f"Found {len(asins)} ASINs to process in batches of {batch_size}", total_asins=len(asins))
        
        # Verify table was created successfully
        try:
            with psycopg.connect(db_url, connect_timeout=10) as verify_conn:
                with verify_conn.cursor() as verify_cur:
                    # use proper quoting for schema-qualified name
                    if '.' in full_output_table:
                        sch, tbl = full_output_table.split('.', 1)
                        quoted = f'"{sch}"."{tbl}"'
                    else:
                        quoted = f'"{full_output_table}"'
                    verify_cur.execute(f'SELECT COUNT(*) FROM {quoted}')
                    table_count = verify_cur.fetchone()[0]
                    log.info(f" Output table {full_output_table} exists with {table_count} records")
                    
                    # Simple column count check
                    try:
                        verify_cur.execute(f'SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = \'{target_schema}\' AND table_name = \'{output_table}\'')
                        col_count = verify_cur.fetchone()[0]
                        log.info(f" Table has {col_count} columns")
                    except Exception as col_error:
                        log.warning(f"Could not check column count: {col_error}")
                        
        except Exception as verify_error:
            log.error(f" Could not verify output table: {verify_error}")
            # Try to create table again
            log.info(" Attempting to recreate table...")
            ensure_output_table_exists(full_output_table)
            align_output_table_schema(full_output_table)
        
        # Process ASINs in batches
        log.info(f" Starting batch processing with {batch_size} ASINs per batch...")
        start_time = time.time()
        
        # Split ASINs into batches
        batches = [asins[i:i + batch_size] for i in range(0, len(asins), batch_size)]
        total_batches = len(batches)
        
        for batch_id, batch in enumerate(batches, 1):
            try:
                log.info(f"Processing batch {batch_id}/{total_batches} ({len(batch)} ASINs)")
                
                # Process batch
                success_count, error_count, total_processed, batch_duration = process_batch_asins(
                    batch, asin_to_info, full_output_table, cfg, db_url, scan_timeout, batch_id
                )
                
                # Update statistics
                log.stats['processed'] += total_processed
                log.stats['success'] += success_count
                log.stats['errors'] += error_count
                
                # Progress update
                elapsed = time.time() - start_time
                avg_batch_time = elapsed / batch_id
                eta = avg_batch_time * (total_batches - batch_id)
                log.info(f" Batch {batch_id}/{total_batches} completed - Success: {success_count}, Errors: {error_count}")
                log.info(f" Overall Progress: {log.stats['processed']}/{len(asins)} ({log.stats['processed']/len(asins)*100:.1f}%) - ETA: {eta:.1f}s")
                
                # Add delay between batches to avoid rate limiting
                if batch_id < total_batches:
                    # No delay - processing next batch immediately
                    pass  # Removed log message
                
            except Exception as e:
                log.error(f"Error processing batch {batch_id}: {e}")
                continue
        
        total_duration = time.time() - start_time
        log.info(f" Batch processing completed in {total_duration:.1f} seconds")
        
        # Final summary
        log.stats['end_time'] = datetime.now().isoformat()
        log.save_session_summary()
        log.print_summary()
        
        return 0 if log.stats['errors'] == 0 else 1
        
    except Exception as e:
        log.error(f"Fatal error in main process: {e}")
        log.error(traceback.format_exc().rstrip())
        log.save_session_summary()
        return 1
    finally:
        # Ensure end time is set
        if log.stats['start_time'] and not log.stats['end_time']:
            log.stats['end_time'] = datetime.now().isoformat()
            log.save_session_summary()

def verify_table_exists(table_name: str) -> bool:
    """Verify table actually exists and is accessible.

    Handles names with an optional schema (schema.table). Quoting is applied
    separately to avoid treating the whole string as one identifier.
    """
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        return False
    
    # build a properly quoted reference
    if '.' in table_name:
        schema, tbl = table_name.split('.', 1)
        quoted_ref = f'"{schema}"."{tbl}"'
    else:
        quoted_ref = f'"{table_name}"'
    
    try:
        with psycopg.connect(db_url, connect_timeout=10) as conn:
            with conn.cursor() as cur:
                # Try to query the table directly - this will fail if table doesn't exist
                cur.execute(f'SELECT COUNT(*) FROM {quoted_ref}')
                count = cur.fetchone()[0]
                log.info(f"✅ VERIFICATION: Table {table_name} EXISTS with {count} records")
                
                # Try to get column names directly
                try:
                    cur.execute(f'SELECT * FROM {quoted_ref} LIMIT 0')
                    columns = [desc[0] for desc in cur.description]
                    log.info(f"✅ VERIFICATION: Table has {len(columns)} columns: {', '.join(columns)}")
                    return True
                except Exception as col_error:
                    log.error(f"❌ VERIFICATION: Could not get columns: {col_error}")
                    return False
                    
    except Exception as e:
        log.error(f"❌ VERIFICATION: Table {table_name} does not exist or is not accessible: {e}")
        return False

def ensure_output_table_exists(table_name: str) -> None:
    """Ensure output table exists with proper schema."""
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        log.error("DATABASE_URL not found in environment variables")
        return
    
    # Extract schema and table name
    if '.' in table_name:
        schema, actual_table = table_name.split('.', 1)
    else:
        log.error(f"Invalid table name format: {table_name}")
        return
    
    try:
        with psycopg.connect(db_url, connect_timeout=10) as conn:
            conn.autocommit = True  # Use autocommit for DDL statements
            with conn.cursor() as cur:
                # Check if table exists first
                cur.execute(f'''
                    SELECT EXISTS (
                        SELECT FROM information_schema.tables 
                        WHERE table_schema = %s AND table_name = %s
                    )
                ''', (schema, actual_table))
                
                table_exists = cur.fetchone()[0]
                
                if table_exists:
                    log.info(f"✅ Table {schema}.{actual_table} already exists - preserving data")
                    
                    # Verify table has correct structure
                    cur.execute(f'''
                        SELECT column_name 
                        FROM information_schema.columns 
                        WHERE table_schema = %s AND table_name = %s
                    ''', (schema, actual_table))
                    
                    existing_columns = {row[0] for row in cur.fetchall()}
                    required_columns = {
                        'asin', 'status', 'product_title', 'ean', 'image',
                        'us_bb_price', 'package_weight', 'fba_fee', 'referral_fee',
                        'category', 'brand', 'variations', 'amazon_monthly_sold',
                        'rank_drops_30d', 'created_at', 'last_updated'
                    }
                    
                    if required_columns.issubset(existing_columns):
                        log.info(f"✅ Table {schema}.{actual_table} has correct structure")
                        return
                    else:
                        log.warning(f"⚠️ Table {schema}.{actual_table} missing columns, but preserving existing data")
                        return
                
                # Create table with proper schema (only if doesn't exist)
                log.info(f"🔧 Creating table {schema}.{actual_table}...")
                cur.execute(f"""
                    CREATE TABLE "{schema}"."{actual_table}" (
                        asin TEXT PRIMARY KEY,
                        status TEXT,
                        product_title TEXT,
                        ean TEXT,
                        image TEXT,
                        us_bb_price NUMERIC,
                        package_weight NUMERIC,
                        fba_fee NUMERIC,
                        referral_fee NUMERIC,
                        category TEXT,
                        brand TEXT,
                        variations NUMERIC NOT NULL DEFAULT 0,
                        amazon_monthly_sold NUMERIC,
                        rank_drops_30d NUMERIC NOT NULL DEFAULT 0,
                        created_at TIMESTAMP,
                        last_updated TIMESTAMP
                    )
                """)
                
                log.info(f"✅ Table {schema}.{actual_table} created successfully")
                
    except Exception as e:
        log.error(f"Error creating table {table_name}: {e}")
        raise


def align_output_table_schema(table_name: str) -> None:
    """Ensure the output table has the columns expected by the current writer."""
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        return

    if '.' in table_name:
        schema, actual_table = table_name.split('.', 1)
    else:
        return

    alter_statements = [
        'ADD COLUMN IF NOT EXISTS status TEXT',
        'ADD COLUMN IF NOT EXISTS product_title TEXT',
        'ADD COLUMN IF NOT EXISTS ean TEXT',
        'ADD COLUMN IF NOT EXISTS image TEXT',
        'ADD COLUMN IF NOT EXISTS us_bb_price NUMERIC',
        'ADD COLUMN IF NOT EXISTS package_weight NUMERIC',
        'ADD COLUMN IF NOT EXISTS fba_fee NUMERIC',
        'ADD COLUMN IF NOT EXISTS referral_fee NUMERIC',
        'ADD COLUMN IF NOT EXISTS category TEXT',
        'ADD COLUMN IF NOT EXISTS brand TEXT',
        'ADD COLUMN IF NOT EXISTS variations NUMERIC NOT NULL DEFAULT 0',
        'ADD COLUMN IF NOT EXISTS amazon_monthly_sold NUMERIC',
        'ADD COLUMN IF NOT EXISTS rank_drops_30d NUMERIC NOT NULL DEFAULT 0',
        'ADD COLUMN IF NOT EXISTS created_at TIMESTAMP',
        'ADD COLUMN IF NOT EXISTS last_updated TIMESTAMP',
    ]

    try:
        with psycopg.connect(db_url, connect_timeout=10) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                for stmt in alter_statements:
                    cur.execute(f'ALTER TABLE "{schema}"."{actual_table}" {stmt}')
                cur.execute(f'ALTER TABLE "{schema}"."{actual_table}" ALTER COLUMN amazon_monthly_sold DROP NOT NULL')
                cur.execute(f'ALTER TABLE "{schema}"."{actual_table}" ALTER COLUMN amazon_monthly_sold DROP DEFAULT')
    except Exception as e:
        log.error(f"Error aligning output table schema for {table_name}: {e}")
        raise

def process_and_store_single_result(raw_results_path: Path, asin: str, product_info: dict[str, str], output_table: str) -> bool:
    """Process single ASIN result and store immediately in database."""
    try:
        # Read RocketSource results for single ASIN
        with raw_results_path.open("r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            
            for row in reader:
                if row.get("ASIN", "").strip() == asin:
                    # Extract the fields we need
                    created_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                    
                    # Convert empty strings to None for numeric fields
                    numeric_fields = {
                        'Buybox Price', 'Weight', 'FBA Fees', 'Referral Fee',
                        '# Variations', 'Amazon Monthly Sold', 'Sales Rank Drops 30d',
                        'Sales_Rank_Drops_30d', 'BSR Drop 30d', 'BSR_Drop_30d'
                    }
                    
                    values = {}
                    for field in reader.fieldnames:
                        value = row.get(field, "").strip()
                        if field in numeric_fields:
                            values[field] = float(value) if value else None
                        else:
                            values[field] = value if value else None
                    
                    # Helper function to pick first non-empty value (from reference file)
                    def pick(row_dict: dict, keys: list[str]) -> str:
                        for k in keys:
                            v = row_dict.get(k)
                            if isinstance(v, str) and v.strip() != "":
                                return v
                        return ""
                    
                    # Helper function to pick numeric value or None
                    def pick_numeric(row_dict: dict, keys: list[str]):
                        for k in keys:
                            v = row_dict.get(k)
                            if v is not None and v != "" and str(v).strip() != "":
                                try:
                                    return float(v)
                                except ValueError:
                                    continue
                        return None
                    
                    run_timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

                    # Map RocketSource fields to the same column shape as sfs_Rocketsource_scan
                    db_values = {
                        "asin": asin,
                        "status": product_info.get("status", ""),
                        "product_title": values.get("Amazon Title", "") or product_info.get("product_title", ""),
                        "ean": _extract_first_ean(values.get("EAN", "")) or product_info.get("ean", ""),
                        "image": values.get("Image", ""),
                        "us_bb_price": values.get("Buybox Price"),
                        "package_weight": values.get("Weight"),
                        "fba_fee": values.get("FBA Fees"),
                        "referral_fee": values.get("Referral Fee"),
                        "category": values.get("Category", ""),
                        "brand": values.get("Brand", ""),
                        "variations": _safe_numeric(_pick_first_value(values, ["# Variations"]), 0),
                        "amazon_monthly_sold": _safe_numeric(values.get("Amazon Monthly Sold"), 0),
                        "rank_drops_30d": _safe_numeric(values.get("Sales Rank Drops 30d"), 0),
                        "created_at": product_info.get("created_at") or created_at,
                        "last_updated": run_timestamp,
                    }
                    
                    # Store in database immediately
                    return store_single_asin_result(output_table, db_values)
                    
        return False
        
    except Exception as e:
        log.error(f"Error processing result for {asin}: {e}")
        return False

def store_single_asin_result(table_name: str, values: dict) -> bool:
    """Upsert a single ASIN result in the target table."""
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        return False
    
    try:
        with psycopg.connect(db_url, connect_timeout=10) as conn:
            conn.autocommit = False  # Ensure autocommit is False for transaction control
            with conn.cursor() as cur:
                _upsert_results_batch(cur, table_name, [values])
                conn.commit()  # Explicit commit
                return True
                
    except Exception as e:
        log.error(f"Error storing {values.get('asin')} in database: {e}")
        return False

if __name__ == "__main__":
    sys.exit(main())
