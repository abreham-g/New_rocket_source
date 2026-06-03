import logging
import os
import time
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse
from typing import Iterable, Optional, List, Dict, Any
import csv as _csv

try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

import psycopg
from psycopg import sql

from .errors import ConfigError


_LOG = logging.getLogger(__name__)


def _redact_dsn(dsn: str) -> str:
    """Redact password from database connection string for logging."""
    dsn = (dsn or "").strip()
    if not dsn:
        return ""
    if dsn.startswith("postgres://") or dsn.startswith("postgresql://"):
        try:
            u = urlparse(dsn)
            netloc = u.hostname or ""
            if u.port:
                netloc = f"{netloc}:{u.port}"
            if u.username:
                netloc = f"{u.username}@{netloc}" if netloc else f"{u.username}@"
            path = u.path or ""
            return f"{u.scheme}://{netloc}{path}"
        except Exception:
            return "postgresql://<redacted>"
    parts = []
    for token in dsn.split():
        if token.lower().startswith("password="):
            parts.append("password=<redacted>")
        else:
            parts.append(token)
    return " ".join(parts)


def _env_str(name: str, default: str = "") -> str:
    """Get environment variable as string with default."""
    v = os.environ.get(name)
    if v is None:
        return default
    v = v.strip()
    return v if v else default


def _env_int(name: str, default: int = 0) -> int:
    """Get environment variable as integer with default."""
    v = os.environ.get(name)
    if v is None or v.strip() == "":
        return default
    try:
        return int(float(v))
    except Exception:
        return default


def _env_bool(name: str, default: bool = False) -> bool:
    """Get environment variable as boolean."""
    v = os.environ.get(name)
    if v is None:
        return default
    v = v.strip().lower()
    return v in ("true", "yes", "1", "on")


def _qual(schema_name: str, table_name: str) -> sql.Composed:
    """Create a qualified table identifier."""
    return sql.SQL(".").join([sql.Identifier(schema_name), sql.Identifier(table_name)])


def _db_url() -> str:
    """Return the database URL from environment variables."""
    env_vars = ("ROCKETSOURCE_DB_URL", "DATABASE_URL", "DB_URL", "POSTGRES_URL")
    for key in env_vars:
        v = os.environ.get(key)
        if v and v.strip():
            return v.strip()
    raise ConfigError(
        f"Missing database URL. Set one of: {', '.join(env_vars)}."
    )


@dataclass(frozen=True)
class UngatedRow:
    """Row to insert into the ungated ASINs table."""
    asin: str
    status: str
    seller: str
    update_date: datetime


class DbService:
    """Database service for managing RocketSource data."""
    
    def __init__(self, dsn: Optional[str] = None) -> None:
        """Initialize database service with connection string and configuration."""
        self._dsn = dsn or _db_url()
        self._connect_timeout_s: Optional[int] = None
        self._statement_timeout_ms: Optional[int] = None

        # Target tables configuration
        self._target_schema = _env_str("ROCKETSOURCE_TARGET_SCHEMA", "public")
        self._input_table = _env_str("ROCKETSOURCE_INPUT_TABLE", "test_input_table")
        self._output_table = _env_str("ROCKETSOURCE_OUTPUT_TABLE", "test_output_table")

        # Progress tracking configuration
        self._enable_progress_tracking = _env_bool("ROCKETSOURCE_ENABLE_PROGRESS_TRACKING", False)
        self._progress_schema = _env_str("ROCKETSOURCE_PROGRESS_SCHEMA", "public")
        self._progress_table = _env_str("ROCKETSOURCE_PROGRESS_TABLE", "scan_progress")
        self._batch_size = _env_int("ROCKETSOURCE_BATCH_SIZE", 250000)
        self._max_total_asins = _env_int("ROCKETSOURCE_MAX_TOTAL_ASINS", 6000000)
        self._auto_continue = _env_bool("ROCKETSOURCE_AUTO_CONTINUE", False)

        # Performance and logging settings
        self._batch_size_db = _env_int("ROCKETSOURCE_DB_BATCH_SIZE", 1000)
        self._enable_logging = _env_bool("ROCKETSOURCE_DB_ENABLE_LOGGING", True)

        # Log configuration
        if self._enable_logging:
            _LOG.info("DB: target=%s", _redact_dsn(self._dsn))
            _LOG.info(
                'DB: input table=%s.%s, output table=%s.%s',
                self._target_schema, self._input_table,
                self._target_schema, self._output_table
            )
            _LOG.info("DB: batch_size=%d", self._batch_size)

        # Timeout configuration
        try:
            v = os.environ.get("ROCKETSOURCE_DB_CONNECT_TIMEOUT_S")
            if v and v.strip():
                self._connect_timeout_s = int(float(v))
        except Exception:
            self._connect_timeout_s = None

        try:
            v = os.environ.get("ROCKETSOURCE_DB_STATEMENT_TIMEOUT_MS")
            if v and v.strip():
                self._statement_timeout_ms = int(float(v))
        except Exception:
            self._statement_timeout_ms = None

    def _ensure_progress_table(self, cur) -> None:
        """Create progress tracking table if it doesn't exist."""
        cur.execute(
            sql.SQL(
                """
                CREATE TABLE IF NOT EXISTS {} (
                    id SERIAL PRIMARY KEY,
                    batch_number INTEGER NOT NULL,
                    start_offset INTEGER NOT NULL,
                    end_offset INTEGER NOT NULL,
                    asins_processed INTEGER DEFAULT 0,
                    status VARCHAR(20) DEFAULT 'pending',
                    start_time TIMESTAMP,
                    end_time TIMESTAMP,
                    scan_date TIMESTAMP DEFAULT NOW(),
                    total_asins BIGINT DEFAULT 0,
                    error_message TEXT
                );
                """
            ).format(_qual(self._progress_schema, self._progress_table))
        )
        
        # Add total_asins column if it doesn't exist (for existing tables)
        try:
            cur.execute(
                sql.SQL("""
                ALTER TABLE {} 
                ADD COLUMN IF NOT EXISTS total_asins BIGINT DEFAULT 0
                """).format(_qual(self._progress_schema, self._progress_table))
            )
        except Exception:
            pass  # Column might already exist
        
        # Add error_message column if it doesn't exist (for existing tables)
        try:
            cur.execute(
                sql.SQL("""
                ALTER TABLE {} 
                ADD COLUMN IF NOT EXISTS error_message TEXT
                """).format(_qual(self._progress_schema, self._progress_table))
            )
        except Exception:
            pass  # Column might already exist

    def _ensure_schema(self, cur, schema_name: str) -> None:
        """Create schema if it doesn't exist."""
        cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {};").format(sql.Identifier(schema_name)))

    def _ensure_output_table(self, cur) -> None:
        """Create output table if it doesn't exist."""
        cur.execute(
            sql.SQL(
                """
                CREATE TABLE IF NOT EXISTS {} (
                    "ASIN" character varying PRIMARY KEY,
                    "US_BB_Price" numeric NOT NULL DEFAULT 0,
                    "Package_Weight" numeric NOT NULL DEFAULT 0,
                    "FBA_Fee" numeric NOT NULL DEFAULT 0,
                    "Referral_Fee" numeric NOT NULL DEFAULT 0,
                    "Shipping_Cost" numeric NOT NULL DEFAULT 0,
                    "Category" character varying,
                    "Amazon Title" character varying,
                    "Brand" character varying,
                    "#Variations" character varying,
                    "Sales" character varying,
                    "Rank Drops 30d" character varying,
                    "Rank Drops 60d" character varying,
                    "Rank Drops 90d" character varying,
                    "Rank Drops 180d" character varying,
                    "EAN" character varying,
                    "Seller" character varying,
                    "Last_Updated" timestamp without time zone,
                    "created_at" timestamp without time zone
                );
                """
            ).format(_qual(self._target_schema, self._output_table))
        )

    def _upsert_united_state_sql(self) -> sql.Composed:
        """Generate SQL for upserting united_state rows."""
        dest = _qual(self._target_schema, self._output_table)
        return sql.SQL(
            """
            INSERT INTO {} (
                "ASIN",
                "US_BB_Price",
                "Package_Weight",
                "FBA_Fee",
                "Referral_Fee",
                "Shipping_Cost",
                "Category",
                "Amazon Title",
                "Brand",
                "#Variations",
                "Sales",
                "Rank Drops 30d",
                "Rank Drops 60d",
                "Rank Drops 90d",
                "Rank Drops 180d",
                "EAN",
                "Seller",
                "Last_Updated",
                "created_at"
            ) VALUES (
                %(ASIN)s,
                %(US_BB_Price)s,
                %(Package_Weight)s,
                %(FBA_Fee)s,
                %(Referral_Fee)s,
                %(Shipping_Cost)s,
                %(Category)s,
                %(Amazon Title)s,
                %(Brand)s,
                %(#Variations)s,
                %(Sales)s,
                %(Rank Drops 30d)s,
                %(Rank Drops 60d)s,
                %(Rank Drops 90d)s,
                %(Rank Drops 180d)s,
                %(EAN)s,
                %(Seller)s,
                %(Last_Updated)s,
                %(created_at)s
            )
            ON CONFLICT ("ASIN") DO UPDATE
            SET
                "US_BB_Price" = EXCLUDED."US_BB_Price",
                "Package_Weight" = EXCLUDED."Package_Weight",
                "FBA_Fee" = EXCLUDED."FBA_Fee",
                "Referral_Fee" = EXCLUDED."Referral_Fee",
                "Shipping_Cost" = EXCLUDED."Shipping_Cost",
                "Category" = EXCLUDED."Category",
                "Amazon Title" = EXCLUDED."Amazon Title",
                "Brand" = EXCLUDED."Brand",
                "#Variations" = EXCLUDED."#Variations",
                "Sales" = EXCLUDED."Sales",
                "Rank Drops 30d" = EXCLUDED."Rank Drops 30d",
                "Rank Drops 60d" = EXCLUDED."Rank Drops 60d",
                "Rank Drops 90d" = EXCLUDED."Rank Drops 90d",
                "Rank Drops 180d" = EXCLUDED."Rank Drops 180d",
                "EAN" = EXCLUDED."EAN",
                "Seller" = EXCLUDED."Seller",
                "Last_Updated" = EXCLUDED."Last_Updated",
                "created_at" = COALESCE({}."created_at", EXCLUDED."created_at")
            ;
            """
        ).format(dest, dest)

    def fetch_asins_and_sellers_from_input_table(self, limit: int = None, offset: int = 0) -> dict[str, str]:
        """Fetch ASINs and sellers from the input table with optional limit and offset for batch processing."""
        asin_to_seller: dict[str, str] = {}

        if self._enable_logging:
            _LOG.info("DB: connecting to fetch ASINs and sellers from input table...")
        
        t0 = time.time()

        try:
            with psycopg.connect(self._dsn, connect_timeout=self._connect_timeout_s) as conn:
                with conn.cursor() as cur:
                    if self._statement_timeout_ms is not None and self._statement_timeout_ms > 0:
                        cur.execute(f"SET LOCAL statement_timeout = {self._statement_timeout_ms}")

                    if self._enable_logging:
                        _LOG.info('DB: ensuring schema "%s" exists...', self._target_schema)
                    self._ensure_schema(cur, self._target_schema)

                    if self._enable_logging:
                        _LOG.info("DB: fetching ASINs and sellers from input table...")
                    
                    # First, check what columns exist in the input table
                    cur.execute(
                        sql.SQL("""
                        SELECT column_name 
                        FROM information_schema.columns 
                        WHERE table_schema = %s AND table_name = %s
                        ORDER BY ordinal_position
                        """),
                        [self._target_schema, self._input_table]
                    )
                    
                    columns = [row[0] for row in cur.fetchall()]
                    _LOG.info("Available columns in input table: %s", columns)
                    
                    # Find ASIN column (try common variations)
                    asin_column = None
                    for col in ["ASIN", "asin", "Asin"]:
                        if col in columns:
                            asin_column = col
                            break
                    
                    if not asin_column:
                        raise ValueError(f"No ASIN column found in table {self._target_schema}.{self._input_table}. Available columns: {columns}")
                    
                    # Find seller/status column (try common variations)
                    seller_column = None
                    for col in ["Seller", "seller", "STATUS", "Status", "status"]:
                        if col in columns:
                            seller_column = col
                            break
                    
                    # Build query with limit and offset if specified
                    if limit:
                        limit_clause = f" LIMIT {limit} OFFSET {offset}"
                        if self._enable_logging:
                            _LOG.info("DB: fetching batch with LIMIT %s, OFFSET %s", limit, offset)
                    else:
                        limit_clause = ""
                    
                    if not seller_column:
                        _LOG.warning("No seller/status column found, using empty seller values")
                        # Just fetch ASINs without seller info
                        cur.execute(
                            sql.SQL(f'SELECT "{asin_column}" FROM {{}} WHERE "{asin_column}" IS NOT NULL ORDER BY "{asin_column}"{limit_clause};').format(
                                _qual(self._target_schema, self._input_table)
                            )
                        )
                        
                        for r in cur.fetchall():
                            if isinstance(r, tuple) and len(r) > 0:
                                asin = r[0]
                                if asin:
                                    asin_to_seller[str(asin).strip()] = ""
                    else:
                        # Fetch both ASINs and sellers
                        cur.execute(
                            sql.SQL(f'SELECT "{asin_column}", "{seller_column}" FROM {{}} WHERE "{asin_column}" IS NOT NULL ORDER BY "{asin_column}"{limit_clause};').format(
                                _qual(self._target_schema, self._input_table)
                            )
                        )
                        
                        for r in cur.fetchall():
                            if isinstance(r, tuple) and len(r) >= 2:
                                asin = r[0]
                                seller = r[1]
                                if asin:
                                    asin_to_seller[str(asin).strip()] = str(seller).strip() if seller else ""

                    conn.commit()
                    
        except Exception as e:
            _LOG.error("DB: Error fetching ASINs and sellers from input table: %s", e)
            raise

        if self._enable_logging:
            _LOG.info("DB: fetched %d ASINs with sellers from input table (%.1fs)", len(asin_to_seller), time.time() - t0)
        
        return asin_to_seller

    def get_next_batch_info(self) -> dict[str, Any]:
        """Get information about the next batch to process."""
        if not self._enable_progress_tracking:
            return {"enabled": False}
        
        try:
            with psycopg.connect(self._dsn, connect_timeout=self._connect_timeout_s) as conn:
                with conn.cursor() as cur:
                    if self._statement_timeout_ms is not None and self._statement_timeout_ms > 0:
                        cur.execute(f"SET LOCAL statement_timeout = {self._statement_timeout_ms}")

                    self._ensure_schema(cur, self._progress_schema)
                    self._ensure_progress_table(cur)
                    
                    # Get total ASINs count from input table
                    cur.execute(
                        sql.SQL("SELECT COUNT(*) FROM {};").format(_qual(self._target_schema, self._input_table))
                    )
                    total_asins = cur.fetchone()[0]
                    
                    # Get last completed batch
                    cur.execute(
                        sql.SQL("""
                        SELECT COALESCE(MAX(batch_number), 0), COALESCE(MAX(end_offset), 0)
                        FROM {} WHERE status = 'completed'
                        """).format(_qual(self._progress_schema, self._progress_table))
                    )
                    last_batch, last_offset = cur.fetchone()
                    
                    # Calculate next batch
                    next_batch = last_batch + 1
                    next_offset = last_offset
                    start_offset = next_offset
                    end_offset = min(next_offset + self._batch_size, total_asins, self._max_total_asins)
                    
                    # Check if we're done
                    if next_offset >= min(total_asins, self._max_total_asins):
                        return {
                            "enabled": True,
                            "completed": True,
                            "total_asins": total_asins,
                            "processed": next_offset,
                            "message": "All ASINs have been processed!"
                        }
                    
                    return {
                        "enabled": True,
                        "completed": False,
                        "batch_number": next_batch,
                        "start_offset": start_offset,
                        "end_offset": end_offset,
                        "batch_size": end_offset - start_offset,
                        "total_asins": total_asins,
                        "processed": next_offset,
                        "progress_percentage": (next_offset / min(total_asins, self._max_total_asins)) * 100,
                        "total_batches": (min(total_asins, self._max_total_asins) + self._batch_size - 1) // self._batch_size
                    }
                    
        except Exception as e:
            _LOG.error("DB: Error getting batch info: %s", e)
            return {"enabled": True, "error": str(e)}

    def start_batch_tracking(self, batch_info: dict[str, Any]) -> int:
        """Start tracking a new batch."""
        if not self._enable_progress_tracking or not batch_info.get("enabled"):
            return 0
        
        try:
            with psycopg.connect(self._dsn, connect_timeout=self._connect_timeout_s) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        sql.SQL("""
                        INSERT INTO {} (batch_number, start_offset, end_offset, status, start_time, total_asins)
                        VALUES (%s, %s, %s, 'running', NOW(), %s)
                        RETURNING id
                        """).format(_qual(self._progress_schema, self._progress_table)),
                        [batch_info["batch_number"], batch_info["start_offset"], 
                         batch_info["end_offset"], batch_info["total_asins"]]
                    )
                    batch_id = cur.fetchone()[0]
                    conn.commit()
                    return batch_id
                    
        except Exception as e:
            _LOG.error("DB: Error starting batch tracking: %s", e)
            return 0

    def complete_batch_tracking(self, batch_id: int, asins_processed: int, error_message: str = None) -> bool:
        """Mark a batch as completed or failed."""
        if not self._enable_progress_tracking or batch_id == 0:
            return True
        
        try:
            with psycopg.connect(self._dsn, connect_timeout=self._connect_timeout_s) as conn:
                with conn.cursor() as cur:
                    status = 'failed' if error_message else 'completed'
                    cur.execute(
                        sql.SQL("""
                        UPDATE {} 
                        SET status = %s, end_time = NOW(), asins_processed = %s, error_message = %s
                        WHERE id = %s
                        """).format(_qual(self._progress_schema, self._progress_table)),
                        [status, asins_processed, error_message, batch_id]
                    )
                    conn.commit()
                    return True
                    
        except Exception as e:
            _LOG.error("DB: Error completing batch tracking: %s", e)
            return False

    def get_progress_summary(self) -> dict[str, Any]:
        """Get a summary of overall progress."""
        if not self._enable_progress_tracking:
            return {"enabled": False}
        
        try:
            with psycopg.connect(self._dsn, connect_timeout=self._connect_timeout_s) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        sql.SQL("""
                        SELECT 
                            COUNT(*) as total_batches,
                            COUNT(CASE WHEN status = 'completed' THEN 1 END) as completed_batches,
                            COUNT(CASE WHEN status = 'running' THEN 1 END) as running_batches,
                            COUNT(CASE WHEN status = 'failed' THEN 1 END) as failed_batches,
                            COALESCE(SUM(asins_processed), 0) as total_processed,
                            COALESCE(MAX(end_offset), 0) as current_offset
                        FROM {}
                        """).format(_qual(self._progress_schema, self._progress_table))
                    )
                    
                    result = cur.fetchone()
                    
                    return {
                        "enabled": True,
                        "total_batches": result[0],
                        "completed_batches": result[1], 
                        "running_batches": result[2],
                        "failed_batches": result[3],
                        "total_processed": result[4],
                        "current_offset": result[5]
                    }
                    
        except Exception as e:
            _LOG.error("DB: Error getting progress summary: %s", e)
            return {"enabled": True, "error": str(e)}

    def upsert_normalized_csv_to_test_united_state(self, csv_path: Path) -> int:
        """Upsert normalized CSV data into the output table."""
        
        def _parse_decimal(v: Optional[str]) -> Decimal:
            """Parse string to Decimal safely, always returning Decimal (never None)."""
            if v is None:
                return Decimal('0.00')
            s = v.strip()
            if s == "":
                return Decimal('0.00')
            try:
                # Remove any non-numeric characters except decimal point and minus sign
                cleaned = ''.join(c for c in s if c.isdigit() or c in '.-')
                if not cleaned:
                    return Decimal('0.00')
                return Decimal(cleaned)
            except (InvalidOperation, ValueError):
                return Decimal('0.00')

        def _parse_dt(v: Optional[str]) -> Optional[datetime]:
            """Parse string to datetime safely."""
            if v is None:
                return None
            s = v.strip()
            if s == "":
                return None
            
            # Try multiple date formats
            date_formats = [
                "%Y-%m-%d %H:%M:%S",
                "%Y-%m-%d %H:%M",
                "%Y-%m-%d",
                "%m/%d/%Y %H:%M:%S",
                "%m/%d/%Y %H:%M",
                "%m/%d/%Y"
            ]
            
            for fmt in date_formats:
                try:
                    return datetime.strptime(s, fmt)
                except ValueError:
                    continue
            
            return None

        if self._enable_logging:
            _LOG.info("DB: processing CSV file: %s", csv_path)
        
        rows: List[Dict[str, Any]] = []
        processed_count = 0
        skipped_count = 0
        
        try:
            with csv_path.open("r", newline="", encoding="utf-8") as f:
                reader = _csv.DictReader(f)
                
                # Validate required columns
                required_columns = {"ASIN"}
                missing_columns = required_columns - set(reader.fieldnames or [])
                if missing_columns:
                    raise ValueError(f"Missing required columns in CSV: {missing_columns}")
                
                for row_num, row in enumerate(reader, start=1):
                    asin = (row.get("ASIN") or "").strip()
                    seller = (row.get("Seller") or "").strip()
                    
                    if not asin:
                        skipped_count += 1
                        if self._enable_logging and skipped_count <= 10:
                            _LOG.warning("DB: Skipping row %d: missing ASIN", row_num)
                        continue
                    
                    processed_data = {
                        "ASIN": asin,
                        "US_BB_Price": _parse_decimal(row.get("US_BB_Price")),
                        "Package_Weight": _parse_decimal(row.get("Package_Weight")),
                        "FBA_Fee": _parse_decimal(row.get("FBA_Fee")),
                        "Referral_Fee": _parse_decimal(row.get("Referral_Fee")),
                        "Shipping_Cost": _parse_decimal(row.get("Shipping_Cost")),
                        "Category": (row.get("Category") or "").strip() or None,
                        "Amazon Title": (row.get("Amazon Title") or "").strip() or None,
                        "Brand": (row.get("Brand") or "").strip() or None,
                        "#Variations": (row.get("#Variations") or "").strip() or None,
                        "Sales": (row.get("Sales") or "").strip() or None,
                        "Rank Drops 30d": (row.get("Rank Drops 30d") or "").strip() or None,
                        "Rank Drops 60d": (row.get("Rank Drops 60d") or "").strip() or None,
                        "Rank Drops 90d": (row.get("Rank Drops 90d") or "").strip() or None,
                        "Rank Drops 180d": (row.get("Rank Drops 180d") or "").strip() or None,
                        "EAN": (row.get("EAN") or "").strip() or None,
                        "Seller": seller,
                        "Last_Updated": _parse_dt(row.get("last_updated")),
                        "created_at": _parse_dt(row.get("created_at")),
                    }
                    
                    rows.append(processed_data)
                    processed_count += 1

                    if len(rows) >= self._batch_size_db:
                        self._batch_insert_united_state(rows)
                        rows = []
        
        except Exception as e:
            _LOG.error("DB: Error reading CSV file %s: %s", csv_path, e)
            raise

        if self._enable_logging:
            _LOG.info("DB: processed %d rows, skipped %d rows", processed_count, skipped_count)

        if not rows:
            return 0

        # Insert remaining rows
        inserted_count = self._batch_insert_united_state(rows)

        # Get total count
        try:
            total = self._get_table_count(self._target_schema, self._output_table)
            if self._enable_logging:
                _LOG.info('DB: "%s"."%s" total rows=%s', self._target_schema, self._output_table, total)
        except Exception as e:
            if self._enable_logging:
                _LOG.warning("DB: Could not get table count: %s", e)

        return inserted_count

    def _batch_insert_united_state(self, rows: List[Dict[str, Any]]) -> int:
        """Batch insert rows into output table with retry logic."""
        if not rows:
            return 0
        
        t0 = time.time()
        inserted_count = 0
        max_retries = 3
        
        for attempt in range(max_retries):
            try:
                with psycopg.connect(self._dsn, connect_timeout=self._connect_timeout_s) as conn:
                    with conn.cursor() as cur:
                        self._ensure_schema(cur, self._target_schema)
                        self._ensure_output_table(cur)
                        
                        # Use executemany for batch insertion
                        cur.executemany(self._upsert_united_state_sql(), rows)
                        inserted_count = len(rows)
                        
                    conn.commit()
                    break  # Success, exit retry loop
                    
            except Exception as e:
                if "server closed the connection" in str(e).lower() and attempt < max_retries - 1:
                    _LOG.warning("DB: Connection closed on attempt %d/%d, retrying...", attempt + 1, max_retries)
                    time.sleep(1)  # Brief pause before retry
                    continue
                else:
                    _LOG.error("DB: Error batch inserting %d rows: %s", len(rows), e)
                    # Try inserting one by one to identify problematic rows
                    inserted_count = self._insert_one_by_one(rows)
                    break
        
        if self._enable_logging:
            _LOG.info('DB: upserted %d rows into "%s"."%s" in %.1fs', 
                     inserted_count, self._target_schema, self._output_table, time.time() - t0)
        
        return inserted_count

    def _insert_one_by_one(self, rows: List[Dict[str, Any]]) -> int:
        """Insert rows one by one to handle errors individually."""
        inserted_count = 0
        
        with psycopg.connect(self._dsn, connect_timeout=self._connect_timeout_s) as conn:
            with conn.cursor() as cur:
                self._ensure_schema(cur, self._target_schema)
                self._ensure_output_table(cur)
                
                for row in rows:
                    try:
                        cur.execute(self._upsert_united_state_sql(), row)
                        inserted_count += 1
                    except Exception as e:
                        _LOG.warning("DB: Failed to insert row with ASIN=%s: %s", row.get("ASIN"), e)
                        conn.rollback()  # Rollback failed transaction
                        # Continue with next row
                        continue
                    else:
                        conn.commit()
        
        return inserted_count

    def _get_table_count(self, schema: str, table: str) -> int:
        """Get total row count from a table."""
        try:
            with psycopg.connect(self._dsn, connect_timeout=self._connect_timeout_s) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        sql.SQL("SELECT COUNT(*) FROM {};").format(_qual(schema, table))
                    )
                    result = cur.fetchone()
                    return result[0] if result else 0
        except Exception:
            return 0


# Convenience functions for backward compatibility
def fetch_asins_and_sellers_from_input_table(limit: int = None, offset: int = 0) -> dict[str, str]:
    """Fetch ASINs and sellers from the input table."""
    return DbService().fetch_asins_and_sellers_from_input_table(limit, offset)

def asins_from_rows(rows: Iterable[UngatedRow]) -> List[str]:
    """Extract ASINs from UngatedRow objects."""
    return [r.asin for r in rows if r.asin]

def upsert_normalized_csv_to_test_united_state(csv_path: Path) -> int:
    """Upsert normalized CSV data into the output table."""
    return DbService().upsert_normalized_csv_to_test_united_state(csv_path)
