#!/usr/bin/env python3
"""
Update api_scraper.u_and_t_scaned_20k table with RocketSource historical data
Keep Seller column intact, add: Amazon title, Image, variations, Amazon Monthly Sold, EAN, Sales Rank Drops 30D, BSR Drop 30 Days
Uses exact same field mapping as pure_historical_scan.py
"""

import os
import psycopg
import csv
import tempfile
import logging
import requests
from datetime import datetime
from pathlib import Path
from dotenv import load_dotenv

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("update_u_and_t")

# Load environment variables
load_dotenv(dotenv_path=Path(__file__).parent.parent / ".env")

from Script.config import RocketSourceConfig
from Script.client import RocketSourceClient

def pick(row: dict[str, str], keys: list[str]) -> str:
    """Pick the first non-empty value from the given keys."""
    for k in keys:
        v = row.get(k)
        if isinstance(v, str) and v.strip() != "":
            return v
    return ""

def pick_first_ean(row: dict[str, str]) -> str:
    """Extract the first EAN from comma-separated values."""
    for key in ["EAN", "EAN-13", "GTIN"]:
        ean_value = row.get(key, "").strip()
        if ean_value:
            # Take first EAN if comma-separated
            first_ean = ean_value.split(",")[0].strip()
            if first_ean:
                return first_ean
    return ""

def pick_amazon_monthly_sold(row: dict[str, str]) -> str:
    """Extract Amazon Monthly Sold - use only the exact field from UI, no fallback."""
    # Use only the Amazon Monthly Sold field to match UI exactly
    monthly_sold = row.get("Amazon Monthly Sold", "").strip()
    if monthly_sold and monthly_sold != "" and monthly_sold != "0":
        return monthly_sold
    
    # Return empty when Amazon Monthly Sold is null/empty to match UI
    return ""

def pick_sales_rank_drops_30d(row: dict[str, str]) -> str:
    """Extract Sales Rank Drops 30d - use the exact field name from raw data."""
    # Use the exact field name from the raw RocketSource data
    value = row.get("Sales Rank Drops 30d", "").strip()
    if value and value != "" and value != "0":
        return value
    
    return ""

def pick_bsr_drop_30_days(row: dict[str, str]) -> str:
    """Extract BSR Drop 30 Days from CSV row."""
    # Try different possible field names for BSR drop
    bsr_drop = pick(row, ["Sales Rank Drops 30d", "Sales_Rank_Drops_30d", "BSR Drop 30d", "BSR_Drop_30d"])
    return bsr_drop

def update_u_and_t_table_with_rocketsource():
    """Update existing U&T table with RocketSource data"""
    
    log.info("🚀 Starting U&T table update with RocketSource data...")
    
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        log.error("❌ DATABASE_URL not found in environment variables")
        return
    
    log.info("🔗 Connecting to database...")
    try:
        with psycopg.connect(db_url, connect_timeout=10) as conn:
            with conn.cursor() as cur:
                
                # First, get all ASINs from the U&T table
                log.info("📊 Getting ASINs from U&T table...")
                cur.execute('SELECT DISTINCT asin FROM api_scraper.u_and_t_scaned_20k ORDER BY asin')
                u_t_asins = [row[0] for row in cur.fetchall()]
                log.info(f"✅ Found {len(u_t_asins):,} ASINs in U&T table")
                
                # Check which columns we need to add and remove
                log.info("🔍 Checking table structure...")
                cur.execute("""
                    SELECT column_name FROM information_schema.columns 
                    WHERE table_schema = 'api_scraper' 
                    AND table_name = 'u_and_t_scaned_20k'
                """)
                existing_columns = [row[0] for row in cur.fetchall()]
                log.info(f"📋 Found {len(existing_columns)} existing columns")
                
                # Remove the old Sales_Rank_Drops column if it exists
                if "Sales_Rank_Drops" in existing_columns:
                    log.info("🗑️ Removing old Sales_Rank_Drops column...")
                    cur.execute('ALTER TABLE api_scraper.u_and_t_scaned_20k DROP COLUMN "Sales_Rank_Drops"')
                    conn.commit()
                    existing_columns.remove("Sales_Rank_Drops")
                    log.info("✅ Removed old Sales_Rank_Drops column")
                
                # Columns we want to add (matching pure_historical_scan.py field names)
                columns_to_add = {
                    'amazon_title': 'character varying',
                    'image': 'character varying', 
                    'variations': 'character varying',
                    'amazon_monthly_sold': 'character varying',
                    'ean': 'character varying',
                    'sales_rank_drops_30d': 'character varying',
                    'bsr_drop_30_days': 'character varying'
                } 
                
                # Add missing columns
                columns_added = 0
                for col_name, col_type in columns_to_add.items():
                    if col_name not in existing_columns:
                        log.info(f"➕ Adding column: {col_name} ({col_type})")
                        cur.execute(f"""
                            ALTER TABLE api_scraper.u_and_t_scaned_20k 
                            ADD COLUMN {col_name} {col_type}
                        """)
                        conn.commit()
                        columns_added += 1
                    else:
                        log.info(f"✅ Column {col_name} already exists")
                
                log.info(f"📊 Added {columns_added} new columns to table")
                
                # Set up RocketSource client
                log.info("⚙️ Setting up RocketSource client...")
                cfg = RocketSourceConfig.from_env()
                client = RocketSourceClient(cfg)
                
                # Check for and delete running scans first
                log.info("🗑️ Checking for and deleting running scans...")
                try:
                    headers = {
                        "Authorization": f"Bearer {cfg.api_key}",
                        "Content-Type": "application/json"
                    }
                    
                    # Get current scans
                    response = requests.get(f"{cfg.base_url}/scans", headers=headers, timeout=30)
                    if response.status_code == 200:
                        scans = response.json()
                        running_scans = [s for s in scans if s.get('status', '').lower() in ['inprogress', 'running', 'pending', 'cancelled']]
                        
                        if running_scans:
                            log.info(f"🗑️ Found {len(running_scans)} running/cancelled scans, deleting...")
                            for scan in running_scans:
                                scan_id = scan.get('id')
                                status = scan.get('status', '').lower()
                                log.info(f"   Deleting scan {scan_id} (status: {status})")
                                delete_response = requests.delete(f"{cfg.base_url}/scans/{scan_id}", headers=headers, timeout=30)
                                log.info(f"   {'✅' if delete_response.status_code in [200, 404] else '❌'} Deleted scan {scan_id}")
                            import time
                            time.sleep(2)
                        else:
                            log.info("✅ No running scans found")
                    else:
                        log.warning(f"⚠️ Could not check for running scans: {response.status_code}")
                        
                except Exception as e:
                    log.warning(f"⚠️ Could not check for running scans: {e}")
                
                # Wait for any active scans
                if client.wait_for_active_scans(timeout=300):  # 5 minutes
                    log.info("✅ No active scans, proceeding...")
                else:
                    log.error("❌ Timed out waiting for active scans")
                    return
                
                # Create temporary CSV for RocketSource scan
                with tempfile.TemporaryDirectory(prefix="u_t_rocketsource_") as tmp:
                    tmp_dir = Path(tmp)
                    input_csv = tmp_dir / "input.csv"
                    raw_results = tmp_dir / "raw_results.csv"
                    
                    # Write ASINs to CSV
                    log.info("📝 Creating input CSV for RocketSource scan...")
                    with input_csv.open("w", newline="", encoding="utf-8") as f:
                        writer = csv.writer(f)
                        writer.writerow(["ASIN", "PRICE"])
                        for asin in u_t_asins:
                            writer.writerow([asin, 0.001])
                    
                    log.info(f"📄 Wrote {len(u_t_asins):,} ASINs to input CSV")
                    log.info(f"📍 Input CSV path: {input_csv}")
                    
                    # Run RocketSource scan
                    log.info("🚀 Starting RocketSource Historical scan...")
                    try:
                        # The client will handle rate limiting automatically
                        upload_id, scan_id, results_bytes = client.run_csv_scan(input_csv, raw_results)
                        log.info(f"✅ RocketSource scan completed! Scan ID: {scan_id}")
                        log.info(f"📊 Upload ID: {upload_id}")
                        
                        # Save raw results for inspection
                        raw_results.write_bytes(results_bytes)
                        log.info(f"💾 Raw results saved to: {raw_results}")
                        log.info(f"📏 Raw results size: {len(results_bytes):,} bytes")
                        
                        # Process results and update database
                        log.info("🔄 Processing results and updating database...")
                        
                        # Read RocketSource results
                        with raw_results.open("r", encoding="utf-8") as f:
                            reader = csv.DictReader(f)
                            rocketsource_data = {}
                            
                            for row in reader:
                                asin = row.get("ASIN", "").strip()
                                if asin:
                                    # Extract the fields we need using exact same mapping as pure_historical_scan.py
                                    rocketsource_data[asin] = {
                                        'Amazon_Title': pick(row, ["Title", "Product Title", "Amazon Title"]),
                                        'Image': pick(row, ["Image", "Product Image", "Picture", "Photo URL"]),
                                        'Variations': pick(row, ["# Variations", "#Variations", "Variations", "Number of Variations"]),
                                        'Amazon_Monthly_Sold': pick_amazon_monthly_sold(row),
                                        'EAN': pick_first_ean(row),
                                        'Sales_Rank_Drops_30D': pick_sales_rank_drops_30d(row),
                                        'BSR_Drop_30_Days': pick_bsr_drop_30_days(row)
                                    }
                        
                        log.info(f"📊 Processed {len(rocketsource_data):,} ASINs from RocketSource")
                        
                        # Show sample of extracted data
                        sample_asins = list(rocketsource_data.keys())[:3]
                        log.info("🔍 Sample extracted data:")
                        for asin in sample_asins:
                            data = rocketsource_data[asin]
                            log.info(f"  ASIN {asin}:")
                            log.info(f"    Title: {data['Amazon_Title'][:50]}..." if len(data['Amazon_Title']) > 50 else f"    Title: {data['Amazon_Title']}")
                            log.info(f"    Monthly Sold: {data['Amazon_Monthly_Sold']}")
                            log.info(f"    Sales Rank Drops: {data['Sales_Rank_Drops_30D']}")
                            log.info(f"    BSR Drop 30 Days: {data['BSR_Drop_30_Days']}")
                            log.info(f"    Variations: {data['Variations']}")
                            log.info(f"    EAN: {data['EAN']}")
                        
                        # Update the U&T table with RocketSource data (existing records only)
                        log.info("💾 Updating U&T table with RocketSource data...")
                        updated_count = 0
                        error_count = 0
                        
                        for asin, data in rocketsource_data.items():
                            try:
                                # Update only the RocketSource fields, exclude asin, seller, and last_updated
                                cur.execute("""
                                    UPDATE api_scraper.u_and_t_scaned_20k 
                                    SET 
                                        amazon_title = %s,
                                        image = %s,
                                        variations = %s,
                                        amazon_monthly_sold = %s,
                                        ean = %s,
                                        sales_rank_drops_30d = %s,
                                        bsr_drop_30_days = %s
                                    WHERE asin = %s
                                """, (
                                    data['Amazon_Title'],
                                    data['Image'],
                                    data['Variations'],
                                    data['Amazon_Monthly_Sold'],
                                    data['EAN'],
                                    data['Sales_Rank_Drops_30D'],
                                    data['BSR_Drop_30_Days'],
                                    asin
                                ))
                                updated_count += 1
                                
                                # Progress logging every 1000 updates
                                if updated_count % 1000 == 0:
                                    log.info(f"  📈 Progress: {updated_count:,} rows updated...")
                                    
                            except Exception as e:
                                error_count += 1
                                log.error(f"⚠️ Error updating ASIN {asin}: {e}")
                        
                        conn.commit()
                        log.info(f"✅ Successfully updated {updated_count:,} rows in U&T table")
                        if error_count > 0:
                            log.warning(f"⚠️ Encountered {error_count} errors during update")
                        
                        # Show statistics
                        log.info("📊 Update Statistics:")
                        log.info(f"  Total ASINs processed: {len(rocketsource_data):,}")
                        log.info(f"  Successfully updated: {updated_count:,}")
                        log.info(f"  Errors: {error_count}")
                        
                        # Show sample results
                        log.info("📋 Sample updated data:")
                        cur.execute("""
                            SELECT asin, amazon_title, amazon_monthly_sold, 
                                   sales_rank_drops_30d, bsr_drop_30_days, variations, ean, seller
                            FROM api_scraper.u_and_t_scaned_20k 
                            WHERE amazon_monthly_sold IS NOT NULL 
                            AND amazon_monthly_sold != ''
                            LIMIT 5
                        """)
                        
                        samples = cur.fetchall()
                        for row in samples:
                            log.info(f"  ASIN: {row[0]}")
                            title = row[1]
                            log.info(f"    Title: {title[:50]}..." if len(title) > 50 else f"    Title: {title}")
                            log.info(f"    Monthly Sold: {row[2]}")
                            log.info(f"    Sales Rank Drops 30D: {row[3]}")
                            log.info(f"    BSR Drop 30 Days: {row[4]}")
                            log.info(f"    Variations: {row[5]}")
                            log.info(f"    EAN: {row[6]}")
                            log.info(f"    Seller: {row[7]}")
                            log.info("")
                        
                        log.info("🎉 U&T table update completed successfully!")
                        
                    except Exception as e:
                        log.error(f"❌ RocketSource scan failed: {e}")
                        log.info("⏳ Waiting 60 seconds before retry...")
                        import time
                        time.sleep(60)
                        
                        # Retry once
                        try:
                            log.info("🔄 Retrying RocketSource scan...")
                            upload_id, scan_id, results_bytes = client.run_csv_scan(input_csv, raw_results)
                            log.info(f"✅ Retry successful! Scan ID: {scan_id}")
                            
                            # Continue with processing as above...
                            # (For now, let's just continue with the existing flow)
                            
                        except Exception as retry_e:
                            log.error(f"❌ Retry also failed: {retry_e}")
                            return
                
    except Exception as e:
        log.error(f"❌ Database error: {e}")
        return

if __name__ == "__main__":
    update_u_and_t_table_with_rocketsource()
