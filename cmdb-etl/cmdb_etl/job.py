"""
vmiq-cmdb-etl — loads ServiceNow Server CMDB CSV dump into PostgreSQL.

Input:  /cmdb/ESTATE/server_cmdb.csv  (or any *.csv file per estate)
Output: cmdb_snapshots + cmdb_ci_records tables

File structure:
  /cmdb/
  ├── ITEAST/
  │   └── server_cmdb.csv
  ├── ITWEST/
  │   └── server_cmdb.csv
  └── ITCENTRAL/
      └── server_cmdb.csv

After successful load each file is archived to:
  /cmdb/ESTATE/archive/server_cmdb_YYYYMMDD_HHMMSS.csv
"""

import os
import sys
import uuid
import asyncio
import logging
import shutil
import csv
from datetime import date, datetime
from pathlib import Path

import asyncpg

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("cmdb-etl")


def get_config() -> dict:
    required = ["DATABASE_URL"]
    missing = [k for k in required if not os.getenv(k)]
    if missing:
        log.error(f"Missing required env vars: {missing}")
        sys.exit(1)
    return {
        "database_url":  os.environ["DATABASE_URL"],
        "cmdb_dir":      Path(os.getenv("CMDB_DIR", "/cmdb")),
        "keep_archives": int(os.getenv("CMDB_KEEP_ARCHIVES", "30")),
    }


def find_cmdb_files(cmdb_dir: Path) -> list[tuple[Path, str]]:
    """
    Find every .csv file under cmdb_dir.
    Returns list of (filepath, estate_name) tuples.
    Skips archive/ folders and hidden files.
    """
    files = []
    if not cmdb_dir.exists():
        log.error(f"CMDB directory does not exist: {cmdb_dir}")
        return files

    # Estate subdirectories
    for subdir in sorted(cmdb_dir.iterdir()):
        if not subdir.is_dir():
            continue
        if subdir.name.lower() == "archive" or subdir.name.startswith("."):
            continue
        estate = subdir.name.upper()
        for f in sorted(subdir.glob("*.csv")):
            if not f.name.startswith("~"):
                files.append((f, estate))
                log.info(f"  Found: [{estate}] {f.name}")

    # Root level fallback
    for f in sorted(cmdb_dir.glob("*.csv")):
        if not f.name.startswith("~"):
            files.append((f, "DEFAULT"))
            log.info(f"  Found: [DEFAULT] {f.name}")

    return files


def parse_cmdb_csv(filepath: Path) -> list[dict]:
    """
    Parse ServiceNow Server CMDB CSV export.
    Handles latin-1 encoding (covers all byte values including 0xa0).
    Returns list of normalised CI dicts.
    """
    records = []
    with open(filepath, "r", encoding="latin-1") as f:
        reader = csv.DictReader(f)
        for row in reader:
            # Skip completely empty rows
            if not any(v.strip() for v in row.values()):
                continue

            # Parse dates safely
            def parse_date(val):
                if not val or not val.strip():
                    return None
                for fmt in ("%m/%d/%Y %H:%M", "%m/%d/%Y %H:%M:%S",
                            "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
                    try:
                        return datetime.strptime(val.strip(), fmt)
                    except ValueError:
                        continue
                return None

            def clean(col, default=None):
                val = row.get(col, "").strip()
                return val if val else default

            def to_int(col, default=None):
                val = clean(col)
                if val is None:
                    return default
                try:
                    return int(float(val))
                except (ValueError, TypeError):
                    return default

            records.append({
                "sys_id":             clean("CI ID"),
                "ci_name":            clean("CI Name"),
                "category":           clean("Category"),
                "subcategory":        clean("Subcategory"),
                "ci_class":           clean("Class"),
                "status":             clean("Status"),
                "sub_status":         clean("Sub-Status"),
                "environment":        clean("Environment"),
                "is_virtual":         clean("Is Virtual", "").upper() == "TRUE",
                "ip_address":         clean("IP Address"),
                "fqdn":               clean("Fully qualified domain name"),
                "os_name":            clean("Operating System"),
                "os_version":         clean("OS Version"),
                "cpu_count":          to_int("CPU count"),
                "cpu_core_count":     to_int("CPU core count"),
                "ram_mb":             to_int("RAM (MB)"),
                "hardware_status":    clean("Hardware Status"),
                "serial_number":      clean("Serial number"),
                "location":           clean("Location"),
                "business_owner":     clean("Business Owner"),
                "it_owner":           clean("IT Owner"),
                "managed_by":         clean("Managed By"),
                "support_group":      clean("Support group"),
                "component_criticality": clean("Component Criticality"),
                "discovery_source":   clean("Discovery source"),
                "last_discovered":    parse_date(clean("Most recent discovery")),
                "created_at":         parse_date(clean("Created")),
                "updated_at":         parse_date(clean("Updated")),
                "decommission_date":  parse_date(clean("Decommission Date")),
            })

    return records


def archive_file(file_path: Path, keep: int) -> None:
    """Move processed file to archive/ with timestamp."""
    archive_dir = file_path.parent / "archive"
    archive_dir.mkdir(exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    dest = archive_dir / f"{file_path.stem}_{stamp}{file_path.suffix}"
    shutil.move(str(file_path), str(dest))
    log.info(f"  Archived → archive/{dest.name}")

    # Keep only last N archives
    archives = sorted(
        archive_dir.glob(f"{file_path.stem}_*{file_path.suffix}"),
        reverse=True
    )
    for old in archives[keep:]:
        old.unlink()
        log.info(f"  Deleted old archive: {old.name}")


async def write_cmdb_snapshot(pool, estate: str,
                               records: list[dict]) -> str:
    """Write all CI records for one estate/file as a single snapshot."""
    snapshot_id = str(uuid.uuid4())

    async with pool.acquire() as conn:
        async with conn.transaction():

            # Create snapshot record
            await conn.execute("""
                INSERT INTO cmdb_snapshots
                    (id, run_date, source, fetched_at,
                     record_count, status)
                VALUES ($1, $2, $3, NOW(), $4, 'processing')
            """, snapshot_id, date.today(), estate, len(records))

            # Bulk insert CI records in batches of 500
            BATCH = 500
            columns = [
                "id", "snapshot_id", "sys_id", "ci_name",
                "ci_class", "category", "subcategory",
                "status", "sub_status", "environment",
                "is_virtual", "ip_address", "fqdn",
                "os_name", "os_version",
                "cpu_count", "cpu_core_count", "ram_mb",
                "hardware_status", "serial_number", "location",
                "business_owner", "it_owner", "managed_by",
                "support_group", "component_criticality",
                "discovery_source", "last_discovered",
                "created_at_source", "updated_at_source",
                "decommission_date",
            ]

            def make_row(r):
                return (
                    str(uuid.uuid4()), snapshot_id,
                    r["sys_id"], r["ci_name"],
                    r["ci_class"], r["category"], r["subcategory"],
                    r["status"], r["sub_status"], r["environment"],
                    r["is_virtual"], r["ip_address"], r["fqdn"],
                    r["os_name"], r["os_version"],
                    r["cpu_count"], r["cpu_core_count"], r["ram_mb"],
                    r["hardware_status"], r["serial_number"], r["location"],
                    r["business_owner"], r["it_owner"], r["managed_by"],
                    r["support_group"], r["component_criticality"],
                    r["discovery_source"], r["last_discovered"],
                    r["created_at"], r["updated_at"],
                    r["decommission_date"],
                )

            for i in range(0, len(records), BATCH):
                batch = records[i:i + BATCH]
                await conn.copy_records_to_table(
                    "cmdb_ci_records",
                    records=[make_row(r) for r in batch],
                    columns=columns,
                )
                log.debug(
                    f"  Written: {min(i+BATCH, len(records))}/{len(records)}")

            # Mark complete
            await conn.execute("""
                UPDATE cmdb_snapshots
                SET status = 'complete', record_count = $2
                WHERE id = $1
            """, snapshot_id, len(records))

    return snapshot_id


async def log_pipeline(pool, run_id: str, status: str,
                        records_in: int = 0, records_out: int = 0,
                        error: str = None) -> None:
    if status == "running":
        await pool.execute("""
            INSERT INTO pipeline_run_log
                (id, run_date, pipeline, status, started_at, records_in)
            VALUES ($1, $2, 'cmdb', 'running', NOW(), $3)
        """, run_id, date.today(), records_in)
    else:
        await pool.execute("""
            UPDATE pipeline_run_log
            SET status=$2, finished_at=NOW(),
                records_out=$3, error_message=$4
            WHERE id=$1
        """, run_id, status, records_out, error)


async def main() -> None:
    cfg     = get_config()
    cmdb_dir = cfg["cmdb_dir"]

    log.info("=" * 60)
    log.info("CMDB ETL — Server CI records")
    log.info(f"CMDB dir : {cmdb_dir}")
    log.info(f"Run date : {date.today()}")
    log.info("=" * 60)

    # Find all CSV files
    log.info("Scanning for CMDB files...")
    files = find_cmdb_files(cmdb_dir)

    if not files:
        log.error(
            f"No .csv files found under {cmdb_dir}\n"
            f"Expected: /cmdb/ITEAST/server_cmdb.csv"
        )
        sys.exit(1)

    log.info(f"Found {len(files)} file(s)")

    # Connect to DB
    pool = await asyncpg.create_pool(
        cfg["database_url"],
        min_size=2, max_size=8, command_timeout=60)
    log.info("Connected to PostgreSQL")

    run_id = str(uuid.uuid4())
    await log_pipeline(pool, run_id, "running", records_in=len(files))

    total    = 0
    succeeded = []
    failed    = []

    for file_path, estate in files:
        label   = f"[{estate}] {file_path.name}"
        size_mb = file_path.stat().st_size / 1024 / 1024
        log.info("-" * 60)
        log.info(f"Processing {label} ({size_mb:.1f} MB)")

        try:
            # Parse CSV
            records = parse_cmdb_csv(file_path)
            log.info(f"  Parsed  — {len(records):,} CI records")

            if not records:
                raise ValueError("No records found in file")

            # Filter — only virtual servers (skip physical, network etc)
            virtual = [r for r in records if r["is_virtual"]]
            log.info(
                f"  Virtual servers: {len(virtual):,} / "
                f"Total CIs: {len(records):,}"
            )

            # Write to DB
            snapshot_id = await write_cmdb_snapshot(pool, estate, records)
            total += len(records)

            # Archive
            archive_file(file_path, cfg["keep_archives"])

            succeeded.append(label)
            log.info(f"  ✓ Done  — snapshot {snapshot_id[:8]}...")

        except Exception as exc:
            log.error(f"  ✗ FAILED: {exc}", exc_info=True)
            failed.append(f"{label}: {exc}")

    # Summary
    log.info("=" * 60)
    log.info(f"CMDB ETL complete")
    log.info(f"  Succeeded : {len(succeeded)}/{len(files)}")
    log.info(f"  Failed    : {len(failed)}/{len(files)}")
    log.info(f"  Total CIs : {total:,}")

    status = "success" if not failed else \
             ("partial" if succeeded else "failed")

    await log_pipeline(pool, run_id, status,
                       records_out=total,
                       error="\n".join(failed) if failed else None)
    await pool.close()

    if status == "failed":
        sys.exit(1)

    log.info("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
