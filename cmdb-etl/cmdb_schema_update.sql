-- ============================================================
-- CMDB schema update — matches server_cmdb.csv exact columns
-- Run this in PostgreSQL before deploying the CMDB ETL job
--
-- oc exec -n vmiq-data -it statefulset/vmiq-postgres -- \
--   psql -U vmiquser -d vmiq -f /tmp/cmdb_schema_update.sql
-- ============================================================

-- Drop and recreate cmdb_ci_records with exact columns from file
DROP TABLE IF EXISTS cmdb_drift_results;
DROP TABLE IF EXISTS cmdb_ci_records;
DROP TABLE IF EXISTS cmdb_snapshots;

-- CMDB daily snapshot (one row per file load)
CREATE TABLE cmdb_snapshots (
    id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    run_date        DATE NOT NULL,
    source          TEXT,                  -- estate name e.g. 'ITEAST'
    fetched_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    record_count    INT DEFAULT 0,
    status          TEXT NOT NULL DEFAULT 'processing'
);
CREATE INDEX idx_cmdb_snap_date ON cmdb_snapshots(run_date);

-- CI records — one row per CI per daily snapshot
CREATE TABLE cmdb_ci_records (
    id                   UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    snapshot_id          UUID NOT NULL REFERENCES cmdb_snapshots(id) ON DELETE CASCADE,

    -- Identity
    sys_id               TEXT NOT NULL,          -- CI ID e.g. ASM1308680
    ci_name              TEXT NOT NULL,          -- CI Name — match key vs VM name
    ci_class             TEXT,                   -- Linux Server, Windows Server etc
    category             TEXT,                   -- Virtual Server
    subcategory          TEXT,                   -- Linux server / Windows server

    -- Status
    status               TEXT,                   -- Deployed, Retired etc
    sub_status           TEXT,                   -- Functional, Decommissioned etc
    hardware_status      TEXT,                   -- Installed, Decommissioned etc
    environment          TEXT,                   -- Production, QA, Dev etc
    is_virtual           BOOLEAN DEFAULT TRUE,

    -- Network
    ip_address           TEXT,
    fqdn                 TEXT,

    -- OS
    os_name              TEXT,                   -- Operating System
    os_version           TEXT,                   -- OS Version

    -- Compute
    cpu_count            INT,                    -- CPU count
    cpu_core_count       INT,                    -- CPU core count
    ram_mb               INT,                    -- RAM (MB)

    -- Asset info
    serial_number        TEXT,
    location             TEXT,
    component_criticality TEXT,

    -- Ownership
    business_owner       TEXT,
    it_owner             TEXT,
    managed_by           TEXT,
    support_group        TEXT,

    -- Discovery
    discovery_source     TEXT,
    last_discovered      TIMESTAMPTZ,

    -- Audit
    created_at_source    TIMESTAMPTZ,           -- Created in CMDB
    updated_at_source    TIMESTAMPTZ,           -- Last updated in CMDB
    decommission_date    TIMESTAMPTZ,

    CONSTRAINT uq_cmdb_ci UNIQUE (snapshot_id, sys_id)
);

CREATE INDEX idx_cmdb_ci_snapshot  ON cmdb_ci_records(snapshot_id);
CREATE INDEX idx_cmdb_ci_name      ON cmdb_ci_records(lower(ci_name));
CREATE INDEX idx_cmdb_ci_status    ON cmdb_ci_records(status);
CREATE INDEX idx_cmdb_ci_env       ON cmdb_ci_records(environment);

-- Drift results — vmware_only or drift_detected only (no clean rows stored)
CREATE TABLE cmdb_drift_results (
    id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    run_date         DATE NOT NULL,
    vm_snapshot_id   UUID REFERENCES vcenter_snapshots(id),
    cmdb_snapshot_id UUID REFERENCES cmdb_snapshots(id),

    -- 'vmware_only'    VM in RVTools, missing from CMDB
    -- 'drift_detected' VM in both, attribute values differ
    match_status     TEXT NOT NULL,

    vm_id            UUID REFERENCES virtual_machines(id),
    cmdb_ci_id       UUID REFERENCES cmdb_ci_records(id),

    -- JSON diff: {"field": {"vmware": val1, "cmdb": val2}}
    drift_fields     JSONB,

    -- 'critical' | 'warning' | 'info'
    drift_severity   TEXT NOT NULL,

    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_drift_run_date  ON cmdb_drift_results(run_date);
CREATE INDEX idx_drift_status    ON cmdb_drift_results(match_status);
CREATE INDEX idx_drift_severity  ON cmdb_drift_results(drift_severity);
CREATE INDEX idx_drift_vm        ON cmdb_drift_results(vm_id);

-- Partial index for dashboard queries (only show these two statuses)
CREATE INDEX idx_drift_ui ON cmdb_drift_results(run_date, drift_severity)
    WHERE match_status IN ('vmware_only', 'drift_detected');

-- Verify
SELECT 'cmdb_snapshots'    AS table_name, COUNT(*) FROM cmdb_snapshots
UNION ALL
SELECT 'cmdb_ci_records',    COUNT(*) FROM cmdb_ci_records
UNION ALL
SELECT 'cmdb_drift_results', COUNT(*) FROM cmdb_drift_results;
