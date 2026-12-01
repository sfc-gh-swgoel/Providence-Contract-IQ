-- =====================================================================================
-- MRF (Price Transparency) ingestion - 01 one-time admin setup
-- Run ONCE as ACCOUNTADMIN. Everything after this runs as MRF_PLATFORM_ADMIN / MRF_JOB_ROLE.
-- Reflects objects deployed in PROVIDENCE_MRF_POC (SFPSCOGS-AJAIN_AWS) as of 2026-11-24.
--
-- No role in the pipeline holds CREATE WAREHOUSE. The four pool warehouses are created here, once, by the admin,
-- and then handed to MRF_PLATFORM_ADMIN. Owning a warehouse is enough to resize / prewarm it, so no
-- account-level privilege is needed at runtime. Warehouses are never created or dropped by the pipeline.
-- =====================================================================================
USE ROLE ACCOUNTADMIN;

-- ---------- Database / schema / stage ----------
CREATE DATABASE IF NOT EXISTS PROVIDENCE_MRF_POC;
CREATE SCHEMA IF NOT EXISTS PROVIDENCE_MRF_POC.MRF;
CREATE STAGE IF NOT EXISTS PROVIDENCE_MRF_POC.MRF.MRF_STAGE DIRECTORY = (ENABLE = TRUE);

-- ---------- Roles ----------
-- MRF_PLATFORM_ADMIN: owns the 4 pool warehouses + the guarded resize/prewarm SP. No account-level privileges.
-- MRF_JOB_ROLE:       runtime role for all ingestion jobs. No SYSADMIN / ACCOUNTADMIN, no CREATE WAREHOUSE.
CREATE ROLE IF NOT EXISTS MRF_PLATFORM_ADMIN COMMENT = 'Owns MRF warehouse pools + provisioning SP';
CREATE ROLE IF NOT EXISTS MRF_JOB_ROLE       COMMENT = 'Runtime role for MRF ingestion jobs (no admin)';
GRANT ROLE MRF_PLATFORM_ADMIN TO ROLE SYSADMIN;
GRANT ROLE MRF_JOB_ROLE       TO ROLE SYSADMIN;

-- Service user for scheduled jobs (key-pair auth; attach the public key before use)
CREATE USER IF NOT EXISTS MRF_SVC_USER TYPE = SERVICE DEFAULT_ROLE = MRF_JOB_ROLE
  COMMENT = 'Service user for MRF jobs; attach RSA_PUBLIC_KEY before use';
-- ALTER USER MRF_SVC_USER SET RSA_PUBLIC_KEY = '<public key>';
GRANT ROLE MRF_JOB_ROLE TO USER MRF_SVC_USER;

-- ---------- Account-level privileges (the only ones) ----------
-- (No CREATE WAREHOUSE for any MRF role.)
GRANT EXECUTE TASK, EXECUTE MANAGED TASK ON ACCOUNT TO ROLE MRF_JOB_ROLE;
GRANT EXECUTE ALERT ON ACCOUNT TO ROLE MRF_JOB_ROLE;   -- only if the job role should own/run the health alert

-- ---------- Egress to payer sites ----------
-- Add payer hosts as they are onboarded. UHC redirects to mrfstorage.uhc.com.
CREATE OR REPLACE NETWORK RULE PROVIDENCE_MRF_POC.MRF.MRF_EGRESS_RULE
  MODE = EGRESS TYPE = HOST_PORT
  VALUE_LIST = ('transparency-in-coverage.uhc.com', 'mrfstorage.uhc.com', 'd25kgz5rikkq4n.cloudfront.net');
CREATE OR REPLACE EXTERNAL ACCESS INTEGRATION MRF_EAI
  ALLOWED_NETWORK_RULES = (PROVIDENCE_MRF_POC.MRF.MRF_EGRESS_RULE) ENABLED = TRUE;
GRANT USAGE ON INTEGRATION MRF_EAI TO ROLE MRF_JOB_ROLE;
GRANT USAGE ON INTEGRATION MRF_EAI TO ROLE MRF_PLATFORM_ADMIN;

-- ---------- Warehouse pools: created once by the admin, then owned by the platform role ----------
USE ROLE ACCOUNTADMIN;   -- or SYSADMIN

-- Control WH: runs worker/dispatcher procedure bodies only. Heavy statements switch to pool WHs,
-- so a pool statement timeout cancels one file's statement, never the whole worker.
CREATE WAREHOUSE IF NOT EXISTS WH_MRF_CTL WAREHOUSE_SIZE = 'XSMALL' WAREHOUSE_TYPE = 'STANDARD'
  MIN_CLUSTER_COUNT = 1 MAX_CLUSTER_COUNT = 2 MAX_CONCURRENCY_LEVEL = 32
  AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE STATEMENT_TIMEOUT_IN_SECONDS = 14400
  COMMENT = 'MRF control WH: worker/dispatcher procedure bodies';

-- Tier XS: < 50 MB gz. Small files packed 8 per cluster.
CREATE WAREHOUSE IF NOT EXISTS WH_MRF_XS WAREHOUSE_SIZE = 'MEDIUM' WAREHOUSE_TYPE = 'STANDARD'
  MIN_CLUSTER_COUNT = 1 MAX_CLUSTER_COUNT = 4 SCALING_POLICY = 'STANDARD' MAX_CONCURRENCY_LEVEL = 8
  AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE STATEMENT_TIMEOUT_IN_SECONDS = 1800
  COMMENT = 'MRF pool: small files, packed 8 per cluster';

-- Tier M: 50-500 MB gz, and the parse step of tier L. One file per cluster.
CREATE WAREHOUSE IF NOT EXISTS WH_MRF_M WAREHOUSE_SIZE = 'MEDIUM' WAREHOUSE_TYPE = 'SNOWPARK-OPTIMIZED' RESOURCE_CONSTRAINT = 'MEMORY_16X'
  MIN_CLUSTER_COUNT = 1 MAX_CLUSTER_COUNT = 10 SCALING_POLICY = 'STANDARD' MAX_CONCURRENCY_LEVEL = 1
  AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE STATEMENT_TIMEOUT_IN_SECONDS = 10800
  COMMENT = 'MRF pool: medium files + parse step of large files, 1 file per cluster';

-- Tier L: flatten step of > 500 MB gz files. One file per cluster.
CREATE WAREHOUSE IF NOT EXISTS WH_MRF_L WAREHOUSE_SIZE = 'XLARGE' WAREHOUSE_TYPE = 'SNOWPARK-OPTIMIZED' RESOURCE_CONSTRAINT = 'MEMORY_16X'
  MIN_CLUSTER_COUNT = 1 MAX_CLUSTER_COUNT = 3 SCALING_POLICY = 'STANDARD' MAX_CONCURRENCY_LEVEL = 1
  AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE STATEMENT_TIMEOUT_IN_SECONDS = 10800
  COMMENT = 'MRF pool: flatten step of large files';

-- Hand ownership to the platform role: the owner can ALTER (resize / prewarm) its warehouses without CREATE WAREHOUSE
GRANT OWNERSHIP ON WAREHOUSE WH_MRF_CTL TO ROLE MRF_PLATFORM_ADMIN COPY CURRENT GRANTS;
GRANT OWNERSHIP ON WAREHOUSE WH_MRF_XS  TO ROLE MRF_PLATFORM_ADMIN COPY CURRENT GRANTS;
GRANT OWNERSHIP ON WAREHOUSE WH_MRF_M   TO ROLE MRF_PLATFORM_ADMIN COPY CURRENT GRANTS;
GRANT OWNERSHIP ON WAREHOUSE WH_MRF_L   TO ROLE MRF_PLATFORM_ADMIN COPY CURRENT GRANTS;

-- Job role can use / resume / suspend / monitor pools, but NOT resize them (no MODIFY); resizing goes through PROVISION_WH
GRANT USAGE, OPERATE, MONITOR ON WAREHOUSE WH_MRF_CTL TO ROLE MRF_JOB_ROLE;
GRANT USAGE, OPERATE, MONITOR ON WAREHOUSE WH_MRF_XS  TO ROLE MRF_JOB_ROLE;
GRANT USAGE, OPERATE, MONITOR ON WAREHOUSE WH_MRF_M   TO ROLE MRF_JOB_ROLE;
GRANT USAGE, OPERATE, MONITOR ON WAREHOUSE WH_MRF_L   TO ROLE MRF_JOB_ROLE;

-- ---------- Credit guardrail (resource monitor assignment requires ACCOUNTADMIN) ----------
CREATE RESOURCE MONITOR IF NOT EXISTS RM_MRF_POOLS WITH CREDIT_QUOTA = 150 FREQUENCY = MONTHLY START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 80 PERCENT DO NOTIFY ON 100 PERCENT DO SUSPEND ON 110 PERCENT DO SUSPEND_IMMEDIATE;
ALTER WAREHOUSE WH_MRF_CTL SET RESOURCE_MONITOR = RM_MRF_POOLS;
ALTER WAREHOUSE WH_MRF_XS  SET RESOURCE_MONITOR = RM_MRF_POOLS;
ALTER WAREHOUSE WH_MRF_M   SET RESOURCE_MONITOR = RM_MRF_POOLS;
ALTER WAREHOUSE WH_MRF_L   SET RESOURCE_MONITOR = RM_MRF_POOLS;
-- All MRF compute is on these 4 warehouses, so this monitor covers all MRF warehouse credits.
-- Not covered: the serverless dispatcher task (serverless compute is not tracked by warehouse resource monitors).
