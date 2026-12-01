# MRF Price Transparency Ingestion on Snowflake - Runbook

Account: `SFPSCOGS-AJAIN_AWS` (POC) | Database: `PROVIDENCE_MRF_POC.MRF` | Last verified: 2026-11-23

## What it does

Downloads payer Transparency-in-Coverage MRF files (`.json.gz`), parses them as they stream in, and loads
`RATES`, `PROVIDER_GROUPS` and `MRF_HEADER`. No DuckDB, no ADLS, no intermediate files. Files run in parallel
on a fixed pool of auto-scaling warehouses. The runtime role has **no SYSADMIN / ACCOUNTADMIN** and cannot create or
resize warehouses except through a guarded procedure.

```
ENQUEUE_MRF(url) --HEAD size--> MRF_QUEUE (tier XS / M / L)
MRF_DISPATCH_TASK (every 1 min, serverless) --> wakes idle worker tasks, up to MAX_PARALLEL per tier
MRF_W_<tier>_<nn> (standalone tasks on WH_MRF_CTL) --> MRF_WORKER loop:
    claim file -> parse on PARSE_WH (PARSE_MRF_FAST) -> flatten on FLATTEN_WH (FLATTEN_MRF) -> DONE
    failure (timeout/memory/cancel) -> retry one tier up; 3 attempts -> FAILED
```

## Files

| File | Run as | Purpose |
|---|---|---|
| `01_admin_setup.sql` | ACCOUNTADMIN, once | Roles, service user, EAI, warehouse pools, resource monitor |
| `02_objects.sql` | ACCOUNTADMIN / schema owner | Tables, parser, worker, dispatcher, provisioning SPs, views, task, alert |
| `03_grants.sql` | ACCOUNTADMIN | Least-privilege grants + ownership hand-off |
| `04_enqueue_test_batch.sql` | MRF_JOB_ROLE | Sample batch of 27 UHC files + Cigna |

After `03_grants.sql`, create the worker tasks **as the job role** (secondary roles off):
```sql
USE ROLE MRF_JOB_ROLE; USE SECONDARY ROLES NONE; USE WAREHOUSE WH_MRF_CTL;
CALL PROVIDENCE_MRF_POC.MRF.SETUP_MRF_WORKERS();   -- 8 XS + 10 M + 3 L worker tasks
```

## Tiers and compute

| Tier | gz size | Parse WH | Flatten WH | Files per cluster | Clusters | Max parallel | Lease |
|---|---|---|---|---|---|---|---|
| XS | < 50 MB | `WH_MRF_XS` (Std Medium) | same | 8 | 1-4 | 8 | 30 min |
| M | 50-500 MB | `WH_MRF_M` (SPO Medium 16X) | same | 1 | 1-10 | 10 | 90 min |
| L | > 500 MB | `WH_MRF_M` | `WH_MRF_L` (SPO XL 16X) | 1 | 1-3 | 3 | 240 min |
| control | - | `WH_MRF_CTL` (Std XS) runs worker/dispatcher bodies only | | 32 | 1-2 | - | - |

- One file is one query and never spans clusters. **Bigger file = bigger warehouse size; more files = more clusters.**
- Parsing is a single stream per gzip file, so a larger WH barely speeds the parse; it speeds the flatten.
  That is why tier L parses on Medium and only flattens on XL.
- Warehouses stay suspended until work arrives (`AUTO_RESUME`, `MIN_CLUSTER_COUNT=1`) and suspend 60 s after the last query.
- Tier assignment: size from HEAD request, raised to the tier the same file needed last month (history),
  unknown size defaults to M.

## Day-to-day operations

Start / stop processing (dispatcher costs ~0.8 credits/day when left running on an empty queue):
```sql
ALTER TASK  PROVIDENCE_MRF_POC.MRF.MRF_DISPATCH_TASK RESUME;   -- start
ALTER ALERT PROVIDENCE_MRF_POC.MRF.MRF_HEALTH_ALERT  RESUME;
ALTER TASK  PROVIDENCE_MRF_POC.MRF.MRF_DISPATCH_TASK SUSPEND;  -- stop when the queue is drained
ALTER ALERT PROVIDENCE_MRF_POC.MRF.MRF_HEALTH_ALERT  SUSPEND;
```

Add files:
```sql
CALL PROVIDENCE_MRF_POC.MRF.ENQUEUE_MRF('<FILE_ID>', '<PAYER>', '<https url>');   -- FILE_ID: [A-Za-z0-9_-]{1,100}
```
New payer host? Add it to `MRF_EGRESS_RULE` (ACCOUNTADMIN) first. Check redirects - UHC redirects to `mrfstorage.uhc.com`.

Monitor:
```sql
SELECT * FROM PROVIDENCE_MRF_POC.MRF.MRF_PIPELINE_HEALTH_V ORDER BY TIER_RANK;   -- backlog, in flight, failed, stale leases
SELECT * FROM PROVIDENCE_MRF_POC.MRF.MRF_QUEUE WHERE STATUS IN ('CLAIMED','FAILED');
SELECT * FROM PROVIDENCE_MRF_POC.MRF.MRF_ALERT_LOG ORDER BY TS DESC;               -- alert output (every 15 min)
```

Tune parallelism (no code change, no admin):
```sql
UPDATE PROVIDENCE_MRF_POC.MRF.MRF_CONFIG SET MAX_PARALLEL = 20 WHERE TIER = 'M';
CALL PROVIDENCE_MRF_POC.MRF.SETUP_MRF_WORKERS();   -- as MRF_JOB_ROLE; recreates worker tasks
-- MAX_PARALLEL above a pool's MAX_CLUSTER_COUNT: raise the pool's max clusters (up to 10) with PROVISION_WH RESIZE below
```

Retry a failed file:
```sql
UPDATE PROVIDENCE_MRF_POC.MRF.MRF_QUEUE SET STATUS = 'NEW', ATTEMPTS = 0, ERROR = NULL, TIER = 'M' WHERE FILE_ID = '<FILE_ID>';
```

## Warehouse changes without admin (`PROVISION_WH`)

No MRF role holds `CREATE WAREHOUSE`. The four pools are created once by an admin in `01_admin_setup.sql` and owned by
`MRF_PLATFORM_ADMIN`; the owner of a warehouse can ALTER it, which is all resize / prewarm needs. The job role calls
`PROVISION_WH`, which calls the owner-rights `PROVISION_WAREHOUSE`. Warehouses are never created or dropped at runtime.

```sql
CALL PROVIDENCE_MRF_POC.MRF.PROVISION_WH('PREWARM', 'WH_MRF_M', NULL, 5, NULL);          -- payer publish day: 5 warm clusters
CALL PROVIDENCE_MRF_POC.MRF.PROVISION_WH('PREWARM', 'WH_MRF_M', NULL, 1, NULL);          -- back to on-demand
CALL PROVIDENCE_MRF_POC.MRF.PROVISION_WH('RESIZE',  'WH_MRF_L', 'XLARGE', 1, 5);          -- size + cluster range
```

Guardrails: action RESIZE or PREWARM only; warehouse must be one of `WH_MRF_XS`, `WH_MRF_M`, `WH_MRF_L`, `WH_MRF_CTL`;
size XSMALL..XLARGE; 1 <= min <= max <= 10 clusters; NULL inputs rejected. Every call is logged in `WH_PROVISION_LOG`
(platform-owned, read-only to the job role) and `WH_PROVISION_REQUESTS` (insert-only).

## Security model (re-verified 2026-11-24, run inside a task owned by MRF_JOB_ROLE)

| Test | Result |
|---|---|
| Direct `CREATE WAREHOUSE` | Denied |
| Direct ALTER of `WH_MRF_M` | Denied (no MODIFY) |
| Delete rows from `WH_PROVISION_LOG` | Denied |
| `PROVISION_WH` CREATE a warehouse | Rejected (create / drop not supported) |
| `PROVISION_WH` resize a non-pool warehouse | Rejected |
| `PROVISION_WH` resize to 2XL | Rejected by guardrail |
| `PROVISION_WH` prewarm `WH_MRF_M` to 3 and back to 1 | OK, caller's session warehouse preserved |
| `PROVISION_WH` resize `WH_MRF_L` within limits | OK |
| Resume / suspend pool WH | Allowed (OPERATE) |
| `PROVISION_WH` with NULL action / name / size / cluster counts | Rejected (guardrails are NULL-safe) |

Account-level rights: `MRF_JOB_ROLE` has `EXECUTE TASK`, `EXECUTE MANAGED TASK` only; `MRF_PLATFORM_ADMIN` has none.

**Testing tip:** `USE ROLE MRF_JOB_ROLE` in an interactive session can still carry your other roles' privileges.
Test by running the statements inside a task owned by `MRF_JOB_ROLE`, which is how production runs.

## Test results

End-to-end on the fixed workers, 2026-11-23 (22 real UHC November files, all DONE on first attempt):

| Tier | Files | gz size | Parse | Flatten | Rates loaded | Elapsed |
|---|---|---|---|---|---|---|
| XS | 20 | 122 MB total | 9.9 s avg | 10.8 s avg | 14.4 M | 70 s for all 20 |
| M | 1 | 132 MB | 73.8 s | 15.7 s | 9.5 M | 91 s |
| L | 1 | 531 MB | 298 s on `WH_MRF_M` | 15.8 s on `WH_MRF_L` | 39.5 M | ~5.3 min |

Earlier results:
- Tier escalation: 131 MB file forced onto XS with a 30 s timeout -> timed out on XS -> retried on M -> DONE.
- Scaling (Nov 18, 28 files): XS used 2 clusters for 20 files; M scaled 1 -> 6 clusters (one per file) and back;
  L resumed only for the flatten step (~75 s) and suspended.
- Cigna PathWell PPO (1.59 GB gz, ~34 GB JSON, single line): 138.3 M rates in 17.9 min (in-stream parser).
  DuckDB `read_json` could not load it (single object > ~4 GB `maximum_object_size`).
- Credits for the Nov 23 run: not yet available (warehouse metering lags by up to a few hours) -
  query `WAREHOUSE_METERING_HISTORY` for `WH_MRF_%` afterwards.

## Known issues / open items

1. **Cigna signed URL returns 403 AccessDenied** (since ~Nov 18, though `Expires` is 2036). Get a fresh URL from
   Cigna's table-of-contents file before re-testing tier L at Cigna scale.
2. **Spill-based promotion is inactive.** `GET_QUERY_OPERATOR_STATS` returns no data from inside the worker, so
   `SPILL_REMOTE_BYTES` stays NULL and `NEXT_RUN_TIER` only changes on escalation. The lookup is isolated and cannot
   fail a load. Alternative: read `BYTES_SPILLED_TO_REMOTE_STORAGE` from `ACCOUNT_USAGE.QUERY_HISTORY` in a nightly job
   (needs a role with ACCOUNT_USAGE access; ~45 min lag).
3. **Alert writes to a table, not email.** No notification integration exists in the POC account. Add one and call
   `SYSTEM$SEND_EMAIL` in the alert action.
4. **Credit cap covers the 4 pools only.** `RM_MRF_POOLS` (150 credits / month) is shared by all MRF warehouses;
   the serverless dispatcher task is not counted by warehouse resource monitors.
5. **Dispatcher polls every minute.** Fine during load windows; suspend it between batches, or switch to a
   stream-triggered task on `MRF_QUEUE` if continuous availability is needed.
6. **Not loaded today:** inline `provider_groups` on rates (kept as VARIANT), remote `provider_references.location`
   files, `bundled_codes`, `covered_services`. Add to `FLATTEN_MRF` as Providence's rules require.
