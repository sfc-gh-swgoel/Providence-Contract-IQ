# Providence Contract IQ - Payer Price Transparency (MRF) Ingestion on Snowflake

POC for ingesting payer Transparency-in-Coverage machine-readable files (MRFs) natively in Snowflake, in parallel,
without Databricks / ADF / ADLS / DuckDB and without SYSADMIN or ACCOUNTADMIN at runtime.

## Contents

| Path | What |
|---|---|
| `mrf_orchestration/01_admin_setup.sql` | One-time ACCOUNTADMIN setup: roles, service user, external access, 4 warehouse pools, resource monitor |
| `mrf_orchestration/02_objects.sql` | Tables, in-stream parser UDTF, worker / dispatcher, guarded resize/prewarm SP, views, task, alert |
| `mrf_orchestration/03_grants.sql` | Least-privilege grants and ownership |
| `mrf_orchestration/04_enqueue_test_batch.sql` | Sample batch of UHC files |
| `mrf_orchestration/RUNBOOK.md` | Operations, tuning, security model, test results, open items |
| `mrf_orchestration/MRF_PROCESS_FLOW.md` | Detailed flow diagrams (Mermaid) |
| `mrf_orchestration/MRF_SIMPLE_FLOW.md` | Simplified flow diagram (Mermaid) |
| `mrf_orchestration/share/*.html` | Self-contained HTML versions of the flows for sharing (diagrams pre-rendered to SVG) |

## Results (POC account)

- 27 real UHC files (2.56 GB gz) in 20.9 min, 324.2 M rates, peak 14 files in parallel, 4.8x vs serial, all first attempt.
- Cigna PathWell PPO (1.59 GB gz, ~34 GB JSON on one line): 138.3 M rates in 17.9 min with the in-stream parser;
  DuckDB `read_json` could not load it.

See `mrf_orchestration/RUNBOOK.md` for setup order and details.
