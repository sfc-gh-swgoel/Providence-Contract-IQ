# MRF Price Transparency Ingestion on Snowflake - Process Flow

Account: `SFPSCOGS-AJAIN_AWS` (POC) | Database: `PROVIDENCE_MRF_POC.MRF` | Status as of 2026-11-23

Sections 1-6 describe what is **built and tested**. Section 7 is the **proposed** extension for multiple payer formats.

---

## 1. End-to-end flow

```mermaid
flowchart LR
  subgraph sgSources ["Payer websites"]
    UHC["UHC MRF .json.gz"]
    CIGNA["Cigna MRF .json.gz"]
    OTHER["Other payers"]
  end

  subgraph sgIntake ["Intake"]
    ENQ["ENQUEUE_MRF: HEAD request for size, assign tier XS/M/L"]
    Q[("MRF_QUEUE")]
  end

  subgraph sgOrch ["Orchestration: GA tasks, no task graph"]
    DISP["MRF_DISPATCH_TASK every 1 min, serverless"]
    WK["Worker tasks MRF_W_tier_nn on WH_MRF_CTL"]
  end

  subgraph sgCompute ["Warehouse pools: auto-resume, auto-suspend 60s"]
    XS["WH_MRF_XS: Std Medium, 8 files per cluster, 1-4 clusters"]
    M["WH_MRF_M: SPO Medium 16X, 1 file per cluster, 1-10 clusters"]
    L["WH_MRF_L: SPO XL 16X, 1 file per cluster, 1-3 clusters"]
  end

  subgraph sgTables ["Tables"]
    RAW[("RAW_ITEMS staging")]
    RATES[("RATES")]
    PG[("PROVIDER_GROUPS")]
    HDR[("MRF_HEADER")]
    V["RATES_BY_PROVIDER_V: Providence rules hook"]
  end

  UHC --> ENQ
  CIGNA --> ENQ
  OTHER --> ENQ
  ENQ --> Q
  DISP -->|"wake idle workers up to MAX_PARALLEL per tier"| WK
  Q --> WK
  WK -->|"parse step"| XS
  WK -->|"parse step"| M
  WK -->|"flatten step, tier L only"| L
  XS --> RAW
  M --> RAW
  RAW -->|"FLATTEN_MRF"| RATES
  RAW --> PG
  RAW --> HDR
  RATES --> V
  PG --> V
  HDR --> V
```

---

## 2. Per-file processing (inside one worker)

```mermaid
sequenceDiagram
  participant W as MRF_WORKER on WH_MRF_CTL
  participant Q as MRF_QUEUE
  participant P as PARSE_WH
  participant F as FLATTEN_WH
  participant S as Payer site

  W->>Q: Atomic claim of the largest NEW file in its tier, set lease
  W->>P: USE WAREHOUSE parse WH
  P->>S: HTTPS stream, follow redirects, Range-resume on drop
  S-->>P: gzip bytes
  Note over P: PARSE_MRF_FAST: gunzip multi-member, utf-8, find item boundaries
  P->>P: INSERT INTO RAW_ITEMS one row per header field, provider group, in_network item
  W->>Q: Renew lease, heartbeat
  W->>F: USE WAREHOUSE flatten WH
  Note over F: FLATTEN_MRF: set-based INSERT with LATERAL FLATTEN
  F->>F: Load MRF_HEADER, PROVIDER_GROUPS, RATES, delete file rows from RAW_ITEMS
  W->>Q: Mark DONE with parse sec, flatten sec, rows
  W->>Q: Claim next file, loop until tier queue empty
```

Notes
- The file is never cut into chunk files. It becomes one row per JSON item in `RAW_ITEMS`; the flatten is one set-based statement Snowflake distributes across the warehouse.
- Only items over 14 MB (16 MB VARIANT limit) are split, by `negotiated_rates`, with parent fields copied.
- Parsing is one stream per gzip file (cannot be split); a bigger warehouse speeds the flatten, not the parse.

---

## 3. Tier routing, retries and escalation

```mermaid
flowchart TD
  start["New file URL"] --> head["HEAD request: gz size"]
  head --> hist{"Same file key loaded before?"}
  hist -->|yes| histTier["Use max of size tier and last tier needed"]
  hist -->|no| sizeTier{"gz size"}
  sizeTier -->|"under 50 MB"| tXS["Tier XS"]
  sizeTier -->|"50 to 500 MB"| tM["Tier M"]
  sizeTier -->|"over 500 MB"| tL["Tier L: parse on M, flatten on XL"]
  sizeTier -->|unknown| tM
  histTier --> run
  tXS --> run["Worker processes file"]
  tM --> run
  tL --> run
  run --> ok{"Succeeded?"}
  ok -->|yes| done["DONE"]
  ok -->|"timeout, memory, cancel"| esc{"Attempts below 3?"}
  ok -->|"other error"| retry{"Attempts below 3?"}
  esc -->|yes| up["Re-queue one tier up"]
  esc -->|no| failed["FAILED, alert logs it"]
  retry -->|yes| same["Re-queue same tier"]
  retry -->|no| failed
  up --> run
  same --> run
  run -->|"worker died, lease expired"| reclaim["Dispatcher reclaims, re-queues one tier up"]
  reclaim --> run
```

Tested: 131 MB file forced onto XS with a 30 s timeout -> timed out on XS -> retried on M -> DONE.

---

## 4. How warehouses spin up (no admin at runtime)

```mermaid
flowchart LR
  idle["All pools SUSPENDED, 0 credits"] -->|"first file for a tier"| r1["That pool auto-resumes 1 cluster"]
  r1 -->|"more files than slots"| r2["Multi-cluster STANDARD adds clusters within seconds"]
  r2 -->|"MAX_PARALLEL reached"| cap["Dispatcher stops waking workers"]
  r2 -->|"queue drains"| r3["Extra clusters spin down"]
  r3 -->|"60s idle"| idle
  big["Tier L file reaches flatten step"] -->|"USE WAREHOUSE WH_MRF_L"| xl["XL resumes only for the flatten, then suspends"]
```

Observed (Nov 18, 28 files): XS used 2 clusters for 20 files; M scaled 1 -> 6 clusters and back; L ran ~75 s.

---

## 5. Roles and the guarded resize / prewarm path

```mermaid
flowchart TD
  AA["ACCOUNTADMIN: one-time setup only"] -->|"creates roles, EAI, 4 pool warehouses, resource monitor"| PA
  PA["MRF_PLATFORM_ADMIN: no account-level privileges"] -->|owns| POOLS["WH_MRF_XS, M, L, CTL"]
  PA -->|owns| PWS["PROVISION_WAREHOUSE, EXECUTE AS OWNER"]
  PA -->|owns| LOG[("WH_PROVISION_LOG")]
  JR["MRF_JOB_ROLE: EXECUTE TASK only"] -->|"USAGE, OPERATE"| POOLS
  JR -->|owns| TASKS["Dispatcher and 21 worker tasks"]
  JR -->|"calls"| PWH["PROVISION_WH, caller rights"]
  PWH --> PWS
  PWS -->|"guardrails pass"| ACT["Resize or prewarm one of the 4 pools"]
  PWS -->|"guardrails fail"| REJ["REJECTED and logged"]
  JR -.->|"direct CREATE or ALTER"| DENY["Denied"]
```

No MRF role holds `CREATE WAREHOUSE`; warehouses are never created or dropped at runtime. Guardrails: RESIZE or PREWARM
only; one of the 4 pools; size XSMALL..XLARGE; 1 <= clusters <= 10; NULL inputs rejected. 8/8 privilege tests passed
(2026-11-24) running inside a task owned by `MRF_JOB_ROLE`.

---

## 6. Test results

| Test | Result |
|---|---|
| E2E Nov 23: 20 XS files | 14.4 M rates, all 20 in 70 s |
| E2E Nov 23: 1 M file (132 MB) | 9.5 M rates, 91 s |
| E2E Nov 23: 1 L file (531 MB) | 39.5 M rates, parse 298 s on M, flatten 15.8 s on XL |
| Cigna PathWell (1.59 GB gz, ~34 GB JSON, single line) | 138.3 M rates in 17.9 min (Nov 16) |
| DuckDB `read_json` on the same Cigna file | Failed: single object over ~4 GB limit |
| Parallelism, 10 files | 153 s at 1 -> 32 s at 10 |

---

## 7. Proposed: multi-payer formats (not yet built)

Payers follow the CMS Transparency-in-Coverage schema but differ in how they use it. Parse and orchestration stay
the same; variation is handled by a per-source profile and pluggable flatten procedures.

```mermaid
flowchart LR
  url["New file from any payer"] --> prof{"MRF_SOURCE_PROFILE lookup: payer and file type"}
  prof --> parse["PARSE_MRF_FAST with configured arrays and compression"]
  parse --> raw[("RAW_ITEMS raw VARIANT")]
  raw --> route{"File type"}
  route -->|"in-network"| fin["FLATTEN_IN_NETWORK"]
  route -->|"allowed amounts"| fao["FLATTEN_ALLOWED_AMOUNTS"]
  route -->|"table of contents"| ftoc["Enqueue listed files"]
  fin --> inline{"Providers inline or remote?"}
  inline -->|"inline provider_groups"| expl["Explode inline groups"]
  inline -->|"remote location URLs"| fetch["Enqueue provider files"]
  inline -->|"references"| std["Standard join"]
  expl --> dq["Validation: counts, unmatched providers, required headers"]
  fetch --> dq
  std --> dq
  fao --> dq
  dq -->|pass| rules["Providence rules on standard tables"]
  dq -->|fail| flag["Flag file, do not mark DONE"]
```

| Variation | Status today |
|---|---|
| Multi-member gzip (UHC), single-line 34 GB file (Cigna), redirects | Handled |
| NPI as string (UHC) vs number (Cigna) | Stored as ARRAY; cast on explode |
| Inline `provider_groups` on rates | Kept as VARIANT, not exploded |
| Remote `provider_references.location` files | Not fetched |
| `bundled_codes`, `covered_services` | Dropped |
| Allowed-amounts / table-of-contents files | Not supported |
| `.zip` compression | Not supported |

Only UHC and Cigna have been tested; other payers' variations come from the CMS schema and need a sample file
each to confirm.
