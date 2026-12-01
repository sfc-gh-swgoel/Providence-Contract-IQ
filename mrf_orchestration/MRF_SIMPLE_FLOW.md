# MRF Ingestion - Simplified Flow

```mermaid
flowchart LR
  UHC[UHC_MRF_File] -->|ENQUEUE_MRF| CFG[MRF_CONFIG_Lookup]
  CIGNA[Cigna_MRF_File] -->|ENQUEUE_MRF| CFG
  OTHER[Other_Payer_File] -->|ENQUEUE_MRF| CFG

  CFG -->|"Tier XS: under 50 MB"| PXS[Parse_on_WH_MRF_XS]
  CFG -->|"Tier M: 50-500 MB"| PM[Parse_on_WH_MRF_M]
  CFG -->|"Tier L: over 500 MB"| PL[Parse_on_WH_MRF_M]

  PXS -->|PARSE_MRF_FAST| RAW[RAW_ITEMS]
  PM -->|PARSE_MRF_FAST| RAW
  PL -->|PARSE_MRF_FAST| RAW

  RAW -->|"Flatten on WH_MRF_XS / M / L"| GR[Guardrails]
  GR -->|FLATTEN_MRF| TBL[RATES_PROVIDER_GROUPS_HEADER]
  TBL --> OUT[Providence_Rules_Output]
```

Guardrails: max parallel files per tier, size and cluster limits, credit monitor, retry one tier up (max 3 tries),
job role has no admin access.

## Detailed view

```mermaid
flowchart TD
  subgraph sgArrive ["1. Files arrive"]
    F1["UHC file"]
    F2["Cigna file"]
    F3["Other payer files"]
  end

  subgraph sgConfig ["2. Config table lookup: MRF_CONFIG"]
    SIZE["Check file size"]
    TIER{"Assign tier"}
  end

  subgraph sgParse ["3. Parse: stream and split into items"]
    P["Download, unzip, one row per item into RAW_ITEMS"]
  end

  subgraph sgAssign ["4. Flatten warehouse assigned from config"]
    WXS["Small: WH_MRF_XS"]
    WM["Medium: WH_MRF_M"]
    WL["Large: WH_MRF_L, XL"]
  end

  subgraph sgGuard ["5. Guardrails"]
    G1["Max parallel files per tier"]
    G2["Size and cluster limits, credit monitor"]
    G3["Timeout or failure: retry one tier up, max 3 tries"]
    G4["No admin role: job role cannot create or resize warehouses"]
  end

  subgraph sgWrite ["6. Write to tables"]
    T1[("RATES")]
    T2[("PROVIDER_GROUPS")]
    T3[("MRF_HEADER")]
    T4["Providence rules view"]
  end

  F1 --> SIZE
  F2 --> SIZE
  F3 --> SIZE
  SIZE --> TIER
  TIER -->|"under 50 MB"| P
  TIER -->|"50 to 500 MB"| P
  TIER -->|"over 500 MB"| P
  P --> WXS
  P --> WM
  P --> WL
  WXS --> G1
  WM --> G1
  WL --> G1
  G1 --> G2
  G2 --> G3
  G3 --> G4
  G4 --> T1
  G4 --> T2
  G4 --> T3
  T1 --> T4
  T2 --> T4
  T3 --> T4
```

| Step | What happens | Object |
|---|---|---|
| 1. Files arrive | Payer file URL is added to the queue | `ENQUEUE_MRF`, `MRF_QUEUE` |
| 2. Config lookup | Size is checked and matched to a tier; a file that needed a bigger tier last month keeps it | `MRF_CONFIG` |
| 3. Parse | File is streamed, unzipped and split into one row per JSON item - no chunk files | `PARSE_MRF_FAST`, `RAW_ITEMS` |
| 4. Flatten WH | Tier decides the warehouse: XS small, M medium, XL for large files | `WH_MRF_XS` / `WH_MRF_M` / `WH_MRF_L` |
| 5. Guardrails | Parallel limit per tier, size/cluster limits, credit monitor, retry one tier up, no admin access | `MRF_CONFIG`, `PROVISION_WH`, `RM_MRF_POOLS` |
| 6. Write | Rates, providers and header loaded; Providence rules applied on top | `FLATTEN_MRF`, `RATES_BY_PROVIDER_V` |

Note: in the running code the config lookup (step 2) happens when the file is queued, before parsing, so the parse
already runs on the right warehouse (tier L parses on Medium and only flattens on XL).
