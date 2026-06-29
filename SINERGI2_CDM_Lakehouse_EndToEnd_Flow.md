# SINERGI 2 – Common Data Model (CDM) Lakehouse Modernization
## Complete End-to-End Data Engineering Documentation (Azure Lakehouse)

**Client:** Leading US Pharmaceutical Company  
**Role:** Azure Data Engineer  
**Duration:** 05/2021 – Present  
**Architecture:** Medallion (Bronze → Silver → Gold) on Azure Lakehouse  
**Domain:** Global Pharmaceutical Sales & Market Intelligence Analytics  

---

## Table of Contents

1. [Executive Overview](#1-executive-overview)
2. [Project Background & Problem Statement](#2-project-background--problem-statement)
3. [Business Context & Objectives](#3-business-context--objectives)
4. [Scope & Assumptions](#4-scope--assumptions)
5. [Source Systems (Multi-Country Feeds)](#5-source-systems-multi-country-feeds)
6. [High-Level Architecture](#6-high-level-architecture)
7. [Layer-by-Layer Design Notes](#7-layer-by-layer-design-notes)
8. [End-to-End Process Flow (Step-by-Step)](#8-end-to-end-process-flow-step-by-step)
9. [Common Data Model (CDM) – Deep Dive](#9-common-data-model-cdm--deep-dive)
10. [Control, Audit & Metadata Framework](#10-control-audit--metadata-framework)
11. [Key Tables, Schemas & Naming Conventions](#11-key-tables-schemas--naming-conventions)
12. [Code Samples (ADF, PySpark, Spark SQL)](#12-code-samples-adf-pyspark-spark-sql)
13. [Data Quality & Reconciliation Framework](#13-data-quality--reconciliation-framework)
14. [Orchestration & Scheduling](#14-orchestration--scheduling)
15. [Performance Optimization](#15-performance-optimization)
16. [Security & Governance](#16-security--governance)
17. [CI/CD & Environment Strategy](#17-cicd--environment-strategy)
18. [Error Handling, Logging & Alerting](#18-error-handling-logging--alerting)
19. [Technology Stack](#19-technology-stack)
20. [Key Outcomes & Business Value](#20-key-outcomes--business-value)
21. [Troubleshooting & Operational Runbook](#21-troubleshooting--operational-runbook)
22. [Production Scenarios](#22-production-scenarios)
23. [Production Readiness Checklist](#23-production-readiness-checklist)
24. [SLA & SLO Definitions](#24-sla--slo-definitions)
25. [Incident Response Playbooks](#25-incident-response-playbooks)
26. [Capacity Planning Notes](#26-capacity-planning-notes)
27. [Cost Optimization in Production](#27-cost-optimization-in-production)
28. [Real-World Interview Talking Points](#28-real-world-interview-talking-points)
29. [Glossary](#29-glossary)

---

## 1. Executive Overview

**SINERGI 2** is a cloud-native Azure Lakehouse modernization initiative for a global pharmaceutical organization. The program replaces legacy on-premises ETL (SSIS and stored procedures) with a scalable **Medallion architecture** (Bronze → Silver → Gold) built on **Azure Data Lake Storage Gen2**, **Delta Lake**, **Azure Data Factory**, and **Azure Databricks**. Its central purpose is to ingest heterogeneous **country-level market and sales data**—including internal affiliate submissions and third-party vendor feeds (IQVIA-style market intelligence)—and harmonize them into a governed **Common Data Model (CDM)** suitable for enterprise reporting, market share analysis, and territory performance management.

At peak processing volumes exceeding **50 million records per cycle**, the platform must complete within strict nightly SLAs while maintaining full auditability and automated reconciliation against source control totals. The legacy environment required **18+ hours** end-to-end and frequently missed deadlines; the modernized Lakehouse reduced typical runtime to approximately **six hours** (~70% improvement) through incremental loading, parallel country processing, Delta MERGE upserts, and targeted performance tuning (partitioning, broadcast joins, OPTIMIZE/ZORDER).

The **CDM** is the semantic backbone of SINERGI 2. Rather than building country-specific transformation pipelines, the engineering team implemented a **metadata-driven PySpark framework** that maps each source's columns and business rules into canonical CDM entities via configuration tables (`ctl_mapping`, `ctl_source_config`). New countries or data providers onboard primarily by inserting configuration rows and validating Bronze landing—not by authoring bespoke pipeline code. **SCD Type 2** slowly changing dimensions preserve historical truth when customers change territories, products are reclassified, or market definitions evolve.

An **Azure SQL Database control plane** stores watermarks, batch audit records, reconciliation outcomes, and SLA metrics. Operators and engineers trace any Gold fact row back to its originating batch through a consistent **`batch_id`** propagated across layers. **Data quality gates** quarantine invalid rows rather than silently dropping them, and reconciliation failures can block Gold promotion to protect Power BI consumers from untrusted figures.

This document serves as a **production-grade reference** for architects, data engineers, operators, and technical stakeholders. It explains business context, end-to-end data flows (with diagrams), layer semantics, CDM entity design, pipeline behavior, security and governance controls, CI/CD promotion across Dev → QA → Prod, and operational troubleshooting procedures.

---

## 2. Project Background & Problem Statement

The client is a **global pharmaceutical company** that sells products across many countries. Each country (or affiliate) maintained its **own sales reporting system** with **different schemas, formats, currencies, languages, and business rules**. Market sales data (prescriptions, units sold, value, distributor/wholesaler data, etc.) arrived from **third-party data vendors (e.g., IQVIA-style feeds)** and internal systems in inconsistent structures.

Pharmaceutical market intelligence demands precision: a single mis-mapped product code or currency conversion error can distort market share calculations with regulatory and commercial consequences. Yet the pre-modernization landscape lacked a governed canonical model—each affiliate interpreted "sales," "units," and "period" differently, and legacy ETL embedded country logic in unmaintainable SSIS packages and SQL procedures.

### Pain Points (Before)

**Legacy ETL** (SSIS / on-prem stored procedures) was slow, brittle, and hard to scale as new countries and products entered the portfolio. **No single source of truth** meant leadership received conflicting numbers from different reporting chains. **Long processing windows**—often **18+ hours**—caused missed SLAs and delayed decision-making for sales leadership and finance.

**High onboarding cost** made adding a new country or vendor feed a multi-week development effort. **Limited historical tracking** meant dimension changes (e.g., a customer moving territory) overwrote prior values, breaking trend analysis and audit trails. **Poor data quality visibility** pushed failure discovery to business users viewing dashboards rather than engineers detecting issues at pipeline gates.

### Goal (After)

Build a **modern, scalable, governed Azure Lakehouse** that ingests heterogeneous country feeds, harmonizes them into a **Common Data Model (CDM)**, tracks history with **SCD Type 2**, and delivers **analytics-ready** Gold datasets to Power BI — all within a fraction of the original processing time.

```mermaid
flowchart LR
    subgraph Legacy["Legacy State"]
        SSIS[SSIS / On-Prem SQL]
        SILO[Country Silos]
        SSIS --> SILO --> SLOW[18+ Hour Runs]
    end

    subgraph Modern["SINERGI 2 Lakehouse"]
        ADF[ADF Ingestion]
        CDM[CDM Silver Layer]
        GOLD[Gold Star Schema]
        ADF --> CDM --> GOLD --> PBI[Power BI]
    end
```

---

## 3. Business Context & Objectives

Pharmaceutical commercial analytics spans **internal sales performance** (syndicated and direct sales from affiliates), **external market intelligence** (prescription volumes, market size, competitor share from vendors), and **geographic/territory alignment** for field force effectiveness. Country affiliates submit sales in local currency with local product identifiers; vendor feeds use proprietary coding schemes requiring mapping to a global product hierarchy.

Executive stakeholders require consistent **USD-normalized** metrics, uniform **period definitions** (calendar month vs fiscal month handling), and auditable lineage from dashboard figures back to source files. Field teams need accurate **territory assignments** over time—when a healthcare provider changes region, historical sales must remain attributed correctly for incentive calculations and trend reporting.

### Project Objectives

| # | Objective | Success Metric |
|---|---|---|
| O1 | Modernize legacy ETL into a cloud-native Lakehouse | Decommission legacy SSIS jobs; all loads on Azure |
| O2 | Ingest multi-country market sales data reliably | 50M+ records/run processed with 100% audit coverage |
| O3 | Standardize heterogeneous schemas via a CDM | New source onboarding reduced from weeks → days |
| O4 | Maintain full historical tracking of dimensions | SCD Type 2 on customer, product, sales dimensions |
| O5 | Improve performance and meet SLAs | Reduce processing time from 18h → ~6h (≈70%) |
| O6 | Guarantee data accuracy and trust | Automated reconciliation (source vs target) per run |
| O7 | Provide operational observability | Centralized control/audit tables + SLA metrics |
| O8 | Enable reliable, repeatable releases | CI/CD across Dev → QA → Prod via Azure DevOps |
| O9 | Deliver self-service analytics | Curated Gold star schema feeding Power BI |

### Design Principles

**Metadata-driven, not hard-coded:** behavior (sources, load type, mappings) is driven by config tables so new sources need *configuration*, not *code*. **Idempotency:** every layer can be safely re-run without producing duplicates (MERGE-based upserts + batch IDs). **Separation of concerns:** Bronze = raw fidelity, Silver = conformed quality, Gold = business-ready semantics.

**Fail loud, fail early:** data quality gates stop bad data from propagating downstream. **Everything is auditable:** every batch is traceable end-to-end via a `batch_id`.

```mermaid
mindmap
  root((SINERGI 2 CDM))
    Global Harmonization
      CDM canonical schema
      Multi-country mappings
    Performance
      50M+ records/run
      18h to 6h runtime
    Trust
      Reconciliation
      SCD2 history
      Quarantine rejects
    Operations
      ctl_batch_audit
      SLA monitoring
      CI/CD releases
```

---

## 4. Scope & Assumptions

### In Scope

Ingestion of country-specific market and sales data (full and incremental loads); Bronze/Silver/Gold modeling; CDM harmonization; SCD Type 2 dimensions; data quality, reconciliation, audit, and SLA monitoring; Power BI–ready Gold datasets; CI/CD automation for ADF and Databricks assets.

### Out of Scope (handled by other teams)

**Power BI report authoring** is owned by the BI/reporting team. **Source system maintenance** is owned by country IT and vendor relationship managers. **Master Data Management (MDM)** as system-of-record for product and customer golden records—SINERGI 2 consumes MDM references for enrichment but does not replace MDM processes.

### Assumptions

Sources expose an extract API, database access, or push files to a landing zone (SFTP/ADLS). Each source provides a reliable **change indicator** (timestamp or incrementing key) for incremental loads. Reference/master data (product master, customer master, territory reference, FX rates) is available for enrichment. Network paths, service principals, and Key Vault secrets are provisioned per environment before deployment.

Production reality often diverges from these assumptions in predictable ways. Affiliates in certain regions submit files days after the nominal calendar close; vendor syndicated feeds arrive on vendor schedules, not corporate SLAs. The platform therefore treats **timeliness as a measured dimension** rather than a hard gate for all sources—internal affiliate sales may block Gold on delay, while market intelligence feeds may publish partial Gold with explicit "data as of" flags in audit metadata. Regulatory contexts (GxP-adjacent reporting, SOX controls on financial figures) require immutable Bronze retention and documented replay procedures whenever assumptions are overridden by steward-approved exceptions.

---

## 5. Source Systems (Multi-Country Feeds)

SINERGI 2 integrates **affiliate-submitted sales files**, **relational extracts**, **API-based submissions**, and **third-party market data vendor feeds**. Each source differs in schema, currency, language, and refresh cadence—necessitating the CDM mapping layer.

| Source Category | Examples | Format / Protocol | Load Type | Notes |
|---|---|---|---|---|
| **Country Affiliate SQL** | In-country sales DB | Azure SQL / SQL Server | Incremental | Watermark on `modified_date` |
| **Flat File Submissions** | Monthly sales CSV/TXT | SFTP → ADLS landing | Full or Incremental | Delimiter and encoding vary by country |
| **REST/API Extracts** | Vendor or affiliate APIs | JSON / XML | Incremental | Pagination and rate limits |
| **Third-Party Market Data** | IQVIA-style syndicated feeds | Vendor-delivered files | Full + Incremental | Strict schema contracts; versioned layouts |
| **Reference / Master** | Product, customer, territory | MDM export / SQL | Periodic full | Drives enrichment and SCD2 sources |

Country codes (ISO-style) partition data throughout Bronze, Silver, and Gold for parallel processing and access control. Vendor feeds may arrive in **local language column headers** requiring mapping entries with `transform_expr` for parsing and translation of coded values.

```mermaid
flowchart TB
    subgraph Sources["Multi-Country Source Systems"]
        CA[Country A — SQL DB]
        CB[Country B — SFTP Files]
        CC[Country C — REST API]
        VND[Vendor Market Feeds]
        MDM[Product / Territory Master]
    end

    subgraph Landing["Landing & Ingestion"]
        LZ[ADLS Landing Zone]
        ADF[Azure Data Factory<br/>Metadata-driven Copy]
    end

    subgraph Bronze["Bronze Delta"]
        BRZ[Raw by country / source / load_date]
    end

    CA --> ADF
    CB --> LZ --> ADF
    CC --> ADF
    VND --> LZ --> ADF
    ADF --> BRZ
    MDM --> BRZ
```

### Source Onboarding Workflow

1. Register source in `ctl_source_config` with country, load type, watermark column, schedule, Bronze path.
2. Define ADF linked service and dataset (or landing trigger for files).
3. Populate `ctl_mapping` rows: source columns → CDM columns with transforms.
4. Establish reconciliation baselines (expected counts/values from affiliate or vendor control reports).
5. Execute Dev smoke test → QA validation run → Prod cutover with parallel run vs legacy (where applicable).

---

## 6. High-Level Architecture

SINERGI 2 follows a classic **Lakehouse reference architecture**: ADF for orchestrated ingestion, ADLS Gen2 + Delta for storage, Databricks for transform compute, Azure SQL for control/metadata, Power BI for consumption, and Azure DevOps for CI/CD.

```text
                          ┌─────────────────────────────────────────────────────────────┐
                          │                  SOURCE SYSTEMS (Multi-Country)              │
                          │   Country A SQL | Country B Files | Country C APIs | SFTP     │
                          │            Market & Pharmaceutical Sales Data                 │
                          └───────────────────────────────┬─────────────────────────────┘
                                                          │  (Incremental + Full Load)
                                                          ▼
                          ┌─────────────────────────────────────────────────────────────┐
                          │              AZURE DATA FACTORY (Ingestion/Orchestration)     │
                          │   Linked Services | Datasets | Copy Activity | Mapping        │
                          │   Watermark-based Incremental Extraction | Parameterized      │
                          └───────────────────────────────┬─────────────────────────────┘
                                                          │
                                                          ▼
   ┌──────────────────────────────────────────────────────────────────────────────────────────────┐
   │                                ADLS Gen2 + DELTA LAKE (Lakehouse)                              │
   │                                                                                                │
   │   ┌───────────────┐         ┌───────────────┐         ┌───────────────┐                       │
   │   │  BRONZE LAYER │  ──────▶ │  SILVER LAYER │  ──────▶ │   GOLD LAYER  │                       │
   │   │  Raw Ingest   │         │  Cleansed +   │         │  Curated      │                       │
   │   │  (as-is)      │         │  Conformed    │         │  Fact & Dim   │                       │
   │   │               │         │  (CDM)        │         │  (SCD2)       │                       │
   │   └───────────────┘         └───────────────┘         └───────────────┘                       │
   │           ▲                         ▲                         ▲                                │
   │           └─────────────── AZURE DATABRICKS (PySpark / Spark SQL) ──────────────┘              │
   └──────────────────────────────────────────────┬───────────────────────────────────────────────┘
                                                  │
                          ┌───────────────────────┼────────────────────────┐
                          ▼                       ▼                        ▼
              ┌───────────────────┐   ┌──────────────────────┐   ┌────────────────────┐
              │  AZURE SQL DB     │   │   POWER BI / Analytics│   │  Data Quality &    │
              │  Control & Audit  │   │   Reporting Layer     │   │  Reconciliation    │
              │  (Metadata, SLA)  │   │                       │   │  Frameworks        │
              └───────────────────┘   └──────────────────────┘   └────────────────────┘

        CI/CD: Azure DevOps + Git  →  Dev → QA → Prod   |   Orchestration: ADF + Databricks Workflows
```

```mermaid
flowchart TB
    subgraph Ingest["Ingestion Layer"]
        ADF[Azure Data Factory]
    end

    subgraph Lakehouse["ADLS Gen2 + Delta Medallion"]
        B[Bronze — Raw country feeds]
        S[Silver — CDM conformed]
        G[Gold — Star schema + SCD2]
        B --> S --> G
    end

    subgraph Compute["Azure Databricks"]
        FW[Config-driven PySpark Framework]
        DQ[DQ + Reconciliation Jobs]
    end

    subgraph Control["Azure SQL Control Plane"]
        CFG[ctl_source_config]
        MAP[ctl_mapping]
        AUD[ctl_batch_audit]
        REC[ctl_reconciliation]
    end

    subgraph Consume["Consumption"]
        PBI[Power BI Dashboards]
    end

    ADF --> B
    B --> FW --> S
    S --> FW --> G
    FW --> DQ --> REC
    ADF --> CFG
    FW --> AUD
    G --> PBI
```

### Architecture Notes

**ADF = orchestration + ingestion** — intentionally kept **thin**; heavy transformation lives in Databricks for scalability and testability. **ADLS Gen2 + Delta** provides ACID transactions, time travel, schema enforcement, and efficient MERGE upserts. **Azure SQL DB = control plane** for metadata, watermarks, audit, SLA, and reconciliation—small, transactional, easy for operations to query. **Power BI** consumes Gold through Import or DirectQuery modes depending on dataset size and refresh windows.

---

## 7. Layer-by-Layer Design Notes

### Bronze Layer (Raw / Landing)

Bronze preserves source data **exactly as received**, forming an immutable history of what arrived from each affiliate or vendor. Only technical audit columns are appended; no business rules filter rows at this stage (except catastrophic file corruption handled at ingest validation).

**Format:** Delta (or Parquet converted to Delta on first Silver pass) in ADLS Gen2. **Partitioning:** `source_system / country_code / load_date`. **Audit columns:** `_ingest_timestamp`, `_source_file`, `_batch_id`, `_source_system`, `_country_code`. Bronze enables **replay** when CDM mappings change without re-requesting vendor files.

### Silver Layer (Cleansed / Conformed / CDM)

Silver produces **clean, standardized, deduplicated** data conformed to the **CDM**. Operations include schema mapping, type casting, trimming, null handling, currency/unit standardization (including **USD conversion** via FX tables), deduplication on business keys, enrichment joins to product/customer/territory masters, and country-agnostic business validations.

**Write pattern:** **MERGE (upsert)** keyed on business keys for idempotency. **Partitioning:** `country_code` and/or `period` (year-month) for prune-friendly queries. Rejected rows land in `*_rejected` tables with coded reasons.

### Gold Layer (Curated / Presentation)

Gold exposes a **Kimball-style star schema** optimized for analytics: facts such as `fact_sales` and `fact_market`; dimensions such as `dim_customer`, `dim_product`, `dim_territory`, and `dim_date`. **SCD Type 2** tracks historical changes on customer territory, product classification, and related attributes using `surrogate_key`, `business_key`, `effective_date`, `end_date`, `is_current`, and `hash_diff`.

**Optimization:** periodic `OPTIMIZE` + `ZORDER` on `product_key`, `territory_key`, `period_month`; partition large facts by period.

> **Mental model:** *Bronze answers "what arrived?", Silver answers "what is true and clean?", Gold answers "what does the business want to see?"*

```mermaid
flowchart LR
    subgraph Bronze["Bronze"]
        R1[Raw Country A sales]
        R2[Raw Vendor market feed]
    end
    subgraph Silver["Silver CDM"]
        C1[cdm_sales]
        C2[cdm_market]
    end
    subgraph Gold["Gold Analytics"]
        FS[fact_sales]
        FM[fact_market]
        DP[dim_product SCD2]
        DT[dim_territory SCD2]
    end
    R1 --> C1 --> FS
    R2 --> C2 --> FM
    C1 --> DP
    C1 --> DT
```

---

## 8. End-to-End Process Flow (Step-by-Step)

### Step 1 — Source Onboarding & Configuration

Each country source is registered as **configuration**, not code. Teams identify source systems (Azure SQL, flat files, SFTP, APIs), register metadata in **Azure SQL control tables** (source name, country, load type, watermark column, schedule, Bronze target path, active flag), and configure ADF linked services and datasets.

Onboarding a new country becomes a row insert plus mapping configuration—dramatically reducing effort (Objective O3). Validation includes sample file/schema review, mapping walkthrough with country data steward, and reconciliation tolerance agreement.

### Step 2 — Ingestion into Bronze Layer (Azure Data Factory)

A **metadata-driven ADF pipeline** reads active sources from control tables, determines **full vs incremental** load via `LoadType`, fetches **last watermark** for incremental extracts (`WHERE modified_date > @lastWatermark`), and uses **Copy Activity** to land raw data as-is into Bronze Delta/Parquet.

Each run writes **`batch_id`, row counts, start/end time, status** to audit tables. **Volume:** **50M+ records** processed across global datasets per cycle. `ForEach` parallelism accelerates country loads with concurrency caps to protect source systems.

```text
ADF Pipeline (Parametrized, Metadata-Driven)
 ├── Lookup: Get active source config + last watermark
 ├── ForEach (parallel): Loop over country sources
 │     ├── Get watermark (Lookup)
 │     ├── Copy Activity: Source → Bronze (ADLS Gen2 Delta)
 │     ├── Stored Proc: Update audit (rows, batchId, status, duration)
 │     └── Set Variable: New watermark (max modified_date in batch)
 └── Execute Databricks Notebook/Job (Bronze → Silver)
```

```mermaid
sequenceDiagram
    participant SRC as Country Source
    participant ADF as Azure Data Factory
    participant CTL as Azure SQL Control
    participant ADLS as Bronze Delta
    participant DBX as Databricks

    ADF->>CTL: Lookup sources + watermarks
    loop ForEach country (parallel)
        ADF->>SRC: Incremental extract
        SRC-->>ADF: Rows / files
        ADF->>ADLS: Copy raw to Bronze
        ADF->>CTL: Log batch audit
        ADF->>CTL: Advance watermark on success
    end
    ADF->>DBX: Trigger Silver transform job
```

On failure, watermark is **NOT advanced**; next run re-pulls the same window safely thanks to downstream MERGE idempotency.

### Step 3 — Transformation to Silver Layer (Databricks / PySpark)

A **reusable, config-driven PySpark framework** applies standardized logic uniformly across every country:

- **Schema standardization** → map heterogeneous columns to **CDM** via mapping config.
- **Data cleansing** → null handling, trimming, type casting, date/number/currency standardization.
- **Deduplication** → keep latest row per business key by `modified_date`.
- **Enrichment** → join product, customer, territory masters; derive USD amounts.
- **Business rules** → unit conversions, valid period ranges, market definition rules.
- **MERGE** clean rows into Silver Delta; quarantine rejects.

The same notebook handles **all countries**—differences live entirely in **config** (DRY principle).

### Step 4 — Common Data Model (CDM) Harmonization

The centralized CDM harmonizes country schemas into one standardized model—canonical names, types, code values, units, currency. Mapping configuration enables **low-code onboarding**. Code/reference values map local product codes to global `product_key`. See [Section 9](#9-common-data-model-cdm--deep-dive).

### Step 5 — Curation into Gold Layer + SCD Type 2 (Delta Lake)

Gold jobs build fact and dimension tables and implement **SCD Type 2** via Delta MERGE for customer, product, and territory changes. `hash_diff` detects attribute changes cheaply; `is_current = true` filters provide point-in-time snapshots for BI.

```text
SCD Type 2 (Delta MERGE)
 ├── Compute hash_diff over tracked attributes
 ├── Match on business key where is_current = true
 ├── If hash_diff changed → close old (is_current=false, end_date=now-1)
 ├── Insert new version (is_current=true, effective_date=now, end_date=9999-12-31)
 └── If business key not present → insert fresh record
```

### Step 6 — Incremental Loading Strategy

**Watermark-based extraction** pulls only new/changed records. **Delta MERGE** upserts idempotently in Silver and Gold. Benefits: less data movement, shorter runtimes, lower cost, safe re-runs.

### Step 7 — Data Validation & Reconciliation

Frameworks verify **completeness** (row counts source vs target per country/period), **accuracy** (SUM(sales_value) within tolerance), **consistency** (FK integrity, unique business keys), and **validity** (no negative units, valid currency codes). Results log to Azure SQL and drive alerting.

### Step 8 — Monitoring, Audit & SLA Tracking

Operational framework captures ADF runs, Databricks job metadata, row counts, batch IDs, errors, and SLA duration vs threshold in **Azure SQL** for observability and root-cause analysis.

### Step 9 — Consumption Layer

Gold serves **Power BI** dashboards: sales performance, market share, territory analysis, and advanced analytics/science use cases.

### Step 10 — CI/CD & Deployment

**Azure DevOps + Git** promote **ADF ARM templates** and **Databricks notebooks/jobs** across **Dev → QA → Prod** with environment-specific parameters injected at deploy time.

```mermaid
flowchart TB
    S1[Onboard Config] --> S2[ADF → Bronze]
    S2 --> S3[Databricks → Silver CDM]
    S3 --> S4[CDM Harmonization]
    S4 --> S5[Gold + SCD2]
    S5 --> S6[Incremental MERGE]
    S6 --> S7[DQ & Reconciliation]
    S7 --> S8[Audit & SLA]
    S8 --> S9[Power BI Refresh]
```

---

## 9. Common Data Model (CDM) – Deep Dive

### Why a CDM?

Each country sends the "same" concept differently. Without a CDM, global dashboards re-implement mapping logic per report, guaranteeing drift. The CDM defines **one canonical schema**; mappings translate each source into it.

| Concept | Country A | Country B | Country C | CDM (Target) |
|---|---|---|---|---|
| Product ID | `prod_cd` | `MaterialNo` | `article` | `product_key` |
| Sales value | `val_lc` (local) | `NetSales` | `montant` | `sales_value_usd` |
| Units | `qty` | `Units` | `quantite` | `units` |
| Period | `yyyymm` | `Period` | `mois` | `period_month` |
| Currency | implicit | `Curr` | `devise` | `currency_code` |

### CDM Core Entities (Illustrative)

| Entity | Grain | Key Business Keys | Description |
|---|---|---|---|
| **cdm_sales** | Sale line / transaction | `country_code`, `product_key`, `customer_key`, `period_month` | Internal affiliate sales |
| **cdm_market** | Market measure | `country_code`, `product_key`, `period_month`, `data_provider` | Syndicated market volumes/values |
| **cdm_customer** | Customer / HCP / account | `customer_business_key`, `country_code` | Enriched customer attributes |
| **cdm_product** | Product | `product_business_key` | Linked to global product hierarchy |
| **cdm_territory** | Territory | `territory_business_key`, `country_code` | Sales force geography |

Derived fields such as **`sales_value_usd`** use `transform_expr` referencing FX rate tables (e.g., `sales_value_local * fx_rate`). Period fields normalize to **`period_month`** (YYYY-MM) regardless of source format.

### Mapping Configuration (stored in control DB)

| Column | Description |
|---|---|
| `source_system` | Which source this mapping applies to |
| `source_column` | Original column name |
| `cdm_column` | Target canonical column |
| `data_type` | Target type (e.g., decimal(18,2)) |
| `transform_expr` | Optional Spark SQL expression (e.g., `value_lc * fx_rate`) |
| `is_business_key` | Flag for dedup/merge keys |
| `is_tracked_scd2` | Whether changes trigger SCD2 versioning |

### CDM Benefits

**Consistency** — analytics use the same definitions everywhere. **Onboarding speed** — a new country = new mapping rows, not new pipelines. **Maintainability** — one transformation engine, many configurations. **Governance** — canonical definitions are documented and enforced in control tables and catalog entries.

```mermaid
erDiagram
    cdm_product ||--o{ cdm_sales : product_key
    cdm_customer ||--o{ cdm_sales : customer_key
    cdm_territory ||--o{ cdm_sales : territory_key
    cdm_product ||--o{ cdm_market : product_key
    cdm_sales {
        string country_code
        string product_key
        decimal sales_value_usd
        string period_month
    }
    cdm_market {
        string data_provider
        decimal market_units
        string period_month
    }
```

---

## 10. Control, Audit & Metadata Framework

The control plane is the operational backbone. **`batch_id`** flows through every layer enabling horizontal traceability from Gold metrics to Bronze files and ADF run IDs.

### `ctl_source_config` — what to load and how

```sql
CREATE TABLE ctl_source_config (
    source_id        INT IDENTITY PRIMARY KEY,
    source_system    VARCHAR(100),
    country_code     VARCHAR(10),
    load_type        VARCHAR(20),        -- 'FULL' | 'INCREMENTAL'
    watermark_column VARCHAR(100),
    last_watermark   DATETIME2,
    target_path      VARCHAR(400),
    schedule_cron    VARCHAR(50),
    is_active        BIT
);
```

### `ctl_batch_audit` — one row per batch run

```sql
CREATE TABLE ctl_batch_audit (
    batch_id         BIGINT IDENTITY PRIMARY KEY,
    source_id        INT,
    layer            VARCHAR(20),        -- BRONZE | SILVER | GOLD
    rows_read        BIGINT,
    rows_inserted    BIGINT,
    rows_updated     BIGINT,
    rows_rejected    BIGINT,
    status           VARCHAR(20),        -- SUCCESS | FAILED | RUNNING
    start_time       DATETIME2,
    end_time         DATETIME2,
    error_message    VARCHAR(MAX)
);
```

### `ctl_reconciliation` — source vs target checks

```sql
CREATE TABLE ctl_reconciliation (
    recon_id         BIGINT IDENTITY PRIMARY KEY,
    batch_id         BIGINT,
    check_name       VARCHAR(200),
    source_value     DECIMAL(20,2),
    target_value     DECIMAL(20,2),
    variance         DECIMAL(20,2),
    tolerance        DECIMAL(20,2),
    result           VARCHAR(10),        -- PASS | FAIL
    checked_at       DATETIME2
);
```

Additional tables typically include **`ctl_mapping`**, **`ctl_dq_rules`**, **`ctl_fx_rates`**, and **`ctl_sla`**. Stored procedures update watermarks atomically with audit status to prevent partial commit inconsistencies.

```mermaid
flowchart LR
    ADF[ADF Pipeline Run] --> BA[ctl_batch_audit]
    BA --> REC[ctl_reconciliation]
    CFG[ctl_source_config] --> ADF
    MAP[ctl_mapping] --> DBX[Databricks Transform]
    DBX --> BA
```

---

## 11. Key Tables, Schemas & Naming Conventions

### ADLS Folder Layout (Illustrative)

```text
abfss://sinergi2@{storage}.dfs.core.windows.net/
├── bronze/
│   ├── country_a/market_sales/load_date=YYYY-MM-DD/
│   ├── country_b/market_sales/load_date=YYYY-MM-DD/
│   └── vendor_iqvia/market/load_date=YYYY-MM-DD/
├── silver/
│   ├── cdm_sales/
│   ├── cdm_market/
│   └── cdm_customer/
├── gold/
│   ├── fact_sales/
│   ├── fact_market/
│   ├── dim_product/
│   └── dim_territory/
└── quarantine/
    └── silver_rejected/cdm_sales/
```

### Naming Conventions

| Object | Convention | Example |
|---|---|---|
| Bronze tables | `bronze_{country}_{entity}` | `bronze_country_a_market_sales` |
| Silver CDM tables | `cdm_{entity}` | `cdm_sales` |
| Gold facts | `fact_{subject}` | `fact_market` |
| Gold dimensions | `dim_{entity}` | `dim_territory` |
| Control tables | `ctl_{purpose}` | `ctl_mapping` |
| Audit columns | Leading underscore | `_batch_id`, `_country_code` |

### Gold Schema Highlights

**`fact_sales`:** measures include `sales_value_usd`, `units`, `discount_amount`; keys include `product_key`, `customer_key`, `territory_key`, `date_key`, `country_code`.

**`fact_market`:** measures include `market_units`, `market_value_usd`; keys include `product_key`, `period_month`, `data_provider`.

**SCD2 dimensions** include standard columns: `surrogate_key`, `business_key`, `effective_date`, `end_date`, `is_current`, `hash_diff`.

---

## 12. Code Samples (ADF, PySpark, Spark SQL)

### 12.1 Incremental Extract Query (parameterized in ADF Copy)

```sql
SELECT *
FROM dbo.market_sales
WHERE modified_date > '@{activity('GetWatermark').output.firstRow.last_watermark}'
  AND modified_date <= '@{pipeline().TriggerTime}';
```

### 12.2 PySpark — Config-Driven Bronze → Silver (CDM mapping)

```python
from pyspark.sql import functions as F
from delta.tables import DeltaTable

def build_silver(spark, source_system, batch_id):
    mapping = (spark.read.format("jdbc").options(**jdbc_opts)
               .option("dbtable", "ctl_mapping").load()
               .filter(F.col("source_system") == source_system)
               .collect())

    bronze = (spark.read.format("delta").load(bronze_path)
              .filter(F.col("_batch_id") == batch_id))

    select_exprs = []
    for m in mapping:
        expr = m["transform_expr"] if m["transform_expr"] else m["source_column"]
        select_exprs.append(F.expr(expr).cast(m["data_type"]).alias(m["cdm_column"]))
    df = bronze.select(*select_exprs)

    df = (df
          .withColumn("currency_code", F.upper(F.trim("currency_code")))
          .withColumn("sales_value_usd", F.col("sales_value_local") * F.col("fx_rate"))
          .na.fill({"units": 0}))

    bkeys = [m["cdm_column"] for m in mapping if m["is_business_key"]]
    w = Window.partitionBy(*bkeys).orderBy(F.col("modified_date").desc())
    df = df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

    tgt = DeltaTable.forPath(spark, silver_path)
    cond = " AND ".join([f"t.{k} = s.{k}" for k in bkeys])
    (tgt.alias("t").merge(df.alias("s"), cond)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())
```

### 12.3 PySpark — SCD Type 2 (Gold dimension)

```python
from pyspark.sql import functions as F
from delta.tables import DeltaTable

def scd2_merge(spark, src_df, dim_path, business_key, tracked_cols):
    src = src_df.withColumn("hash_diff", F.sha2(F.concat_ws("||", *tracked_cols), 256))
    dim = DeltaTable.forPath(spark, dim_path)

    updates = (src.alias("s")
        .join(dim.toDF().alias("t").filter("is_current = true"),
              F.col(f"s.{business_key}") == F.col(f"t.{business_key}"), "left")
        .filter("t.hash_diff IS NULL OR s.hash_diff <> t.hash_diff"))

    (dim.alias("t").merge(
        updates.alias("s"), f"t.{business_key} = s.{business_key} AND t.is_current = true")
        .whenMatchedUpdate(condition="t.hash_diff <> s.hash_diff",
            set={"is_current": "false", "end_date": F.current_date()})
        .execute())

    new_versions = (updates.select("s.*")
        .withColumn("is_current", F.lit(True))
        .withColumn("effective_date", F.current_date())
        .withColumn("end_date", F.lit("9999-12-31").cast("date")))
    new_versions.write.format("delta").mode("append").save(dim_path)
```

### 12.4 Spark SQL — Reconciliation Check

```sql
WITH src AS (
  SELECT country_code, COUNT(*) AS cnt, SUM(sales_value_usd) AS val
  FROM bronze_market_sales WHERE _batch_id = ${batch_id} GROUP BY country_code
),
tgt AS (
  SELECT country_code, COUNT(*) AS cnt, SUM(sales_value_usd) AS val
  FROM silver_market_sales WHERE _batch_id = ${batch_id} GROUP BY country_code
)
SELECT s.country_code,
       s.cnt AS src_cnt, t.cnt AS tgt_cnt,
       s.val AS src_val, t.val AS tgt_val,
       CASE WHEN s.cnt = t.cnt AND ABS(s.val - t.val) < 1.0
            THEN 'PASS' ELSE 'FAIL' END AS result
FROM src s JOIN tgt t ON s.country_code = t.country_code;
```

### 12.5 Delta Optimization

```sql
OPTIMIZE gold_fact_sales ZORDER BY (product_key, territory_key, period_month);
VACUUM gold_fact_sales RETAIN 168 HOURS;  -- 7 days
```

---

## 13. Data Quality & Reconciliation Framework

Data quality is structured around six dimensions with explicit actions on failure. Checks execute after Silver transform and before Gold publication; critical failures block downstream stages.

### DQ Dimensions Checked

| Dimension | Example Check | Action on Fail |
|---|---|---|
| Completeness | Row count source vs target | Alert + investigate |
| Accuracy | SUM(value) within tolerance | Alert + block Gold load |
| Consistency | FK integrity to dimensions | Quarantine orphan rows |
| Uniqueness | No duplicate business keys | Dedup / alert |
| Validity | No negative units, valid dates | Quarantine + log reason |
| Timeliness | Run completes within SLA | SLA breach alert |

### Quarantine Pattern

Rows failing **hard** rules write to `*_rejected` Delta tables with `reject_reason`. Engineers and country stewards review, fix at source, and **replay** the batch. Clean rows continue downstream — bad data never silently corrupts Gold.

```mermaid
flowchart TB
    BRONZE[Bronze Batch] --> SILVER[Silver CDM Transform]
    SILVER --> DQ{Data Quality Gates}
    DQ -->|Pass| MERGE[MERGE Silver]
    DQ -->|Fail| Q[Quarantine Table]
    MERGE --> RECON[Reconciliation vs Source Controls]
    RECON -->|PASS| GOLD[Publish Gold]
    RECON -->|FAIL| BLOCK[Block + Alert]
```

---

## 14. Orchestration & Scheduling

Orchestration chains ingestion, transform, quality, audit, and BI refresh. ADF completes Bronze loads and triggers Databricks jobs; Databricks Workflows manage task dependencies, retries, and cluster policies.

```text
Databricks Workflows / ADF Trigger (Scheduled or Event-based)
 │
 ├── Stage 1: ADF Ingestion Pipeline (Source → Bronze)
 │
 ├── Stage 2: Databricks Job (Bronze → Silver, CDM transform)
 │
 ├── Stage 3: Databricks Job (Silver → Gold, SCD2 MERGE)
 │
 ├── Stage 4: Data Quality & Reconciliation Job
 │
 └── Stage 5: Audit/SLA logging to Azure SQL → Alerting → Power BI refresh
```

```mermaid
flowchart TB
    T1[Stage 1: ADF Ingestion] --> T2[Stage 2: Bronze to Silver]
    T2 --> T3[Stage 3: Silver to Gold SCD2]
    T3 --> T4[Stage 4: DQ and Reconciliation]
    T4 --> T5[Stage 5: Audit SLA and PBI Refresh]
    T4 -->|FAIL| ALERT[Alert Operations]
```

**Notes:** Stages are **dependency-chained** — Gold won't run if Silver DQ fails. Triggers may be **scheduled** (nightly) or **event-based** (file arrival in landing zone). Each stage updates `ctl_batch_audit` for real-time progress visibility.

### Detailed Data Flow Sequence

```text
[Source Systems]
      │  full / incremental extract (watermark)
      ▼
[ADF Copy] ──▶ [Bronze: Raw Delta in ADLS Gen2]
      │
      ▼  (Databricks Notebook triggered by ADF)
[PySpark Transform] ─ schema std → cleanse → dedupe → enrich → CDM map
      ▼
[Silver: Conformed CDM Delta]
      │
      ▼  (Build curated model)
[Gold: Fact + Dimension Delta]  ── SCD2 via Delta MERGE
      │
      ├──▶ [Power BI / Reporting]
      ├──▶ [Reconciliation & DQ checks]
      └──▶ [Azure SQL Audit / SLA Metrics]
```

---

## 15. Performance Optimization

Performance improvements drove the **18h → ~6h** SLA achievement. Techniques include partitioning, caching, Delta OPTIMIZE/ZORDER, parallel country processing, incremental MERGE, broadcast joins, autoscaling clusters, and file compaction.

| Technique | Purpose | Outcome |
|---|---|---|
| Partitioning | Prune data on read, parallelize writes | Faster reads/writes |
| Caching | Reuse hot datasets in memory | Reduced recompute |
| Delta Optimize / Z-Order | Compact small files, improve data skipping | Faster queries |
| Parallel Processing | Process multiple countries concurrently | Higher throughput |
| Incremental + MERGE | Process only changed data | Less data movement |
| Broadcast joins | Small dimension joins without shuffle | Faster enrichment |
| Right-sized clusters / autoscale | Match compute to workload | Cost + speed balance |
| File compaction (OPTIMIZE) | Avoid small-file problem | Better scan performance |

### Tuning Notes

Avoid the **small-file problem** by compacting Bronze writes and running `OPTIMIZE` on hot tables. Use **`ZORDER`** on columns most used in WHERE/JOIN (`product_key`, `territory_key`, `period_month`). Prefer **incremental** processing — most runtime savings came from not re-processing unchanged history. **Broadcast** small reference/dimension tables during enrichment to eliminate expensive shuffles.

When record counts exceed **50 million per cycle**, the dominant cost is shuffle volume during CDM harmonization and SCD2 MERGE—not raw ingestion. Parallel ForEach by `country_code` must be balanced against affiliate source connection limits; operations maintains a matrix of max concurrent copies per region. Pre-aggregating Bronze counts for reconciliation before Silver transform reduces repeated full scans. Performance degradation is detected early via trend lines on `ctl_batch_audit.end_time - start_time` per stage, triggering proactive `OPTIMIZE` and cluster SKU reviews before SLA breach—not after executive escalation.

```mermaid
xychart-beta
    title "Processing Time Improvement (Illustrative)"
    x-axis ["Legacy SSIS", "SINERGI 2 Lakehouse"]
    y-axis "Hours" 0 --> 20
    bar [18, 6]
```

---

## 16. Security & Governance

**Secrets** stored in **Azure Key Vault**; referenced by ADF and Databricks (no plaintext credentials). **RBAC** on ADLS Gen2 containers with least-privilege per layer. **Managed Identities** for service-to-service auth (ADF → ADLS, Databricks → ADLS).

**Data lineage & cataloging** (Unity Catalog / Purview) supports governance and discoverability. **PII handling:** sensitive fields masked/tokenized in Silver/Gold per compliance policies. **Audit trail:** every batch traceable; immutable Bronze retains source-of-truth history.

```mermaid
flowchart TB
    KV[Azure Key Vault] --> ADF[ADF Managed Identity]
    KV --> DBX[Databricks Managed Identity]
    ADF --> ADLS[ADLS RBAC Bronze Write]
    DBX --> ADLS2[ADLS RBAC Silver/Gold Write]
    PBI[Power BI Service] --> ADLS3[ADLS RBAC Gold Read]
    PUR[Purview / Unity Catalog] --> LINE[Lineage and Classification]
```

---

## 17. CI/CD & Environment Strategy

```text
Git (feature branch) ──PR──▶ main
        │
        ▼
Azure DevOps Pipeline
  ├── Build: validate ADF ARM templates + Databricks notebooks/libs
  ├── Deploy → DEV  (auto)
  ├── Deploy → QA   (approval gate + integration tests)
  └── Deploy → PROD (approval gate + smoke tests)
```

```mermaid
flowchart LR
    DEV[Development] --> QA[QA Validation<br/>Integration + Recon Tests]
    QA --> PROD[Production<br/>Approval Gate]
    PROD --> MON[Post-Deploy Smoke<br/>Monitor ctl_batch_audit]
```

**Parameterization:** storage accounts, Key Vault refs, connection strings injected per environment. **Databricks:** notebooks/jobs deployed via Repos / **DABs** or REST API. **ADF:** ARM template export from collaboration branch. **Testing:** unit tests for PySpark transforms; integration tests in QA on representative country samples.

---

## 18. Error Handling, Logging & Alerting

**Try/except** around each Databricks stage → on failure, write status `FAILED` + error to `ctl_batch_audit`. **ADF retry policies** on transient failures with exponential backoff. **Watermark safety:** never advanced on failure → guarantees safe re-runs.

**Alerting:** failures and SLA breaches push to email / Teams / Azure Monitor. **Idempotency:** MERGE + batch IDs mean re-runs never double-count. **Quarantine:** bad rows isolated with reasons, not lost.

Production alerting distinguishes **country-isolated failures** from **global blockers**. A single affiliate SFTP timeout may retry and alert at warning level if other countries completed and Gold can publish a partial dataset for regional dashboards. A vendor feed schema break or FX table corruption pages immediately because it affects market share calculations globally. Error messages stored in `ctl_batch_audit` are truncated but link to full Databricks run URLs for Spark UI stage analysis—essential when diagnosing shuffle-heavy joins at 50M+ row scale.

---

## 19. Technology Stack

| Category | Technologies |
|---|---|
| Ingestion / Orchestration | Azure Data Factory (ADF), Databricks Workflows |
| Processing | Azure Databricks, PySpark, Spark SQL |
| Storage | ADLS Gen2, Delta Lake |
| Serving / Control | Azure SQL Database |
| Modeling | Common Data Model (CDM), SCD Type 2, Star Schema |
| Quality | Data Validation & Reconciliation Frameworks |
| Reporting | Power BI |
| Security | Azure Key Vault, RBAC, Managed Identity |
| DevOps | Azure DevOps, Git, CI/CD Release Pipelines |
| Architecture | Medallion (Bronze / Silver / Gold) |

---

## 20. Key Outcomes & Business Value

| Outcome | Impact |
|---|---|
| Modernized legacy ETL → Azure Lakehouse | Scalable, cloud-native, maintainable platform |
| Processed **50M+ records** per cycle | Handles enterprise global volume reliably |
| **Config-driven CDM** framework | New source onboarding: weeks → days |
| **SCD Type 2** historical tracking | Accurate trend & time-based analytics |
| **70% faster** (18h → ~6h) | Meets SLAs; frees compute & cost |
| Automated **reconciliation & DQ** | Trusted, audited, accurate data |
| Centralized **audit & SLA** monitoring | Full operational observability |
| **CI/CD** across environments | Reliable, repeatable, low-risk releases |
| Analytics-ready **Gold** datasets | Self-service Power BI for the business |

---

## 21. Troubleshooting & Operational Runbook

### Common Issues and Resolutions

**Symptom: Single country FAIL in ForEach while others succeed.** Isolate `source_id` in `ctl_batch_audit`, review `error_message`, verify linked service credentials and source availability. Re-run failed country only after fixing root cause; MERGE prevents duplicate Silver rows if Bronze re-ingests same business keys.

**Symptom: Reconciliation FAIL on SUM(sales_value_usd) with matching row counts.** Often FX conversion or rounding differences. Compare Bronze local values × FX table vs Silver USD columns. Adjust tolerance in `ctl_reconciliation` only with steward approval; fix mapping `transform_expr` if systematic bias detected.

**Symptom: SCD2 dimension shows multiple `is_current = true` rows.** Re-run diagnostic on affected `business_key`. Repair using documented steward procedure; verify MERGE join filters `is_current = true` and tracked column list matches source hash inputs.

**Symptom: Vendor file schema change broke Bronze load.** Bronze should accept schema evolution; if Copy Activity fails, update dataset schema or enable schema drift handling. Update `ctl_mapping` for new/ch renamed columns before Silver job.

**Symptom: End-to-end runtime creeping toward SLA breach.** Profile Spark stages for shuffle-heavy joins; increase broadcast thresholds for small dimensions; run `OPTIMIZE` on fragmented tables; evaluate raising ForEach parallelism cautiously against source limits.

### Daily Operational Checklist

1. Review overnight `ctl_batch_audit` for FAILED statuses.
2. Review `ctl_reconciliation` FAIL rows by country.
3. Confirm Gold publish completed and Power BI refresh succeeded.
4. Monitor ADLS capacity and compaction job results.
5. Track watermark lag for slow-affiliate sources.

### Batch Replay Procedure

1. Identify `batch_id` and affected `source_id`(s).
2. Reset `last_watermark` if extract window was incomplete.
3. Re-run ADF ingestion for impacted sources.
4. Re-run Databricks Silver and Gold jobs with same `batch_id` parameter.
5. Re-run reconciliation; confirm PASS before notifying BI team to refresh.

---

## 22. Glossary

| Term | Meaning |
|---|---|
| **Medallion Architecture** | Layered design: Bronze (raw) → Silver (clean) → Gold (curated) |
| **CDM** | Common Data Model — canonical schema harmonizing all sources |
| **SCD Type 2** | Slowly Changing Dimension keeping full history via versioned rows |
| **Watermark** | High-value marker (e.g., max modified_date) used for incremental loads |
| **MERGE / Upsert** | Insert-or-update operation; basis of idempotent loads |
| **Delta Lake** | Storage layer adding ACID, time travel, schema enforcement on data lake |
| **Idempotency** | Property that re-running produces the same result (no duplicates) |
| **Quarantine** | Isolating invalid rows for review instead of dropping them |
| **batch_id** | Unique identifier tracing a single run end-to-end across all layers |
| **Z-Order** | Delta data-clustering technique improving data skipping on filter columns |
| **Affiliate** | In-country operating unit submitting sales data |
| **Syndicated Data** | Third-party market intelligence (e.g., prescription volumes) |
| **SINERGI 2** | Program name for CDM Lakehouse modernization initiative |

---

*Document version: Production reference — expanded end-to-end Lakehouse documentation for SINERGI 2 CDM modernization.*
