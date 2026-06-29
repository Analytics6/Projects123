# Project: Omni-Channel Retail Analytics Lakehouse Modernization
## Complete End-to-End Data Engineering Documentation (Azure Lakehouse)

**Client:** Leading Global Retail Company  
**Role:** Azure Data Engineer  
**Duration:** 04/2021 – Present  
**Architecture:** Medallion (Bronze → Silver → Gold) on Azure Lakehouse  
**Domain:** Omni-Channel Retail — Sales, Inventory, Customer 360, Supply Chain  

---

## Table of Contents

1. [Executive Overview](#1-executive-overview)
2. [Project Background & Problem Statement](#2-project-background--problem-statement)
3. [Business Context & Objectives](#3-business-context--objectives)
4. [Scope & Assumptions](#4-scope--assumptions)
5. [Source Systems (Multiple Retail Sources)](#5-source-systems-multiple-retail-sources)
6. [High-Level Architecture](#6-high-level-architecture)
7. [Layer-by-Layer Design Notes](#7-layer-by-layer-design-notes)
8. [End-to-End Process Flow (Step-by-Step)](#8-end-to-end-process-flow-step-by-step)
9. [Unified Retail Data Model – Deep Dive](#9-unified-retail-data-model--deep-dive)
10. [Batch + Streaming Ingestion Notes](#10-batch--streaming-ingestion-notes)
11. [Control, Audit & Metadata Framework](#11-control-audit--metadata-framework)
12. [Key Tables, Schemas & Naming Conventions](#12-key-tables-schemas--naming-conventions)
13. [Code Samples (ADF, Auto Loader, PySpark, Spark SQL)](#13-code-samples-adf-auto-loader-pyspark-spark-sql)
14. [Data Quality & Reconciliation Framework](#14-data-quality--reconciliation-framework)
15. [Orchestration & Scheduling](#15-orchestration--scheduling)
16. [Performance Optimization](#16-performance-optimization)
17. [Security & Governance](#17-security--governance)
18. [CI/CD & Environment Strategy](#18-cicd--environment-strategy)
19. [Error Handling, Logging & Alerting](#19-error-handling-logging--alerting)
20. [Technology Stack](#20-technology-stack)
21. [Key Outcomes & Business Value](#21-key-outcomes--business-value)
22. [Troubleshooting & Operational Runbook](#22-troubleshooting--operational-runbook)
23. [Production Scenarios](#23-production-scenarios)
24. [Production Readiness Checklist](#24-production-readiness-checklist)
25. [SLA & SLO Definitions](#25-sla--slo-definitions)
26. [Incident Response Playbooks](#26-incident-response-playbooks)
27. [Capacity Planning Notes](#27-capacity-planning-notes)
28. [Cost Optimization in Production](#28-cost-optimization-in-production)
29. [Real-World Interview Talking Points](#29-real-world-interview-talking-points)
30. [Glossary](#30-glossary)

---

## 1. Executive Overview

This document describes the **end-to-end design, implementation, and operation** of a modern Azure Lakehouse platform built for a global multi-brand retailer. The platform consolidates data from **nine or more heterogeneous retail channels**—physical point-of-sale (POS), e-commerce, mobile applications, third-party marketplaces, inventory systems, ERP/supply chain (SAP), CRM/loyalty, product information management (PIM), and pricing/promotions—into a single, governed analytics foundation. The solution replaces fragmented, channel-specific reporting with a **Unified Retail Data Model** that enables cross-channel sales analysis, inventory optimization, Customer 360 views, and demand forecasting.

The architecture follows the **Medallion pattern** (Bronze → Silver → Gold) on **Azure Data Lake Storage Gen2** with **Delta Lake** as the transactional storage format. **Azure Data Factory (ADF)** orchestrates batch ingestion using metadata-driven, watermark-based incremental loads. **Azure Event Hubs** and **Databricks Auto Loader / Structured Streaming** handle near-real-time clickstream and mobile app events. **Azure Databricks** executes all heavy transformation logic in PySpark and Spark SQL, including schema harmonization, customer identity resolution, SCD Type 2 dimension management, and star-schema curation. A **control plane** in **Azure SQL Database / Synapse** stores metadata, watermarks, batch audit records, reconciliation results, and SLA metrics.

From a business perspective, the platform delivers a **single source of truth** for retail analytics. Finance teams receive reconciled, batch-validated figures suitable for close processes. Merchandising and digital teams access near-real-time behavioral signals from app and web channels. Supply chain and inventory planners see stock levels reconciled against sales across all fulfillment paths. Marketing and CRM teams benefit from **Customer 360** identity resolution that links the same shopper across loyalty cards, email addresses, and marketplace buyer IDs. All of this is underpinned by automated data quality gates, end-to-end auditability via `batch_id` tracing, and CI/CD promotion across Dev → QA → Prod environments.

Operationally, the platform is designed for **reliability and extensibility**. New channels or brands are onboarded primarily through configuration (control tables and mapping rules) rather than bespoke pipeline code. Idempotent **Delta MERGE** operations and watermark/checkpoint safety guarantees allow safe re-runs after failures without duplicate or lost data. Performance optimizations—including partitioning, Z-Order clustering, broadcast joins, and autoscaling Databricks clusters—keep nightly batch windows within SLA while supporting continuous streaming ingestion. Security and governance are enforced through Azure Key Vault, RBAC, managed identities, PII tokenization, and catalog/lineage tools such as Unity Catalog or Microsoft Purview.

The sections that follow provide production-grade reference material covering architecture diagrams, layer-by-layer semantics, pipeline behavior, data models, operational procedures, and troubleshooting guidance. This document is intended for data engineers, platform operators, architects, and technical stakeholders who need a complete picture of how data flows from source systems to Power BI dashboards and advanced analytics consumers.

---

## 2. Project Background & Problem Statement

The client is a **global multi-brand retailer** operating across **physical stores (POS), an e-commerce website, a mobile app, third-party marketplaces (Amazon/Flipkart), loyalty/CRM, inventory, pricing, product master (PIM), and an ERP/supply chain (SAP)**. Each channel ran on its own platform, producing data in **different formats, schemas, currencies, and update frequencies** — some batch, some real-time event streams.

Before modernization, the organization's data landscape reflected the same fragmentation as its commercial channels. Each system of record maintained its own extract processes, file layouts, and reporting semantics. A sale recorded at a store register, an online checkout, and a marketplace fulfillment event were treated as unrelated transactions even when they involved the same product and customer. Currency handling, unit-of-measure definitions, and promotional attribution differed by channel, making consolidated KPIs unreliable without manual intervention.

### Pain Points (Before)

**Channel silos** prevented a unified view of customers and products across in-store and online touchpoints. Analysts could answer channel-specific questions but struggled to produce trustworthy enterprise-wide metrics. **No real Customer 360** meant the same shopper appeared as different identities per channel—loyalty number in-store, email online, opaque marketplace buyer ID elsewhere—blocking cross-channel lifetime value and retention analysis.

**Slow, manual reporting** forced business users to stitch exports together in spreadsheets, introducing errors and delaying decisions. **Inventory blind spots** arose because stock and sales data were not reconciled across channels; a product could appear out-of-stock online while physically available in stores, or vice versa, without a shared analytical view.

**Mixed latency needs** created architectural tension: finance and compliance required nightly batch accuracy with full reconciliation, while merchandising and digital teams wanted near-real-time clickstream and session data to optimize campaigns and assortment. **High onboarding cost** meant adding a new brand or marketplace required weeks of custom ETL development, limiting the retailer's ability to expand omni-channel offerings quickly.

### Goal (After)

Build a **scalable Azure Lakehouse** that ingests from **all retail sources (batch + streaming)**, harmonizes them into a **Unified Retail Data Model**, tracks history with **SCD Type 2**, and delivers **analytics-ready** Gold datasets for **cross-channel sales, inventory optimization, Customer 360, and demand forecasting** via Power BI.

The target state treats the Lakehouse as an **enterprise retail data product**: raw fidelity in Bronze, conformed quality in Silver, and business semantics in Gold. Every pipeline stage is observable, every batch is auditable, and every failure is recoverable without corrupting downstream consumers.

```mermaid
flowchart LR
    subgraph Before["Before: Channel Silos"]
        POS1[POS Reports]
        WEB1[E-Comm Exports]
        MKT1[Marketplace Files]
        POS1 --> XLS[Manual Spreadsheets]
        WEB1 --> XLS
        MKT1 --> XLS
        XLS --> DELAYED[Delayed / Inconsistent KPIs]
    end

    subgraph After["After: Unified Lakehouse"]
        POS2[POS]
        WEB2[E-Comm]
        MKT2[Marketplace]
        APP2[Mobile App]
        POS2 --> LH[Lakehouse Medallion]
        WEB2 --> LH
        MKT2 --> LH
        APP2 --> LH
        LH --> PBI[Power BI / Customer 360]
    end
```

---

## 3. Business Context & Objectives

Retail omni-channel analytics sits at the intersection of **commercial operations**, **customer experience**, and **supply chain efficiency**. Store operations teams need same-day visibility into basket size, conversion, and returns by location. E-commerce and digital teams track funnel metrics, cart abandonment, and campaign attribution. Marketplace teams reconcile third-party fees, returns, and listing performance against internal SKU master data. Finance requires auditable revenue and unit totals that tie back to source control reports. Inventory and supply chain planners need a consolidated view of on-hand stock, in-transit POs, and sell-through rates by channel.

The Lakehouse modernization directly supports these stakeholders by standardizing definitions (what counts as a "sale," how returns are netted, which timestamp defines order date) and by providing both **batch-correct** and **near-real-time** datasets from the same platform. Customer 360 capabilities enable segmentation and personalization downstream, while SCD Type 2 dimensions preserve historical truth for trend analysis when product categories, store formats, or customer addresses change over time.

### Project Objectives

| # | Objective | Success Metric |
|---|---|---|
| O1 | Unify all retail channels into one Lakehouse | 9+ sources (batch + streaming) integrated |
| O2 | Support both batch & real-time ingestion | Nightly batch + near-real-time event stream |
| O3 | Standardize schemas via a Unified Retail Model | New channel onboarding reduced to config |
| O4 | Build Customer 360 across channels | Single unified customer key per shopper |
| O5 | Maintain historical tracking of dimensions | SCD Type 2 on customer, product, store, supplier |
| O6 | Deliver cross-channel analytics | Power BI: sales, inventory, Customer 360 |
| O7 | Guarantee accuracy & trust | Automated reconciliation per channel/run |
| O8 | Provide operational observability | Centralized control/audit + SLA metrics |
| O9 | Enable reliable releases | CI/CD across Dev → QA → Prod |

### Design Principles

**Metadata-driven ingestion** ensures that sources, load types, schedules, and column mappings live in configuration tables rather than hard-coded pipeline logic. This dramatically reduces time-to-onboard for new channels. **Hybrid latency** acknowledges that batch (ADF) and streaming (Event Hubs + Auto Loader) workloads coexist in one Lakehouse; Delta Lake's ACID properties allow both write paths to land in Bronze safely.

**Idempotency everywhere**—implemented through MERGE upserts, checkpoint offsets, and batch IDs—guarantees that re-runs after failure do not duplicate facts or lose incremental windows. A **single semantic layer** (the Unified Retail Model) ensures every channel maps to one canonical schema before Gold curation. **Fail early** through data quality gates stops bad data before it reaches Gold dashboards or downstream ML features.

```mermaid
mindmap
  root((Retail Lakehouse Goals))
    Unify Channels
      9+ sources
      Batch + Streaming
    Customer 360
      Identity Resolution
      Cross-channel LTV
    Trust & Governance
      Reconciliation
      Audit batch_id
      DQ Quarantine
    Speed to Market
      Config onboarding
      CI/CD releases
    Analytics Ready
      Star Schema Gold
      Power BI
      Forecasting inputs
```

---

## 4. Scope & Assumptions

### In Scope

The program covers ingestion of all in-scope retail channels using both batch and streaming patterns. It includes full Bronze/Silver/Gold modeling, unified model harmonization, SCD Type 2 dimensions, Customer 360 identity unification, data quality and reconciliation frameworks, audit and SLA monitoring, Power BI–ready Gold star schemas, and CI/CD automation for ADF and Databricks assets.

Transformation logic, orchestration, control-plane metadata, and operational monitoring are all in scope. The platform exposes curated datasets and audit metadata; report design and semantic model authoring in Power BI are consumed by the BI team but not built by this engineering workstream.

### Out of Scope

**Power BI report authoring** is owned by the BI/analytics team, which consumes Gold tables and published datasets. **Source platform maintenance** (POS upgrades, e-commerce platform changes, SAP basis administration) remains with channel and enterprise IT teams. A **real-time personalization engine** or operational CRM campaign execution may consume Gold or streaming features but is not part of this Lakehouse build.

### Assumptions

Batch sources expose database access, REST APIs, or push files to a landing zone (SFTP/ADLS). Streaming events flow through **Azure Event Hubs** with schema contracts agreed with mobile/web engineering teams. Master/reference data (product master, store master, supplier reference) is available for enrichment joins in Silver. A customer identity resolution key (email, phone, loyalty ID, or combinations) exists or can be derived to build Customer 360. FX rates and calendar dimensions are maintained for currency and time analysis. Network connectivity and service principals/managed identities are provisioned per environment before pipeline deployment.

In production, these assumptions are validated continuously rather than treated as one-time prerequisites. When a marketplace API changes pagination behavior or a POS vendor shifts from local store time to UTC, the platform relies on monitoring (watermark lag, reconciliation variance) to surface drift before business users notice dashboard anomalies. Seasonal volume spikes—particularly around Black Friday, back-to-school, and regional holidays—are planned against baseline cluster sizing and Event Hub throughput units, with pre-approved scale-out runbooks rather than ad hoc firefighting. Cross-border operations assume FX rate tables are refreshed before nightly Gold builds; if treasury publishes rates late, orchestration can defer currency-dependent transforms rather than publishing incorrect USD-normalized figures.

The scope boundary between this Lakehouse and channel IT is intentional: source system uptime, schema changes at origin, and PII consent policies remain upstream responsibilities. The Lakehouse owns **detection, quarantine, replay, and audit** once data crosses the landing zone boundary. This division of responsibility is documented in the production readiness checklist and incident playbooks so on-call engineers know when to escalate to POS, e-commerce, or SAP teams versus resolving within the data platform.

---

## 5. Source Systems (Multiple Retail Sources)

The retail landscape spans operational systems that differ in protocol, latency, and data quality maturity. Understanding each source's characteristics drives ingestion design—incremental watermark columns for relational sources, API pagination strategies for e-commerce platforms, file arrival triggers for marketplace flat files, and continuous streaming for mobile telemetry.

| Source System | Data Domain | Format / Protocol | Load Type | Typical Volume / Frequency |
|---|---|---|---|---|
| **POS (In-Store)** | Store transactions, line items, tenders | SQL Server / CSV via SFTP | Incremental (daily/hourly) | High volume; peak around weekends/holidays |
| **E-Commerce Platform** | Online orders, carts, sessions | REST API / JSON | Incremental | Continuous updates; API rate limits apply |
| **Mobile App** | App orders, clickstream events | Event Hub / JSON | Streaming / Micro-batch | High event rate; schema evolution expected |
| **Marketplace (3rd Party)** | Amazon / Flipkart orders | API / Flat files | Full + Incremental | Batch files + periodic API pulls |
| **Inventory Management** | Stock levels, warehouses, transfers | SQL DB | Incremental | Frequent snapshots; critical for ATP views |
| **Supply Chain / ERP (SAP)** | Purchase orders, suppliers, GRN | SAP extract / Parquet | Incremental | Nightly or intra-day extracts |
| **CRM / Loyalty** | Customer profiles, loyalty points | SQL / API | Incremental (SCD2) | Master-style changes tracked over time |
| **Product Master (PIM)** | Product catalog, categories, attributes | CSV / API | Full / SCD2 | Less frequent; drives enrichment |
| **Pricing & Promotions** | Price lists, campaigns, markdowns | Flat files | Incremental | Time-bound promotional windows |

Mixed **velocity** (batch + streaming) and **variety** (relational, files, JSON events, SAP IDoc-style extracts) is the core engineering challenge. The solution uses a **dual ingestion path**—ADF for batch, Event Hubs + Auto Loader for streaming—that converges into a single Bronze layer partitioned by source and channel. Downstream Silver and Gold logic is therefore **source-agnostic** once data lands in Bronze with consistent audit columns.

```mermaid
flowchart TB
    subgraph Sources["Retail Source Systems"]
        POS[POS / SQL + SFTP]
        ECOMM[E-Commerce API]
        APP[Mobile App Events]
        MKT[Marketplace Files/API]
        INV[Inventory DB]
        SAP[SAP / ERP Extracts]
        CRM[CRM / Loyalty]
        PIM[Product Master PIM]
        PRICE[Pricing & Promotions]
    end

    subgraph BatchPath["Batch Ingestion (ADF)"]
        ADF[Azure Data Factory]
        WM[Watermark / Incremental]
    end

    subgraph StreamPath["Streaming Ingestion"]
        EH[Azure Event Hubs]
        AL[Auto Loader / Structured Streaming]
    end

    subgraph Bronze["Bronze Layer (Delta)"]
        B_RAW[Raw Delta Tables<br/>partition: source/channel/load_date]
    end

    POS --> ADF
    ECOMM --> ADF
    MKT --> ADF
    INV --> ADF
    SAP --> ADF
    CRM --> ADF
    PIM --> ADF
    PRICE --> ADF
    ADF --> WM --> B_RAW

    APP --> EH --> AL --> B_RAW
```

### Source Onboarding Considerations

Each new source passes through a standard onboarding checklist: register entry in `ctl_source_config`, define ADF linked service and dataset (or Event Hub consumer group for streaming), map columns in `ctl_mapping`, configure watermark column or streaming checkpoint path, set schedule/cron or trigger, and validate Bronze landing with row-count smoke tests. Source owners provide **data dictionaries**, **sample files**, and **control totals** where available to support reconciliation framework design.

---

## 6. High-Level Architecture

The platform architecture separates **ingestion/orchestration**, **storage/compute**, **control/metadata**, **quality/reconciliation**, and **consumption** into well-defined layers. ADF remains intentionally thin for batch movement and scheduling; Databricks owns complex transforms. Azure SQL (or Synapse dedicated SQL pool for certain workloads) serves operational metadata and optional SQL-facing consumption paths.

```text
        ┌───────────────────────────────────────────────────────────────────────────────────┐
        │                      MULTIPLE RETAIL SOURCE SYSTEMS                                 │
        │  POS | E-Commerce | Mobile App | Marketplace | Inventory | ERP/SAP | CRM | PIM      │
        └───────────────┬───────────────────────────────────────┬───────────────────────────┘
                        │ (Batch: API/SQL/Files)                 │ (Streaming: events)
                        ▼                                        ▼
        ┌───────────────────────────────────┐     ┌───────────────────────────────────┐
        │      AZURE DATA FACTORY (ADF)      │     │   AZURE EVENT HUBS / AUTO LOADER   │
        │  Metadata-driven Ingestion Pipes   │     │   Streaming clickstream/app events │
        │  Watermark Incremental + Full Load │     │                                    │
        └───────────────┬───────────────────┘     └───────────────┬───────────────────┘
                        │                                          │
                        ▼                                          ▼
   ┌───────────────────────────────────────────────────────────────────────────────────────────┐
   │                              ADLS Gen2 + DELTA LAKE (Lakehouse)                             │
   │                                                                                             │
   │   ┌───────────────┐        ┌────────────────┐         ┌────────────────────┐               │
   │   │ BRONZE LAYER  │ ─────▶ │  SILVER LAYER  │ ──────▶ │     GOLD LAYER     │               │
   │   │ Raw, as-is    │        │  Cleansed +    │         │  Curated Star      │               │
   │   │ all sources   │        │  Conformed     │         │  Schema (Facts &   │               │
   │   │               │        │  (Unified Model)│         │  Dimensions, SCD2) │               │
   │   └───────────────┘         └────────────────┘         └────────────────────┘               │
   │            ▲                        ▲                          ▲                            │
   │            └───────────── AZURE DATABRICKS (PySpark / Spark SQL) ────────────┘              │
   └──────────────────────────────────────────────┬────────────────────────────────────────────┘
                                                  │
                ┌─────────────────────────────────┼──────────────────────────────────┐
                ▼                                 ▼                                   ▼
   ┌────────────────────────┐      ┌──────────────────────────┐        ┌────────────────────────┐
   │   AZURE SQL / SYNAPSE   │      │   POWER BI Dashboards     │        │  Data Quality &        │
   │   Control & Audit + DW  │      │   Sales / Inventory /     │        │  Reconciliation        │
   │   (Metadata, SLA)       │      │   Customer 360            │        │  Frameworks            │
   └────────────────────────┘      └──────────────────────────┘        └────────────────────────┘

      CI/CD: Azure DevOps + Git  →  Dev → QA → Prod    |    Orchestration: ADF + Databricks Workflows
```

```mermaid
flowchart TB
    subgraph Ingest["Ingestion & Orchestration"]
        ADF[Azure Data Factory]
        EH[Event Hubs]
        DBW_JOB[Databricks Workflows]
    end

    subgraph Storage["Lakehouse Storage — ADLS Gen2 + Delta"]
        BRZ[Bronze — Raw]
        SLV[Silver — Unified Retail Model]
        GLD[Gold — Star Schema + SCD2]
        BRZ --> SLV --> GLD
    end

    subgraph Compute["Compute — Azure Databricks"]
        PY[PySpark Framework]
        SQL[Spark SQL / DQ Jobs]
    end

    subgraph Control["Control Plane — Azure SQL / Synapse"]
        META[ctl_source_config / ctl_mapping]
        AUDIT[ctl_batch_audit]
        RECON[ctl_reconciliation]
    end

    subgraph Consume["Consumption"]
        PBI[Power BI]
        ML[Advanced Analytics / Forecasting]
    end

    ADF --> BRZ
    EH --> BRZ
    BRZ --> PY --> SLV
    SLV --> PY --> GLD
    PY --> SQL
    ADF --> META
    PY --> AUDIT
    SQL --> RECON
    GLD --> PBI
    GLD --> ML
    DBW_JOB --> PY
```

### Architecture Notes

**Two ingestion paths, one Lakehouse:** ADF handles **batch** sources with metadata-driven pipelines and watermark incremental logic. **Event Hubs + Auto Loader / Structured Streaming** handle **real-time** mobile and clickstream events. Both land in Bronze Delta tables with consistent audit columns.

**Delta Lake** unifies batch and streaming writes on the same tables thanks to ACID transactions, enabling mixed workloads without separate silos. **Azure SQL / Synapse** acts as the **control plane** for metadata, audit, reconciliation, and SLA reporting; it may also expose a SQL warehouse endpoint for BI tools preferring T-SQL access. **Databricks** runs transformation, Customer 360 identity resolution, SCD2 merges, and Gold star-schema builds. **Unity Catalog / Purview** (where deployed) provides discovery, lineage, and policy enforcement across catalogs.

---

## 7. Layer-by-Layer Design Notes

The Medallion architecture provides a clear contract for data maturity at each stage. Bronze preserves source fidelity for replay and audit. Silver enforces conformed business rules and the Unified Retail Model. Gold presents analytics-ready dimensional models optimized for BI consumption and downstream feature stores.

### Bronze Layer (Raw / Landing)

The Bronze layer's primary purpose is to preserve every source record **as received**, whether from batch extracts or streamed events. No business transformations are applied beyond technical metadata enrichment. This immutability principle ensures that when mapping rules change or bugs are discovered in Silver logic, engineers can **replay** from Bronze without re-extracting from fragile or rate-limited source APIs.

Data is stored as **Delta** on ADLS Gen2, partitioned by `source / channel / load_date` (and optionally `hour` for high-volume streaming tables). Standard audit columns include `_ingest_ts`, `_source`, `_channel`, `_batch_id`, `_source_file` or `_offset`, and `_run_id` where applicable. Schema evolution is permitted at Bronze to accommodate source changes; breaking changes trigger mapping updates in Silver rather than silent data loss.

### Silver Layer (Cleansed / Conformed / Unified Model)

Silver transforms raw Bronze inputs into **clean, standardized, deduplicated** records conformed to the **Unified Retail Model**. Operations include schema mapping from config, type casting, currency and UOM standardization, address normalization, deduplication on business keys, enrichment via product/store/customer masters, **Customer 360 identity resolution**, and channel-specific business rules (returns handling, order-status normalization, promotional attribution).

Writes use **MERGE (upsert)** keyed on business keys to guarantee idempotency across re-runs. Rows failing hard validation rules are routed to `*_rejected` quarantine tables with `reject_reason` codes. Silver is the **system of integration**—the layer where POS, web, marketplace, and app events speak the same language.

### Gold Layer (Curated / Presentation)

Gold delivers business-ready **star schema** datasets for analytics and Power BI. Fact tables include `fact_sales`, `fact_orders`, `fact_inventory`, and `fact_returns`. Dimension tables include `dim_customer`, `dim_product`, `dim_store`, `dim_date`, `dim_promotion`, and `dim_supplier`. **SCD Type 2** tracks historical changes on slowly changing dimensions using `surrogate_key`, `business_key`, `effective_date`, `end_date`, `is_current`, and `hash_diff`.

Gold tables are optimized with **partitioning** (typically by date and/or channel) and periodic **`OPTIMIZE` + `ZORDER`** on high-cardinality filter columns such as `product_key`, `store_key`, and `date_key`. Gold is the **published contract** for BI datasets; breaking changes require versioning or coordinated release windows.

```mermaid
flowchart LR
    subgraph Bronze["Bronze — What Arrived?"]
        B1[Raw POS txn]
        B2[Raw web orders]
        B3[Raw app events]
    end

    subgraph Silver["Silver — What Is True & Conformed?"]
        S1[Unified orders]
        S2[Unified customers]
        S3[Unified inventory snapshots]
    end

    subgraph Gold["Gold — What Does Business See?"]
        F1[fact_sales]
        F2[fact_inventory]
        D1[dim_customer SCD2]
        D2[dim_product SCD2]
    end

    B1 --> S1
    B2 --> S1
    B3 --> S1
    B1 --> S2
    B2 --> S2
    S1 --> F1
    S2 --> D1
    S3 --> F2
    S1 --> D2
```

---

## 8. End-to-End Process Flow (Step-by-Step)

The end-to-end flow spans source onboarding, dual-path ingestion, medallion transformations, quality validation, audit logging, consumption, and CI/CD promotion. Each step is batch-traceable via `batch_id` and, for streaming workloads, via checkpoint offsets and micro-batch identifiers.

### Step 1 — Source Onboarding & Metadata Setup

All retail sources (POS, e-commerce, marketplace, ERP, CRM, PIM, inventory, pricing) are cataloged in the enterprise data source inventory. Metadata is registered into **Azure SQL control tables**: source name, channel, load type, watermark column, schedule, target Bronze path, active flag, and owner contact. ADF **Linked Services** and **Datasets** are configured for batch sources; **Event Hubs consumer groups**, Auto Loader `cloudFiles` settings, and checkpoint locations are configured for streaming sources.

Onboarding includes reconciliation baseline definition—expected row counts or control totals from source owners—and mapping of source columns to Unified Retail Model fields in `ctl_mapping`. A successful onboarding ends with a Dev environment smoke test: Bronze landing verified, Silver MERGE dry-run, and sample Gold row counts matched to expectations.

### Step 2 — Ingestion into Bronze Layer

**Batch (ADF):** Metadata-driven pipelines loop over active batch sources via `ForEach` with controlled parallelism. Each iteration reads `last_watermark`, executes incremental or full extract, lands raw data as-is into Bronze Delta, logs `batch_id` and row metrics to `ctl_batch_audit`, and advances watermark only on success. File-based sources may use event triggers on ADLS landing paths.

**Streaming (Auto Loader / Structured Streaming):** Clickstream and mobile app events flow continuously from Event Hubs. Databricks Structured Streaming with Auto Loader reads JSON (or Avro) payloads, appends to Bronze Delta with audit columns, and commits offsets to checkpoint locations for exactly-once semantics. Micro-batch triggers balance latency (e.g., 1-minute `processingTime`) vs file compaction overhead.

```text
ADF Pipeline (Metadata-Driven)
 ├── Lookup: Read source config + last watermark
 ├── ForEach Source (parallel):
 │     ├── Copy Activity: Source → Bronze (ADLS Gen2 Delta)
 │     ├── Stored Proc: Update audit (rows, batchId, status)
 │     └── Set new watermark
 └── Trigger Databricks Job (Bronze → Silver)
```

```mermaid
sequenceDiagram
    participant SRC as Source System
    participant ADF as Azure Data Factory
    participant CTL as Azure SQL Control DB
    participant ADLS as ADLS Gen2 Bronze
    participant DBX as Databricks

    ADF->>CTL: Lookup active sources + watermarks
    loop ForEach source
        ADF->>SRC: Incremental extract (watermark filter)
        SRC-->>ADF: Delta rows / files
        ADF->>ADLS: Copy to Bronze Delta
        ADF->>CTL: Insert ctl_batch_audit (RUNNING)
        ADF->>CTL: Update audit SUCCESS + row counts
        ADF->>CTL: Advance last_watermark
    end
    ADF->>DBX: Trigger Bronze → Silver job
```

### Step 3 — Transformation to Silver Layer (Databricks / PySpark)

A reusable **PySpark framework** applies standardized logic across all channels. The job reads incremental Bronze partitions (by `_batch_id` or `_ingest_ts` window), loads mapping config, applies Unified Retail Model transforms, cleanses and deduplicates, resolves Customer 360 keys, enriches with masters, runs DQ checks, quarantines rejects, and **MERGEs** into Silver Delta.

The framework is parameterized by `source_system` and `batch_id` so the same codebase processes POS and marketplace feeds differing only in configuration. Unit tests validate mapping expressions and business rules using representative sample frames.

```text
Databricks (Silver Build)
 ├── Read Bronze (incremental partitions / streaming micro-batch)
 ├── Map to Unified Retail Model (config-driven)
 ├── Cleanse → Dedupe → Identity-resolve → Enrich → Apply business rules
 ├── Data Quality checks (row counts, null %, key uniqueness, FK integrity)
 ├── Quarantine bad rows (_rejected with reason)
 └── MERGE into Silver Delta (idempotent)
```

### Step 4 — Unified Retail Data Model Harmonization

The centralized unified model harmonizes differing source schemas into one standard before Gold curation. Mapping configuration drives `source_column → target_column` translations with optional Spark SQL `transform_expr` for derived fields (e.g., `net_amount = gross_amount - discount_amount`). This enables consistent cross-channel analytics and faster onboarding—see [Section 9](#9-unified-retail-data-model--deep-dive).

### Step 5 — Curation into Gold Layer (Star Schema + SCD Type 2)

Gold jobs build fact and dimension tables from conformed Silver entities. Facts grain is documented per table (e.g., one row per order line per channel per day). Dimensions implement **SCD Type 2** via Delta MERGE: compute `hash_diff` over tracked attributes, close current rows on change, insert new versions with open end dates.

```text
SCD Type 2 (Delta MERGE)
 ├── Compute hash_diff over tracked attributes
 ├── Match on business key where is_current = true
 ├── If changed → close old (is_current=false, end_date=now)
 ├── Insert new version (is_current=true, effective_date=now)
 └── If new business key → insert fresh record
```

### Step 6 — Incremental Loading Strategy

**Watermark-based extraction** pulls only new/changed records per batch source, storing high-water marks in `ctl_source_config`. **Delta MERGE** applies inserts/updates idempotently across Silver and Gold. **Streaming** sources use **checkpoint offsets** for exactly-once processing; failed micro-batches replay from last committed offset without duplicating Bronze appends when merge keys are respected downstream.

```text
Watermark Lifecycle (batch)        |   Checkpoint Lifecycle (streaming)
 1. Read last_watermark            |    1. Read last committed offset
 2. Extract delta rows             |    2. Read new events since offset
 3. Process + MERGE                |    3. Process micro-batch + MERGE
 4. Success → advance watermark    |    4. Commit offset to checkpoint
 5. Fail → keep watermark          |    5. Fail → replay from last offset
```

### Step 7 — Data Validation & Reconciliation

Frameworks built with Databricks SQL, Spark SQL, and PySpark verify **completeness** (source vs target row counts per channel), **accuracy** (revenue/units totals within tolerance vs source control reports), **consistency** (referential integrity across facts and dimensions), and **validity** (no negative quantities, valid status codes, sensible date ranges). Failures log to Azure SQL and may block Gold promotion or trigger alerts depending on severity tier.

### Step 8 — Monitoring, Audit & SLA Tracking

Centralized operational logging captures ADF pipeline runs, Databricks job metadata, streaming lag metrics, row counts (read/inserted/updated/rejected), batch IDs, error stacks, and SLA duration vs threshold. Operations teams use SQL dashboards or Power BI operational reports over control tables for daily health checks.

### Step 9 — Consumption Layer

Gold layer serves analytics-ready datasets for **Power BI** cross-channel sales dashboards, store performance scorecards, inventory turnover analysis, **Customer 360** segments, and inputs to **demand forecasting** models. Dataset refresh is chained after successful Gold and reconciliation stages.

### Step 10 — CI/CD & Deployment

**Azure DevOps + Git** manage source control and automated releases. Pipelines validate and promote ADF ARM templates and Databricks notebooks/jobs/libraries across **Dev → QA → Prod** with approval gates and environment-specific parameters (storage accounts, Key Vault references, Event Hub namespaces).

```mermaid
flowchart TB
    S1[1. Onboard Source Config] --> S2[2. Ingest Bronze]
    S2 --> S3[3. Transform Silver]
    S3 --> S4[4. Unified Model Conform]
    S4 --> S5[5. Curate Gold + SCD2]
    S5 --> S6[6. Incremental MERGE]
    S6 --> S7[7. DQ & Reconciliation]
    S7 --> S8[8. Audit & SLA Log]
    S8 --> S9[9. Power BI Refresh]
    S8 --> S10[10. CI/CD Promote Assets]
```

---

## 9. Unified Retail Data Model – Deep Dive

### Why a Unified Model?

The same commercial concept differs materially per channel. An "order" in POS is a transaction header with line items and tender types; in e-commerce it includes shipping, tax breakdown, and session attribution; in marketplaces it carries platform fees and external order IDs. Without a unified model, each report re-implements mapping logic, producing inconsistent KPIs.

| Concept | POS | E-Commerce | Marketplace | Unified (Target) |
|---|---|---|---|---|
| Transaction ID | `txn_no` | `order_id` | `MarketplaceOrderId` | `order_key` |
| Product | `sku` | `product_id` | `ASIN/FSN` | `product_key` |
| Customer | `loyalty_no` | `email` | `buyer_id` | `customer_key` |
| Amount | `amount` | `grand_total` | `item_price` | `net_amount` |
| Channel | (store) | (web) | (marketplace) | `channel` |
| Timestamp | `sale_dt` | `created_at` | `PurchaseDate` | `order_ts` |

The unified model defines **one canonical schema**; mappings translate each source into it. Shared entities include **Order**, **OrderLine**, **Customer**, **Product**, **Store**, **InventorySnapshot**, **Return**, and **PromotionApplication**.

### Customer 360 Identity Resolution (Key Differentiator)

The same shopper may appear as a loyalty number in-store, an email online, and a buyer ID in a marketplace. Identity resolution in Silver links these into a single `customer_key` using a tiered strategy: **deterministic matches** on normalized email, phone, and loyalty ID take precedence; **probabilistic/fuzzy** matching (e.g., name + postal code) may suggest links requiring steward approval in a future MDM workflow.

Hashed surrogate keys protect PII in Gold while preserving joinability. Attribute tables may retain tokenized contact fields for operational campaigns outside this Lakehouse scope.

```mermaid
flowchart TB
    subgraph Inputs["Channel Identifiers"]
        LID[loyalty_id]
        EM[email]
        PH[phone]
        BUY[buyer_id]
    end

    subgraph Resolve["Identity Resolution (Silver)"]
        NORM[Normalize + dedupe]
        COALESCE[Match priority:<br/>loyalty > email > phone]
        HASH[SHA-256 customer_key]
    end

    subgraph Output["Customer 360"]
        CK[Unified customer_key]
        XCHAN[Cross-channel order history]
    end

    LID --> NORM
    EM --> NORM
    PH --> NORM
    BUY --> NORM
    NORM --> COALESCE --> HASH --> CK --> XCHAN
```

### Mapping Configuration (control DB)

| Column | Description |
|---|---|
| `source_system` | Channel/source this mapping applies to |
| `source_column` | Original column name |
| `target_column` | Unified model column |
| `data_type` | Target type |
| `transform_expr` | Optional Spark SQL expression |
| `is_business_key` | Dedup/merge key flag |
| `is_tracked_scd2` | Triggers SCD2 versioning in Gold |

---

## 10. Batch + Streaming Ingestion Notes

Hybrid ingestion is a defining characteristic of omni-channel retail. Batch paths optimize for completeness and reconciliation; streaming paths optimize for timeliness on digital behavior signals. Both must coexist without forcing duplicate downstream logic.

| Aspect | Batch (ADF) | Streaming (Auto Loader / Structured Streaming) |
|---|---|---|
| Sources | POS, e-comm, marketplace, ERP, CRM, PIM, inventory | Clickstream, mobile app events |
| Trigger | Schedule / event (file arrival) | Continuous / micro-batch |
| Incremental method | Watermark | Checkpoint offsets |
| Delivery guarantee | At-least-once + MERGE → idempotent | Exactly-once via checkpoints |
| Latency | Minutes–hours | Seconds–minutes |
| Lands in | Bronze Delta | Bronze Delta (same layer) |

Both paths converge into the **same Bronze Delta tables** (or channel-specific Bronze tables with identical audit conventions), so downstream Silver/Gold logic is unified regardless of arrival mechanism. Streaming tables require more frequent **`OPTIMIZE`** jobs to mitigate small-file proliferation.

```mermaid
flowchart LR
    subgraph Batch["Batch Path"]
        B ADF --> B Delta Write
    end
    subgraph Stream["Streaming Path"]
        S EH --> S AL --> S Delta Write
    end
    B Delta Write --> BRONZE[(Bronze Delta)]
    S Delta Write --> BRONZE
    BRONZE --> SILVER[Silver Unified Model]
```

---

## 11. Control, Audit & Metadata Framework

The control plane in Azure SQL is the operational **source of truth for pipeline behavior**. It stores what to load, what was loaded, whether loads succeeded, and whether reconciliations passed. Engineers and operators query these tables daily; alerting rules are built on failed statuses and SLA breaches.

### `ctl_source_config`

```sql
CREATE TABLE ctl_source_config (
    source_id        INT IDENTITY PRIMARY KEY,
    source_system    VARCHAR(100),
    channel          VARCHAR(50),        -- STORE | WEB | APP | MARKETPLACE
    load_type        VARCHAR(20),        -- FULL | INCREMENTAL | STREAMING
    watermark_column VARCHAR(100),
    last_watermark   DATETIME2,
    target_path      VARCHAR(400),
    schedule_cron    VARCHAR(50),
    is_active        BIT
);
```

### `ctl_batch_audit`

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

### `ctl_reconciliation`

```sql
CREATE TABLE ctl_reconciliation (
    recon_id      BIGINT IDENTITY PRIMARY KEY,
    batch_id      BIGINT,
    channel       VARCHAR(50),
    check_name    VARCHAR(200),
    source_value  DECIMAL(20,2),
    target_value  DECIMAL(20,2),
    variance      DECIMAL(20,2),
    tolerance     DECIMAL(20,2),
    result        VARCHAR(10),           -- PASS | FAIL
    checked_at    DATETIME2
);
```

Additional tables commonly include **`ctl_mapping`** (column transforms), **`ctl_dq_rules`** (active quality rules), and **`ctl_sla`** (thresholds per pipeline stage). The `batch_id` threads through all layers enabling horizontal traceability from Gold fact rows back to Bronze files and ADF run IDs.

```mermaid
erDiagram
    ctl_source_config ||--o{ ctl_batch_audit : "source_id"
    ctl_batch_audit ||--o{ ctl_reconciliation : "batch_id"
    ctl_source_config ||--o{ ctl_mapping : "source_system"
    ctl_batch_audit {
        bigint batch_id PK
        varchar layer
        bigint rows_read
        varchar status
    }
    ctl_reconciliation {
        bigint recon_id PK
        varchar check_name
        varchar result
    }
```

---

## 12. Key Tables, Schemas & Naming Conventions

### ADLS Folder Layout (Illustrative)

```text
abfss://retail@{storage}.dfs.core.windows.net/
├── bronze/
│   ├── pos/transactions/load_date=YYYY-MM-DD/
│   ├── ecommerce/orders/load_date=YYYY-MM-DD/
│   ├── mobile/events/load_date=YYYY-MM-DD/
│   └── marketplace/orders/load_date=YYYY-MM-DD/
├── silver/
│   ├── unified_orders/
│   ├── unified_customers/
│   └── unified_inventory/
├── gold/
│   ├── fact_sales/
│   ├── fact_inventory/
│   └── dim_customer/
└── quarantine/
    └── silver_rejected/unified_orders/
```

### Naming Conventions

| Object | Convention | Example |
|---|---|---|
| Bronze tables | `{source}_{entity}` | `bronze_pos_transactions` |
| Silver tables | `silver_{entity}` or `unified_{entity}` | `silver_unified_orders` |
| Gold facts | `fact_{subject}` | `fact_sales` |
| Gold dimensions | `dim_{entity}` | `dim_product` |
| Audit columns | Leading underscore | `_batch_id`, `_ingest_ts` |
| Rejected/quarantine | `{table}_rejected` | `silver_unified_orders_rejected` |

### Gold Star Schema (Core Entities)

**Facts:** `fact_sales` (order line grain), `fact_orders` (header grain), `fact_inventory` (SKU-location-date), `fact_returns` (return line grain).

**Dimensions:** `dim_customer`, `dim_product`, `dim_store`, `dim_date`, `dim_promotion`, `dim_supplier` — each with SCD2 columns where applicable.

Surrogate keys are integer or long keys generated sequentially or via hash of business keys plus effective dates; business keys remain immutable identifiers from source or unified model.

---

## 13. Code Samples (ADF, Auto Loader, PySpark, Spark SQL)

### 13.1 Incremental Extract Query (ADF Copy, parameterized)

```sql
SELECT *
FROM dbo.online_orders
WHERE updated_at > '@{activity('GetWatermark').output.firstRow.last_watermark}'
  AND updated_at <= '@{pipeline().TriggerTime}';
```

### 13.2 Auto Loader — Streaming Ingestion to Bronze

```python
from pyspark.sql import functions as F

bronze_stream = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{checkpoint}/schema")
    .load(landing_events_path)
    .withColumn("_ingest_ts", F.current_timestamp())
    .withColumn("_source", F.lit("mobile_app"))
    .withColumn("_channel", F.lit("APP")))

(bronze_stream.writeStream
    .format("delta")
    .option("checkpointLocation", f"{checkpoint}/bronze_events")
    .outputMode("append")
    .trigger(availableNow=True)        # or processingTime="1 minute"
    .start(bronze_events_path))
```

### 13.3 PySpark — Config-Driven Bronze → Silver (Unified Model)

```python
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

def build_silver(spark, source_system, batch_id):
    mapping = load_mapping(spark, source_system)          # from ctl_mapping
    bronze = (spark.read.format("delta").load(bronze_path)
              .filter(F.col("_batch_id") == batch_id))

    exprs = [F.expr(m["transform_expr"] or m["source_column"])
             .cast(m["data_type"]).alias(m["target_column"]) for m in mapping]
    df = bronze.select(*exprs)

    df = (df.withColumn("net_amount", F.round("net_amount", 2))
            .withColumn("channel", F.upper("channel"))
            .na.fill({"quantity": 0}))

    bkeys = [m["target_column"] for m in mapping if m["is_business_key"]]
    w = Window.partitionBy(*bkeys).orderBy(F.col("order_ts").desc())
    df = df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

    tgt = DeltaTable.forPath(spark, silver_path)
    cond = " AND ".join([f"t.{k}=s.{k}" for k in bkeys])
    (tgt.alias("t").merge(df.alias("s"), cond)
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
```

### 13.4 PySpark — Customer 360 Identity Resolution (simplified)

```python
from pyspark.sql import functions as F

def resolve_customer_key(df):
    return (df.withColumn("match_id",
              F.coalesce(F.col("loyalty_id"), F.lower(F.col("email")), F.col("phone")))
            .withColumn("customer_key", F.sha2(F.col("match_id"), 256)))
```

### 13.5 PySpark — SCD Type 2 (Gold dimension)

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

    (dim.alias("t").merge(updates.alias("s"),
        f"t.{business_key}=s.{business_key} AND t.is_current=true")
        .whenMatchedUpdate(condition="t.hash_diff <> s.hash_diff",
            set={"is_current": "false", "end_date": F.current_date()})
        .execute())

    new_versions = (updates.select("s.*")
        .withColumn("is_current", F.lit(True))
        .withColumn("effective_date", F.current_date())
        .withColumn("end_date", F.lit("9999-12-31").cast("date")))
    new_versions.write.format("delta").mode("append").save(dim_path)
```

### 13.6 Spark SQL — Cross-Channel Reconciliation

```sql
WITH src AS (
  SELECT channel, COUNT(*) cnt, SUM(net_amount) amt
  FROM bronze_orders WHERE _batch_id = ${batch_id} GROUP BY channel
),
tgt AS (
  SELECT channel, COUNT(*) cnt, SUM(net_amount) amt
  FROM silver_orders WHERE _batch_id = ${batch_id} GROUP BY channel
)
SELECT s.channel, s.cnt src_cnt, t.cnt tgt_cnt, s.amt src_amt, t.amt tgt_amt,
       CASE WHEN s.cnt=t.cnt AND ABS(s.amt-t.amt) < 1.0 THEN 'PASS' ELSE 'FAIL' END result
FROM src s JOIN tgt t ON s.channel = t.channel;
```

### 13.7 Delta Optimization

```sql
OPTIMIZE gold_fact_sales ZORDER BY (product_key, store_key, date_key);
VACUUM gold_fact_sales RETAIN 168 HOURS;
```

---

## 14. Data Quality & Reconciliation Framework

Data quality is enforced as a **pipeline gate**, not an afterthought. Checks run at Silver (pre-Gold) and Gold (pre-consumption) stages with results persisted to control tables. Severity tiers determine whether failures block downstream stages or merely alert operators.

| Dimension | Example Check | Action on Fail |
|---|---|---|
| Completeness | Source vs target row count per channel | Alert + investigate |
| Accuracy | SUM(net_amount) within tolerance | Alert + block Gold |
| Consistency | FK integrity to dimensions | Quarantine orphans |
| Uniqueness | No duplicate order keys | Dedup / alert |
| Validity | No negative qty, valid dates/status | Quarantine + log |
| Timeliness | Run within SLA; streaming lag in bounds | SLA breach alert |

**Quarantine pattern:** rows failing hard rules go to `*_rejected` Delta tables with a `reject_reason`; clean rows proceed; bad data never corrupts Gold. Stewards may fix upstream sources and replay affected `batch_id` windows.

```mermaid
flowchart TB
    IN[Incoming Silver batch] --> DQ{DQ Rules Engine}
    DQ -->|Pass| MERGE[MERGE to Silver/Gold]
    DQ -->|Fail hard| Q[Quarantine _rejected]
    DQ -->|Fail soft| ALERT[Alert + continue with flag]
    MERGE --> RECON[Reconciliation vs source controls]
    RECON -->|PASS| PBI[Publish / Refresh BI]
    RECON -->|FAIL| BLOCK[Block Gold promotion]
```

---

## 15. Orchestration & Scheduling

Orchestration coordinates batch ingestion, streaming continuity, medallion transforms, quality jobs, audit logging, and BI refresh. ADF typically owns Stage 1 batch ingestion and triggers Databricks jobs for Stages 2–4 via webhooks or Databricks job APIs. Databricks Workflows chain notebook tasks with retry policies and dependency graphs.

```text
Databricks Workflows / ADF Trigger (Scheduled + Event-based)
 │
 ├── Stage 1: ADF Ingestion (All Batch Sources → Bronze)
 ├── Stage 1b: Auto Loader Stream (Events → Bronze)   [continuous]
 │
 ├── Stage 2: Databricks Job (Bronze → Silver, Unified Model + Customer 360)
 │
 ├── Stage 3: Databricks Job (Silver → Gold, Star Schema + SCD2 MERGE)
 │
 ├── Stage 4: Data Quality & Reconciliation Job
 │
 └── Stage 5: Audit/SLA logging to Azure SQL → Alerting → Power BI refresh
```

```mermaid
gantt
    title Nightly Batch Orchestration (Illustrative Timeline)
    dateFormat HH:mm
    axisFormat %H:%M
    section Ingest
    ADF Batch Sources     :ing1, 00:00, 2h
    section Transform
    Bronze to Silver      :t1, after ing1, 2h
    Silver to Gold        :t2, after t1, 1h30m
    section Quality
    DQ and Reconciliation :q1, after t2, 45m
    section Consume
    Power BI Refresh      :p1, after q1, 30m
```

Stages are **dependency-chained**—Gold does not publish if Silver DQ or reconciliation fails. Streaming ingestion runs **continuously** on dedicated job clusters or shared all-purpose clusters with autoscaling policies tuned for micro-batch frequency.

---

## 16. Performance Optimization

Performance tuning spans storage layout, Spark execution plans, cluster sizing, and incremental processing discipline. Retail workloads often exhibit skew (popular SKUs, flagship stores) requiring salting or adaptive query execution settings in Databricks.

| Technique | Purpose | Outcome |
|---|---|---|
| Partitioning (date/channel) | Prune data on read, parallelize writes | Faster reads/writes |
| Caching | Reuse hot dimension/reference data | Reduced recompute |
| Delta Optimize / Z-Order | Compact small files, data skipping | Faster queries |
| Parallel Processing | Process channels concurrently | Higher throughput |
| Incremental + MERGE | Process only changed data | Less data movement |
| Auto Loader checkpointing | Efficient streaming ingestion | Exactly-once, low latency |
| Broadcast joins | Small-dimension joins without shuffle | Faster enrichment |
| Autoscaling clusters | Match compute to workload | Cost + speed balance |

### Tuning Notes

Compact streamed small files regularly (`OPTIMIZE`) — high-frequency events create many tiny files that degrade scan performance. **`ZORDER`** on `product_key`, `store_key`, `date_key` aligns with typical BI filter patterns. Balance streaming micro-batch intervals to control latency vs compaction overhead. Broadcast product/store master dimensions during Silver enrichment joins. Use **`spark.sql.adaptive.enabled`** and monitor shuffle spill metrics in Spark UI for large fact builds.

At **50 million+ records** per nightly cycle—typical during peak season when all channels contribute full-day extracts plus catch-up loads—performance tuning shifts from "best practice" to "SLA survival." The team pre-warms Databricks job clusters before the batch window, increases ADF parallel copy activities within source connection limits, and runs country/channel partitions concurrently in Silver with `spark.sql.shuffle.partitions` tuned per stage. Skew on hero SKUs and flagship stores is mitigated with salting on join keys or AQE skew join hints. Post-peak, clusters scale back down and compaction jobs run during off-peak hours to avoid competing with ingestion. Capacity planning (see Section 27) ties these decisions to measurable SLOs rather than guesswork.

---

## 17. Security & Governance

Security follows defense-in-depth: secrets in Key Vault, least-privilege RBAC on storage and catalogs, managed identities for service auth, and PII minimization in Silver/Gold.

**Azure Key Vault** stores all secrets and connection strings—no plaintext in notebooks or ARM templates. **RBAC** on ADLS Gen2 containers enforces per-layer access (Bronze write for ingestion SPs, Gold read for BI SPs). **Managed Identities** connect ADF and Databricks to ADLS and Event Hubs without embedded credentials.

**PII protection:** customer email/phone masked or tokenized in Silver/Gold; `customer_key` is hashed surrogate. **Lineage & catalog:** Unity Catalog / Purview document datasets, owners, and classifications. **Immutable Bronze** retains raw source-of-truth for compliance replay.

```mermaid
flowchart TB
    subgraph Identity["Identity & Access"]
        MI[Managed Identities]
        RBAC[ADLS RBAC per layer]
        KV[Azure Key Vault secrets]
    end
    subgraph DataProtection["Data Protection"]
        PII[PII tokenization in Silver/Gold]
        ENC[Encryption at rest — ADLS SSE]
    end
    subgraph Governance["Governance"]
        UC[Unity Catalog / Purview]
        LINE[Column lineage]
        POL[Access policies]
    end
    MI --> RBAC
    KV --> MI
    PII --> UC
    LINE --> POL
```

---

## 18. CI/CD & Environment Strategy

CI/CD ensures pipeline code, mappings, and infrastructure templates promote predictably across environments with automated validation and human approval gates for production.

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
    FEAT[Feature Branch] --> PR[Pull Request + Review]
    PR --> MAIN[main branch]
    MAIN --> BUILD[Build & Validate]
    BUILD --> DEV[Deploy DEV]
    DEV --> QA[Deploy QA + Integration Tests]
    QA --> APPROVE{Prod Approval}
    APPROVE --> PROD[Deploy PROD + Smoke Tests]
```

**Parameterization** per environment covers storage account names, Key Vault URIs, Event Hub namespaces, and Databricks workspace URLs. **Databricks** assets deploy via Repos, **Databricks Asset Bundles (DABs)**, or REST API job definitions. **ADF** ARM templates export from the collaboration branch and deploy through Azure DevOps release pipelines. **Testing** includes unit tests for transform functions, mapping validation, and QA reconciliation runs on representative subsets.

**Zero-downtime deployment** in production relies on backward-compatible schema changes, dual-running pipelines during cutover windows, and feature flags in control tables (`is_active`, mapping version columns). New Customer 360 matching rules deploy to QA with full reconciliation on a production snapshot clone; Prod promotion occurs only after stewards sign off on match-rate deltas. Hotfixes follow an expedited PR path but still require smoke tests on a subset of channels before full orchestration triggers. Rollback means redeploying the previous ARM bundle and Databricks job definition—not manually editing Prod notebooks, which would break auditability.

---

## 19. Error Handling, Logging & Alerting

Operational resilience depends on consistent error capture, safe retry semantics, and actionable alerts.

**Try/except** wrappers in Databricks stages write failures to `ctl_batch_audit` with error detail and stack traces truncated to SQL column limits. **ADF retries** use exponential backoff on transient errors (throttling, network blips). **Streaming resilience** replays from last checkpoint offset on failure, preserving exactly-once semantics when downstream MERGE keys are stable.

**Watermark safety:** watermarks are not advanced on failure, enabling safe batch re-runs. **Alerting** routes failures, SLA breaches, and streaming lag to email, Teams, or Azure Monitor action groups. **Quarantine** preserves invalid rows with reasons rather than silent drops.

In production, error handling is tiered by **blast radius**. A single-source ADF copy failure may auto-retry twice and then page the on-call engineer only if the source is on the critical path for Gold publication (e.g., POS for daily sales close). A Silver DQ hard failure blocks Gold for all channels until stewards confirm whether the issue is isolated (one marketplace file) or systemic (bad FX rate table). Streaming pipelines use separate alert thresholds: sustained consumer lag above 15 minutes triggers investigation, while a single micro-batch failure may self-heal on retry without waking anyone at 3 AM.

Structured logging includes `batch_id`, `source_id`, `channel`, Spark stage duration, and row counts at each gate. This enables post-incident timelines that answer "when did we first see bad data" and "which downstream tables were affected" within minutes—a requirement for finance close and GDPR-related audit requests. Runbooks explicitly forbid advancing watermarks or deleting checkpoints until root cause is documented, even under executive pressure to "just refresh the dashboard."

---

## 20. Technology Stack

| Category | Technologies |
|---|---|
| Ingestion / Orchestration | Azure Data Factory (ADF), Databricks Workflows, Event Hubs, Auto Loader |
| Processing | Azure Databricks, PySpark, Spark SQL, Structured Streaming |
| Storage | ADLS Gen2, Delta Lake |
| Serving / Control | Azure SQL Database / Azure Synapse |
| Modeling | Unified Retail Data Model, Star Schema, SCD Type 2, Customer 360 |
| Quality | Data Validation & Reconciliation Frameworks |
| Reporting | Power BI |
| Security | Azure Key Vault, RBAC, Managed Identity |
| DevOps | Azure DevOps, Git, CI/CD Release Pipelines |
| Architecture | Medallion (Bronze / Silver / Gold) |

---

## 21. Key Outcomes & Business Value

| Outcome | Impact |
|---|---|
| Unified **9+ heterogeneous sources** (batch + streaming) | Single Lakehouse, single source of truth |
| **Config-driven unified retail model** | New channel/brand onboarding via config |
| **Customer 360** identity resolution | True single customer view across channels |
| **Cross-channel** sales/inventory analytics | Better merchandising & inventory decisions |
| **SCD Type 2** dimensions | Accurate historical & trend reporting |
| **Real-time + batch** ingestion | Serves both finance (batch) & merchandising (near-real-time) |
| Automated **reconciliation & DQ** | Trusted, audited, accurate data |
| Centralized **audit & SLA** monitoring | Full operational observability |
| Optimized processing (partition/cache/Delta/parallel) | Significantly reduced end-to-end runtime |
| **CI/CD** across environments | Reliable, repeatable releases |

---

## 22. Troubleshooting & Operational Runbook

### Common Issues and Resolutions

**Symptom: ADF incremental load returns zero rows unexpectedly.** Verify `last_watermark` in `ctl_source_config` is not ahead of source data clocks (timezone mismatches are common between UTC pipelines and local store timestamps). Compare watermark column max in source vs control table. If watermark was advanced incorrectly after a partial failure, reset to last known good value and re-run; downstream MERGE idempotency prevents duplicates.

**Symptom: Reconciliation FAIL on row counts but values match.** Often caused by header/footer records, cancelled orders filtered in Silver, or duplicate suppression. Inspect `*_rejected` tables and compare DISTINCT business keys vs raw counts. Align reconciliation queries with Silver dedup rules.

**Symptom: Streaming lag increasing.** Check Event Hub consumer lag metrics, Databricks streaming query progress, and checkpoint directory health. Increase cluster size or reduce micro-batch interval cautiously; run `OPTIMIZE` on Bronze event tables if small-file overhead dominates.

**Symptom: Gold SCD2 duplicate current rows.** Indicates MERGE logic ran twice with different `hash_diff` inputs or missing `is_current = true` filter. Run diagnostic query grouping by `business_key` HAVING SUM(CASE WHEN is_current THEN 1 END) > 1. Repair by closing duplicates per steward procedure and fix transform consistency.

**Symptom: Customer 360 key collisions.** Review normalization (trim, lower email) and priority rules. Collisions may mean distinct individuals sharing household email—document as known limitation or introduce household_key hierarchy.

### Operational Checklist (Daily)

1. Review `ctl_batch_audit` for FAILED or RUNNING rows past SLA.
2. Review `ctl_reconciliation` FAIL entries by channel.
3. Confirm streaming job active and lag within threshold.
4. Verify Power BI refresh succeeded post-Gold.
5. Check ADLS storage growth and compaction job outcomes.

### Replay Procedure (Batch)

1. Identify affected `batch_id` and source_id.
2. Set `last_watermark` to pre-incident value if extract was incomplete.
3. Re-run ADF ingestion for source(s).
4. Re-run Databricks Silver and Gold jobs parameterized by `batch_id`.
5. Re-run reconciliation; confirm PASS before unblocking BI refresh.

---

## 23. Production Scenarios

The following scenarios reflect **real production events** (or realistic composites) encountered operating a global omni-channel retail Lakehouse. Each narrative follows a consistent structure: situation, business impact, detection, resolution, and lessons learned. Together they illustrate why metadata-driven ingestion, idempotent MERGE, quarantine patterns, and control-plane observability are not optional extras—they are what keep the platform trustworthy under stress.

### Scenario 1: Peak Season / Black Friday Load Handling

**Situation.** During the Black Friday through Cyber Monday window, transaction volume across POS, e-commerce, and marketplaces increases **4–6×** versus a typical November week. Mobile app clickstream events spike to **800K+ events per minute** at peak. Nightly batch extracts that normally complete by 04:00 UTC begin arriving late because store systems prioritize transactional throughput over reporting extracts.

**Impact.** Merchandising dashboards lag by six hours on Saturday morning; finance teams cannot reconcile Friday gross sales before the daily flash report. Streaming consumer lag on Event Hubs exceeds 20 minutes, causing digital funnel metrics to undercount sessions. If untreated, inventory ATP views show stale on-hand quantities while sales velocity is at its highest—risking oversell on high-demand SKUs online.

**Detection.** Azure Monitor alerts fire on Event Hub consumer lag and Databricks streaming query `numInputRows` rate drop. `ctl_batch_audit` shows POS and e-commerce Bronze loads exceeding historical P95 duration by 40%. Reconciliation pre-checks flag row-count variance before values diverge. Capacity dashboards (cluster CPU, shuffle spill) trend upward three days before peak based on planned traffic forecasts from the digital team.

**Resolution.** Operations executes the **peak season runbook** prepared in October: Event Hub throughput units scale from 20 to 40; Databricks streaming job moves to a dedicated autoscaling cluster (min 8 workers, max 16); ADF parallel copy activities increase for e-commerce API with negotiated rate-limit bump from platform vendor. Batch orchestration **staggers** non-critical sources (PIM full refresh, historical marketplace returns) to post-peak Tuesday. Silver/Gold jobs run with pre-warmed job clusters and increased shuffle partitions. Finance receives an interim **POS-only flash dataset** from Silver (not Gold) with explicit disclaimer in audit metadata while full cross-channel reconciliation completes.

**Lessons learned.** Peak readiness is a **quarterly exercise**, not a November surprise. Synthetic load tests replay prior-year Black Friday Bronze volumes in QA. The business accepts staged freshness SLAs (streaming vs batch) documented in Section 25. Hero SKU skew joins are pre-optimized with salting before peak, not during incident.

```mermaid
flowchart TB
    subgraph Peak["Black Friday Peak Handling"]
        DET[Detect lag + duration spike]
        SCALE[Scale Event Hub + Databricks]
        STAG[Stagger non-critical loads]
        FLASH[Interim Silver flash report]
        FULL[Full Gold after recon PASS]
    end
    DET --> SCALE --> STAG --> FLASH --> FULL
```

### Scenario 2: Late-Arriving Data / Backfill Scenarios

**Situation.** A regional POS vendor delivers **72 hours of store transactions** on Wednesday that should have arrived incrementally Monday–Tuesday due to a misconfigured SFTP scheduler. E-commerce returns for the same period were already processed in Silver with net amounts finalized. Marketplace settlement files for overlapping orders arrive Thursday with fee adjustments not present in the original extract.

**Impact.** Cross-channel daily sales totals for Monday–Tuesday are understated in Gold. Customer 360 order history shows online purchases without matching in-store visits that occurred the same day. Finance close for the week risks **$2.3M variance** against store control reports if backfill is applied without reconciliation discipline.

**Detection.** Reconciliation job compares Bronze row counts to affiliate control totals and flags **FAIL** on POS channel for affected dates. Watermark analysis shows a gap: `last_watermark` jumped forward while source `max(sale_dt)` still increases when re-queried. Steward dashboard displays quarantine volume unchanged—indicating missing data, not bad data.

**Resolution.** Engineers **do not advance Gold** for affected dates. `last_watermark` resets to pre-gap timestamp per runbook. ADF re-ingests POS files for the 72-hour window with a dedicated `batch_id`. Silver MERGE upserts on `order_key` + `channel` idempotently append missing transactions. Returns already processed are re-evaluated: duplicate `order_key` rows merge-update `net_amount` rather than double-count. Gold rebuild runs parameterized by `date_key` range and `batch_id`. Reconciliation re-runs until PASS; audit log records backfill reason and approver.

**Lessons learned.** Incremental loads must distinguish **late arrival** from **duplicate delivery** using business keys and MERGE semantics. Control tables store `expected_delivery_window` per source where SLAs are contractual. Backfills always trigger targeted reconciliation, never a blind full refresh of Gold facts.

### Scenario 3: Source System Outage and Recovery

**Situation.** The primary e-commerce order API experiences a **6-hour outage** on Sunday during a major promotional campaign. POS and app channels continue operating. Streaming clickstream remains healthy, but order confirmation events tied to checkout completion drop to zero for the WEB channel.

**Impact.** Near-real-time digital conversion dashboards flatline. Batch incremental extract at midnight captures zero new orders despite traffic logs showing carts created. Inventory reservations tied to web orders desync from actual ATP calculations. Marketing attributes campaign spend to zero revenue for the outage window—a misleading signal if not annotated.

**Detection.** ADF copy activity fails with HTTP 503; retry exhaustion marks `ctl_batch_audit.status = FAILED`. Streaming lag is normal, but a **cross-signal alert** compares Event Hub checkout events vs Bronze order inserts and fires when divergence exceeds threshold. Vendor status page confirms API outage; incident bridge opened with e-commerce platform team.

**Resolution.** Data platform **does not fabricate data** or advance watermarks. Failed batch remains retryable with watermark unchanged. After API restoration, e-commerce team confirms backlog flush; ADF runs extended incremental window (`last_watermark` to current) with increased pagination parallelism. Silver/Gold catch-up jobs run with priority queue ahead of lower-priority PIM refresh. Dashboards receive metadata flag `data_quality_note = 'WEB orders delayed due to source outage 2025-11-12 14:00–20:00 UTC'`. Post-incident review validates no duplicate orders via MERGE on `order_key`.

**Lessons learned.** **Dependency mapping** in the runbook lists upstream owners and escalation paths per source. Composite health checks (traffic vs orders) detect "silent failures" where pipelines succeed but extract zero rows. Communication templates pre-approved for BI consumers reduce panic during campaigns.

### Scenario 4: Cross-Border / Multi-Region Data Issues

**Situation.** The retailer operates stores and e-commerce in **US, UK, EU, and APAC**. A pricing promotion goes live simultaneously, but SAP FX rates for GBP/EUR are published **18 hours late** due to treasury system maintenance. UK POS transactions arrive in local currency; Gold USD normalization uses stale rates from the prior day. APAC marketplace files use JPY while internal reporting expects USD at a different cut-off time than treasury.

**Impact.** Global executive dashboard shows UK revenue **8% below** finance's local close numbers. Cross-border inventory transfers double-count in transit for EU warehouses when timezone boundaries on `transfer_ts` differ between SAP and inventory DB extracts. Compliance reporting for EU GDPR requests requires accurate transaction timestamps by region—misaligned UTC conversion creates audit exposure.

**Detection.** Reconciliation FAIL on `SUM(net_amount_usd)` for UK with matching row counts—classic FX symptom. `ctl_fx_rates` audit shows `effective_date` lag. Data stewards in UK escalate via ServiceNow ticket tied to `batch_id`. Compare query joins Bronze local amounts to Gold USD and isolates systematic bias.

**Resolution.** Gold publication **blocked** for USD-dependent facts until FX table refreshed. Treasury publishes corrected rates; Databricks job re-runs Silver enrichment for affected `date_key` and `country_code` only. Timezone normalization rules updated in `ctl_mapping.transform_expr` to use `order_ts AT TIME ZONE store_timezone` consistently. SAP and inventory transfer joins add **±1 day tolerance window** for in-transit status with steward-approved exception logging. GDPR export request handled from Bronze raw timestamps plus Silver normalized fields with lineage documentation.

**Lessons learned.** **Currency and timezone are first-class dimensions**, not afterthought expressions. FX dependency is modeled in orchestration: Gold Stage 3 waits on FX freshness gate. Multi-region rollouts test mapping changes in one country before global deploy.

### Scenario 5: Schema Drift Detection and Handling

**Situation.** The mobile engineering team deploys app version **4.2** adding `loyalty_tier` and renaming `session_id` to `visit_id` in JSON payloads without notifying the data platform. Bronze Auto Loader accepts new columns via schema evolution, but Silver mapping expects `session_id`. E-commerce platform simultaneously adds optional `gift_wrap_fee` column to order API responses.

**Impact.** Silver transform throws `AnalysisException: column session_id not found`—streaming job fails. Batch e-commerce loads succeed in Bronze but **`gift_wrap_fee` is null** in Silver, understating average order value by ~$1.20 on gift-heavy days. Customer 360 session attribution breaks for app channel until fixed.

**Detection.** Streaming job failure alerts within **5 minutes**. `ctl_batch_audit` shows FAILED Silver for APP channel. Schema drift monitor (scheduled notebook comparing Bronze `DESCRIBE TABLE` output to prior day snapshot) flags two new columns and one missing expected column. Contract tests in CI catch rename on next deploy—but production already affected.

**Resolution.** Hotfix mapping rows: add `visit_id → session_id` alias in `transform_expr`; map `gift_wrap_fee → misc_fee` with default 0 for historical rows. Deploy via expedited CI/CD with QA smoke on sample Bronze files. Restart streaming from checkpoint (compatible schema); no checkpoint reset needed. Backfill app events for failed micro-batches using Bronze time travel `VERSION AS OF` for gap window. Post-incident: mobile team added to **schema change CAB**; Event Hub schema registry enforced for breaking changes.

**Lessons learned.** **Schema evolution in Bronze, explicit mapping in Silver** is the correct split—but upstream notification and automated drift detection are mandatory. Breaking changes require versioning in event contracts, not silent renames.

### Scenario 6: Failed Pipeline Recovery and Replay

**Situation.** Databricks Gold job fails at 05:12 UTC during SCD2 MERGE on `dim_customer` due to cluster spot instance preemption. Silver completed successfully; `ctl_batch_audit` shows Gold FAILED with partial MERGE—some partitions written, others not. Watermarks for batch sources were already advanced by ADF on successful Bronze completion.

**Impact.** Power BI refresh blocked—executive morning report delayed. Partial Gold write risks **duplicate `is_current` rows** if job rerun blindly. Downstream ML feature store pipeline skips scheduled run due to dependency failure.

**Detection.** Databricks job failure notification with run URL. `ctl_batch_audit` Gold row shows FAILED; Silver SUCCESS for same `batch_id`. Data quality monitor detects `dim_customer` rows with two `is_current = true` for a sample of keys. Orchestration dependency correctly prevents BI refresh.

**Resolution.** Run diagnostic SQL on affected dimension keys. Execute steward **repair procedure**: close erroneous current rows using documented SQL template. Re-run Gold job with same `batch_id` parameter—MERGE idempotency on facts; SCD2 MERGE designed with `hash_diff` guard prevents duplicate versions when input unchanged. Switch Gold cluster from spot to **on-demand** for remainder of batch window. Confirm reconciliation PASS; unblock Power BI refresh. Post-incident: Gold job moved to job cluster with `azure_attributes.availability = ON_DEMAND_AZURE` for critical path tasks.

**Lessons learned.** **Never advance downstream stage success without atomic batch completion.** Spot instances save cost on non-critical QA workloads but not on Gold SCD2 MERGE in Prod. Replay procedures always keyed on `batch_id`, not calendar date alone.

### Scenario 7: Data Quality Breach in Production

**Situation.** A marketplace partner accidentally resends **November full-history file** instead of incremental delta, containing duplicate orders with slightly modified `item_price` values. POS feed on same day includes **negative quantity lines** from a returns configuration bug at 47 stores. Silver DQ soft rules flag negative qty; hard rule on duplicate `order_key` within batch triggers quarantine.

**Impact.** If quarantine bypassed, Gold revenue could double-count marketplace orders (~**$890K inflation**). Negative qty rows would distort units-sold KPIs and break inventory reconciliation. Finance SOX control requires evidence that bad data did not reach published reports.

**Detection.** Row count reconciliation FAIL: Bronze marketplace rows 3× expected. DQ engine routes **12,400 rows** to `silver_orders_rejected` with `reject_reason = 'DUPLICATE_ORDER_KEY_IN_BATCH'`. Negative qty captured in separate quarantine with store_id list attached to alert. Gold promotion automatically blocked by orchestration gate.

**Resolution.** Marketplace: steward confirms full file error; Bronze files moved to `quarantine/external/`; incremental re-requested from partner API. Silver re-run on clean incremental only. POS: store operations fixes returns config; affected stores identified; replay POS extract for 47 stores only using `store_id` filter parameter. Stewards review quarantine exports; no manual delete from Bronze (immutable audit). SOX ticket documents gate prevented Gold publish; audit trail exported for internal controls team.

**Lessons learned.** **Quarantine + block Gold** is faster and safer than rollback after BI publish. Partner file validation (row count vs trailing average) catches full-file mistakes early. Hard vs soft DQ tiers must be business-signed, not engineer-improvised during incidents.

### Scenario 8: Customer Identity Merge Conflicts (Retail-Specific)

**Situation.** Customer 360 identity resolution links two distinct shoppers—**siblings sharing a household email**—into one `customer_key` because deterministic email match takes priority. Separately, a loyalty merge at CRM incorrectly combines two high-value customers with similar names and zip codes. Gold `dim_customer` shows one profile with **conflicting phone numbers** and combined LTV of $48K that triggers fraud team review.

**Impact.** Marketing sends personalized offers to wrong individual; loyalty points balance incorrect. GDPR erasure request for one sibling risks deleting both histories if keyed incorrectly. Store associates see merged profile in clienteling tool fed from Gold.

**Detection.** Fraud analytics flags abnormal LTV jump. Steward queue receives `identity_conflict` records from probabilistic match review job (weekly). Customer service tickets correlate to duplicate mailings. SQL diagnostic finds one `customer_key` with two distinct `loyalty_id` values marked `is_current` in attribute history.

**Resolution.** Implement **split procedure**: assign new `customer_key` to secondary loyalty_id; re-link orders using order-level identifiers (receipt email override, payment token where available). Mark erroneous merge in `identity_audit` table with reason and approver. Update matching rules: household shared email downgraded to **suggest-only** tier requiring steward approval. CRM team fixes source duplicate; replay CRM incremental with corrected keys. Communicate to marketing to refresh campaign segments.

**Lessons learned.** Deterministic matching maximizes automation but **requires escape hatches** for household email, B2B shared inboxes, and marketplace proxy emails. Identity decisions are auditable events, not silent overwrites. Retail Customer 360 is never 100% automated at global scale.

### Scenario 9: Regulatory / Compliance Audit Requests

**Situation.** Internal audit requests **complete lineage** for Q3 online revenue by region for SOX testing. GDPR data subject access request (DSAR) requires all personal data for a specific customer across channels within **30 days**. State privacy regulator inquiry asks whether deleted customer records persist in analytics layers.

**Impact.** Without prepared lineage, engineering spends **3 weeks** manual tracing. DSAR delay risks regulatory penalty. Incorrect answer on deletion (e.g., claiming Gold has no PII when tokenized emails exist) creates legal exposure.

**Detection.** Not a pipeline failure—request arrives via Legal/Compliance ticket with specific scope and deadline.

**Resolution.** Audit team uses **Purview/Unity Catalog lineage** from Gold `fact_sales` → Silver `unified_orders` → Bronze paths + `batch_id` joins to `ctl_batch_audit` and ADF run IDs. DSAR query runs against Silver/Gold with `customer_key` hash lookup; PII columns exported from CRM Bronze under legal hold process; deletion verified in source systems with Lakehouse **anonymization job** (replace PII with null, retain aggregate facts per legal guidance). Documentation confirms Bronze retention policy (7 years raw) vs Gold tokenization policy. Audit package delivered as PDF + SQL scripts + control table exports.

**Lessons learned.** **Lineage and batch_id tracing must be demo-ready before audit**, not built under deadline. Legal, compliance, and data platform agree on DSAR playbook annually. Immutable Bronze supports audit; Gold minimizes PII by design.

### Scenario 10: Performance Degradation Under 50M+ Records

**Situation.** Normal nightly volume is **28–35M** fact rows. A acquisition adds **legacy brand historical load** (22M rows one-time) atop peak season traffic, pushing Silver transform to **57M rows**. Job duration crosses 6-hour SLA; shuffle spill appears on `order_line` enrichment join; ADLS small files multiply after streaming-heavy weekend.

**Impact.** Gold unavailable for morning BI refresh third day in row. Cluster costs spike 2× from extended runtime and repeated failed retry attempts. Stewards manually run extracts for one channel to feed emergency Excel reports—undermining platform trust.

**Detection.** `ctl_batch_audit` duration trend alert breaches P95 + 25%. Spark UI shows **single stage consuming 70%** of task time on skewed join. Azure Cost Management flags Databricks DBU anomaly. File count metric on `bronze_events` exceeds 500K files.

**Resolution.** Immediate: increase shuffle partitions; enable AQE skew join; salt hot `product_key` values on join. Run `OPTIMIZE` on Bronze event tables with `ZORDER BY (event_date, channel)`. Split one-time historical load into **10 partitioned batch jobs** by `date_key` month. Long-term: right-size job cluster SKU; schedule historical backfill off-peak; add pre-enrichment aggregate step for order lines before wide join. Document capacity headroom in Section 27.

**Lessons learned.** **Volume surprises need job splitting and file compaction discipline**, not only bigger clusters. Performance SLOs tracked per stage enable proactive tuning before consecutive SLA misses.

### Scenario 11: Zero-Downtime Deployment Scenarios

**Situation.** Engineering must deploy **new promotion attribution logic** in Silver and an updated Customer 360 matching priority rule during **active trading week**—no maintenance window available. Concurrently, CI/CD pipeline promotes ADF ARM template with new linked service parameterization.

**Impact.** Bad deploy could misallocate campaign revenue across channels or merge customers incorrectly—high visibility failures. Rollback must complete within minutes if reconciliation detects variance beyond tolerance.

**Detection.** QA environment runs parallel pipeline on **Prod snapshot clone** (masked) with new logic; reconciliation delta within 0.3% tolerance signed by merchandising steward. Prod deploy uses blue-green pattern: new Databricks job definition `silver_v2` runs shadow mode writing to `silver_orders_staging` while Prod `silver_v2` remains serving Gold from `silver_orders`. Compare job flags rows changed by new logic without publishing.

**Resolution.** Shadow run PASS → orchestration flips `ctl_source_config.active_transform_version = 2` at 02:00 UTC low-traffic window. Gold rebuild from new Silver; reconciliation PASS → BI refresh. If FAIL, flip version flag back to 1 within 15 minutes—no ARM rollback needed. ADF deploy uses slot-style parameter override tested in QA. Post-deploy smoke: row counts, sample KPIs, streaming job health.

**Lessons learned.** **Feature flags in control tables** beat big-bang notebook swaps. Shadow pipelines and staging tables enable safe validation. Zero-downtime does not mean zero risk—it means controlled, reversible change with automated gates.

### Production Scenario Comparison (Quick Reference)

| Scenario | Primary Detection Signal | Gold Blocked? | Typical Recovery Time |
|---|---|---|---|
| Black Friday peak | Lag, duration P95 breach | Partial (staged) | 2–6 hours |
| Late-arriving data | Recon FAIL, watermark gap | Yes | 4–8 hours |
| Source outage | ADF failure, zero-row anomaly | Yes (channel) | After source restore |
| Cross-border FX/timezone | USD recon FAIL, rate lag | Yes | 2–4 hours |
| Schema drift | Job failure, drift monitor | Yes (channel) | 1–3 hours |
| Pipeline replay | Partial MERGE, audit FAILED | Yes | 1–2 hours |
| DQ breach | Quarantine volume spike | Yes | 2–12 hours |
| Identity merge conflict | Steward queue, fraud flag | Selective fix | 1–5 days |
| Compliance audit | Legal ticket | N/A | 1–3 weeks (prep) |
| 50M+ degradation | Duration trend, shuffle spill | Yes | Same day tuning |
| Zero-downtime deploy | Shadow recon delta | Until flip PASS | Minutes rollback |

---

## 24. Production Readiness Checklist

Before declaring the Lakehouse production-ready—or before each major release window—engineering and operations validate the following. This checklist complements Section 22 daily operations and is signed by data engineering lead and platform owner.

**Infrastructure & Security.** ADLS containers and RBAC roles verified per environment; Key Vault secrets rotated within policy; managed identities assigned to ADF and Databricks; Event Hub namespaces sized for P95 peak with headroom; network private endpoints tested from Databricks clusters; Unity Catalog/Purview lineage populated for Gold datasets.

**Control Plane.** All in-scope sources registered in `ctl_source_config` with correct watermarks, schedules, and `is_active` flags; `ctl_mapping` complete for each channel with steward sign-off; reconciliation rules and tolerances documented per channel; DQ hard/soft rules approved by finance for revenue fields; `ctl_batch_audit` and alerting wired to on-call rotation.

**Pipeline Behavior.** End-to-end dry run in QA with production-volume subset; idempotent MERGE verified via intentional double-run test; watermark non-advance on failure confirmed; quarantine tables exist and populate on injected bad data; streaming checkpoint recovery tested; backfill runbook executed once in QA for at least one channel.

**Observability & Operations.** Dashboards for batch duration, recon status, streaming lag, and ADLS growth; PagerDuty/Teams integration tested; incident playbooks (Section 26) accessible to on-call; replay procedure executed in QA within last quarter; SOX/GDPR lineage export demo completed with compliance stakeholder.

**Performance & Cost.** Cluster policies enforce autoscale bounds; OPTIMIZE/VACUUM schedules defined; peak season scale plan documented; cost alerts configured on Databricks and ADLS; 50M+ row test or extrapolation documented in capacity plan (Section 27).

**Release & Governance.** CI/CD approval gates enforced for Prod; rollback tested for last deployment; schema change CAB includes channel IT representatives; BI team notified of SLA/SLO expectations (Section 25).

---

## 25. SLA & SLO Definitions

Service Level Agreements (SLAs) are **contractual or executive commitments** to business stakeholders. Service Level Objectives (SLOs) are **internal measurable targets** that provide buffer before SLA breach. The retail Lakehouse uses both: SLOs trigger proactive alerts; SLAs trigger escalation to leadership.

| Metric | SLO (Internal) | SLA (Business-Facing) | Measurement |
|---|---|---|---|
| Batch Gold availability | Gold publish by **05:30 UTC** daily | Executive dashboards refreshed by **07:00 UTC** local | `ctl_batch_audit` Gold SUCCESS timestamp |
| Streaming digital events | **95%** of hours with lag < **5 min** | Campaign dashboard freshness < **15 min** P95 | Event Hub consumer lag |
| Reconciliation pass rate | **100%** channels PASS before Gold | Finance close datasets PASS **100%** | `ctl_reconciliation.result` |
| Data quality hard failures | **0** unreviewed quarantine publishes | **0** Gold publish with open hard DQ | Orchestration gate logs |
| Incident acknowledgment | On-call ack **15 min** | Status update to stakeholders **60 min** | Incident ticket timestamps |
| Planned downtime | CI/CD deploy window **02:00–04:00 UTC** | No user-visible outage (zero-downtime deploy) | Change calendar |

**Example SLA narrative for stakeholders:** "Cross-channel sales Gold dataset for calendar day D is available by 07:00 UTC on D+1, reconciled to source control totals within ±0.1% on net revenue per channel, with audit `batch_id` traceable for SOX requests."

**Example SLO error budget:** If streaming lag exceeds 5 minutes for more than 5% of hours in a month, the team pauses non-critical feature deploys and conducts compaction/cluster review—consuming monthly **reliability budget** before SLA misses accumulate.

---

## 26. Incident Response Playbooks

Brief playbooks for on-call engineers. Expand in enterprise incident tool (ServiceNow/PagerDuty) with direct links to runbooks.

**P1 – Gold Not Published by SLO Deadline.** Confirm orchestration stage failed vs still running. Check `ctl_batch_audit` latest statuses per layer. If reconciliation FAIL, do not force BI refresh—identify channel and variance. If cluster failure, rerun failed stage with same `batch_id`. Notify BI and finance via template message. Escalate to engineering lead if not resolved within 60 minutes.

**P1 – Reconciliation Variance > Tolerance.** Capture `batch_id`, channel, check_name, source vs target values. Compare Bronze vs Silver row counts and DISTINCT business keys. Inspect quarantine tables. If FX-related, verify `ctl_fx_rates`. Block Gold if not already blocked. Engage channel steward and source IT if upstream issue.

**P2 – Streaming Lag Sustained.** Check Event Hub metrics and Databricks streaming query status. Verify checkpoint path accessible. Scale cluster or reduce micro-batch interval per runbook. Run OPTIMIZE if small-file count elevated. Page only if lag exceeds SLA threshold duration.

**P2 – Schema Drift / Silver Failure.** Identify failing column from stack trace. Compare Bronze schema to mapping. Apply hotfix mapping in Dev → QA → Prod expedited path. Restart streaming if applicable. Log schema incident for CAB follow-up.

**P3 – Customer Identity Conflict.** Route to steward queue; do not auto-split in Prod without approval. Document affected `customer_key` and orders. Marketing pause on affected segments if requested by privacy team.

**Post-Incident.** Blameless review within 5 business days; update runbook if new detection or resolution step identified; track action items in backlog with owner.

---

## 27. Capacity Planning Notes

Capacity planning aligns **compute, storage, and network** with seasonal retail patterns and channel growth. Baseline assumptions: **28–35M** Silver order lines per nightly cycle, **+40%** headroom for peak, streaming **500K events/min** sustained with burst to **800K**.

**Compute.** Databricks job clusters sized from Spark UI historical metrics: Bronze→Silver typically **2–2.5 hours** on 8-worker DSv3 equivalent; Gold **1–1.5 hours**. Peak season adds pre-warmed clusters and raises max workers from 8 to 16 for Silver. Streaming uses dedicated autoscale policy separate from batch to prevent resource contention.

**Storage.** ADLS growth ~**1.2 TB/month** Bronze, **400 GB/month** Silver/Gold combined; Bronze retention 7 years (compliance) with lifecycle tiering to cool/archive after 90 days for raw event partitions. Monitor file count—not just bytes—on streaming paths; compaction weekly minimum.

**Network & Integration.** ADF parallel copy limited by source API rate limits (e-commerce **10 req/s** contract); plan acquisition onboarding against connection pool. Event Hub TU scaled quarterly based on ingress trends.

**50M+ records.** Add **25–35%** duration buffer; increase shuffle partitions proportionally; consider splitting historical backfills from incremental nightly path. Review quarterly with finance calendar (peak weeks, new store openings, brand launches).

---

## 28. Cost Optimization in Production

Cost optimization balances **reliability during peak** with efficient baseline spend.

**Databricks.** Use job clusters with autoscale off during steady nightly window once duration stable; avoid all-purpose clusters for scheduled batch. Spot instances acceptable for QA and non-critical compaction; **not** for Gold SCD2 MERGE. Right-size after profiling—over-provisioned memory wastes DBUs. Schedule OPTIMIZE/VACUUM off-peak to avoid competing with ingestion.

**ADLS.** Lifecycle policies move old Bronze event partitions to cool storage; delete orphaned test paths via automated janitor notebook. Compact small files to reduce LIST/GET transaction costs on streaming directories.

**ADF.** Consolidate copy activities where source allows; use data flow only when necessary—Copy Activity + Databricks transform is cheaper for large volumes. Monitor pipeline activity run counts during incident retry storms; cap retries to prevent cost spirals.

**Event Hubs.** Scale TU down post-peak with monitoring window; use capture to ADLS for replay instead of over-provisioning retention in hub.

**Observability ROI.** Investment in reconciliation and quarantine prevents expensive BI rollback incidents and manual steward weeks—treat DQ gates as cost avoidance, not overhead.

| Area | Cost Risk | Mitigation |
|---|---|---|
| Streaming small files | High LIST/scan cost | Weekly OPTIMIZE, auto compaction job |
| Spot preemption on Gold | Retry DBU waste | On-demand for critical MERGE stages |
| Over-parallel ADF | Source throttling + rerun cost | Respect rate limits in config |
| Bronze retention | Storage creep | Tiering + legal-hold exceptions only |

---

## 29. Real-World Interview Talking Points

Use these narratives to explain the project concisely in interviews—adjust numbers to your NDA comfort.

**Elevator pitch (30 seconds).** "I built an Azure Lakehouse for a global retailer consolidating nine plus channels—POS, web, app, marketplaces, ERP—into a medallion architecture. ADF and Event Hubs ingest batch and streaming data; Databricks harmonizes to a unified retail model with Customer 360 and SCD2 dimensions; Gold feeds Power BI with automated reconciliation and batch-level audit."

**Architecture decision (why medallion).** "We kept raw fidelity in Bronze for audit and replay, conformed channel-specific chaos in Silver with a metadata-driven mapping framework, and published star-schema Gold only after DQ and reconciliation passed—so finance trusted numbers and digital teams still got near-real-time signals."

**Hard problem (identity resolution).** "The same customer appeared as loyalty ID in-store, email online, and opaque marketplace buyer ID. I implemented tiered deterministic matching with hashed surrogate keys in Gold, steward review for conflicts, and quarantine—not silent wrong merges—when household emails collided."

**Scale & performance.** "Peak season pushed us past 50 million rows nightly. We tuned partitioning, Z-Order, skew joins, staggered non-critical loads, and pre-warmed clusters—keeping Gold within SLA when Black Friday volume spiked 4–6×."

**Production maturity.** "Watermarks never advance on failure; every row traces to `batch_id`; replay is parameterized and idempotent via Delta MERGE. I can walk through a reconciliation failure, Gold block, root cause, and safe replay—that's what production-grade means versus demo pipelines."

**Business value.** "Unified cross-channel sales and inventory views replaced spreadsheet stitching; new marketplace onboarding dropped from weeks to config rows; Customer 360 enabled segmentation; automated recon reduced finance close challenges."

**Compliance angle.** "Immutable Bronze, PII tokenization in Gold, Purview lineage, and DSAR playbooks—we could answer audit and GDPR requests from control metadata without three weeks of manual tracing."

---

## 30. Glossary

| Term | Meaning |
|---|---|
| **Medallion Architecture** | Bronze (raw) → Silver (clean) → Gold (curated) layering |
| **Unified Retail Model** | Canonical schema harmonizing all channels |
| **Customer 360** | Single unified view of a customer across all channels |
| **SCD Type 2** | Dimension pattern preserving full history via versioned rows |
| **Watermark** | Marker (e.g., max updated_at) for incremental batch loads |
| **Checkpoint** | Stored streaming offset enabling exactly-once replay |
| **Auto Loader** | Databricks incremental file/event ingestion with checkpointing |
| **MERGE / Upsert** | Insert-or-update; basis of idempotent loads |
| **Delta Lake** | ACID + time travel + schema enforcement on the data lake |
| **Quarantine** | Isolating invalid rows for review instead of dropping |
| **batch_id** | Identifier tracing a run end-to-end across all layers |
| **Z-Order** | Delta clustering technique improving data skipping |
| **ATP** | Available-to-promise inventory metric |
| **PIM** | Product Information Management master system |

---

*Document version: Production reference — expanded end-to-end Lakehouse documentation for Omni-Channel Retail Analytics.*
