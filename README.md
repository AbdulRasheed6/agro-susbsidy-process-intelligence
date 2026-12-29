# Agro-subsidy process intelligence: EU CAP subsidy lakehouse

A data platform that turns annual EU Common Agricultural Policy (CAP) payment files from **Spain, Germany and Ireland (2023 and 2024)** into one reconciled, analysis-ready star schema, with a dashboard and a findings deck on top.

**Contents:** [Problem](#problem-statement) · [Architecture](#architecture) · [Data model](#data-model) · [Repository layout](#repository-layout) · [How to run](#how-to-run) · [Data quality](#data-quality-and-reconciliation) · [Results](#results) · [Limitations](#limitations) · [Documents](#documents)

## Problem statement

Each country publishes the same EU programme in a different shape:

- different fund columns and intervention-code conventions in each file;
- 1,184,373 beneficiary records and no shared legal-entity identifier;
- 68 intervention codes, 17 of them legacy codes that overlap with current ones;
- placeholder values (for example `N/A`, `UNKNOWN`) inside payment rows;
- municipality fields that cannot be compared across countries.

As published, the files cannot answer simple policy questions: where did the money go, who pays (EU or national funds), how concentrated are payments, and what changed between years. This project builds one governed model that answers them, and makes every number traceable to its source file.

## What it delivers

- An offline **MinIO** lakehouse (raw, bronze, silver) built with Docker and Spark.
- A **publisher** that copies finished Silver datasets into a Databricks landing Volume, with size verification and a refusal to overwrite.
- **Databricks** Lakeflow Spark Declarative Pipelines: Silver (Auto Loader, one table per country) and Gold (Kimball star schema), orchestrated by one Job with reconciliation checks.
- 15 governed reporting views, an AI/BI dashboard, and a findings deck.

## Architecture

```mermaid
flowchart LR
  subgraph MINIO["MinIO (offline, local Docker)"]
    SRC["Country platforms"] --> RAW["Raw"] --> BRZ["Bronze"] --> SLV["Silver (cleaned Parquet)"]
  end
  SLV -->|"publisher: Docker + Databricks CLI"| LND
  subgraph DBX["Databricks, Unity Catalog"]
    LND["Landing Volume"] --> SD["Silver Delta<br/>Pipeline A"]
    SD --> C1{{"check 1"}} --> GOLD["Gold star schema<br/>Pipeline B"]
    GOLD --> C2{{"check 2"}} --> RPT["Reporting views"] --> DASH["AI/BI dashboard"]
    SD --> SQ[("silver_quarantine")]
    GOLD --> GQ[("fact_subsidy_quarantine")]
  end
```

| Layer | Where | What happens |
| --- | --- | --- |
| Raw | MinIO | Files as received |
| Bronze | MinIO | Light enrichment |
| Silver | MinIO (Parquet, `COUNTRY/YEAR_SILVER/`) | Data cleaning |
| Landing | Databricks Volume `eu_cap_subsidy.silver.silver_landing` | Published copy of Silver; never edited in place |
| Silver Delta | `eu_cap_subsidy.silver` | Auto Loader, one streaming table per country; placeholder rows go to `silver_quarantine` |
| Gold | `eu_cap_subsidy.gold` | Dimensions and fact table; unmappable codes go to quarantine |
| Reporting | `eu_cap_subsidy.reporting` | 15 views and the dashboard; no beneficiary names |

Check 1 compares landing with Silver plus quarantine. Check 2 compares Silver with Gold plus quarantine. Either one fails the Job on a mismatch. The full design is in [`docs/EU CAP subsidy lakehouse architecture design.md`](docs/EU%20CAP%20subsidy%20lakehouse%20architecture%20design.md).

## Data model

Kimball star schema, one fact table at payment grain: beneficiary, scheme, municipality, country, year.

```mermaid
erDiagram
  dim_beneficiary ||--o{ fact_subsidy : "beneficiary key"
  dim_scheme ||--o{ fact_subsidy : "scheme key"
  dim_scheme ||--o{ fact_subsidy_quarantine : "none mapped"
  fact_subsidy {
    bigint beneficiary_key
    bigint scheme_key
    string country
    int year
    string municipality
    decimal eagf_amount
    decimal eafrd_amount
    decimal national_cofunding_amount
  }
  dim_beneficiary {
    bigint beneficiary_key
    string country
    string normalised_name
  }
  dim_scheme {
    string canonical_code
    string level_1
    string level_2
    boolean is_agricultural_support
    boolean is_legacy
    string replaced_by
  }
```

- **Net payment** is EAGF + EAFRD + national co-funding. Negative amounts are recoveries and are kept.
- **Beneficiary identity** is country plus a normalised name. It is an analytical identity, not a verified legal entity.
- **`dim_scheme`** is built from a 68-code registry and a crosswalk table of source labels. Legacy and current codes share `level_1` and `level_2`, and `replaced_by` links an old code to its successor, so nothing is double counted.
- **`level_2`** supports finer analysis, for example per hectare once farm area per beneficiary is available.

## Repository layout

```
.
├── README.md
├── configs/                      # MinIO access policies (ingestion, transfom, publishing)
├── env/                          # 
.env files (secrets are not committed)
├── notebooks/                    # bronze and silver experiments
├── docs/
│   ├── EU CAP subsidy lakehouse architecture design.md  # architecture design
│ └── slides/                   # findings deck (PPTX)
└── src/
    ├── utils/                    # config, logger, MinIO client
    └── pipelines/
        ├── ingestion/            # download, stage, ingest
        ├── transformation/       # bronze to silver
        ├── publishing/           # MinIO Silver to Databricks landing Volume
        └── eu_cap_lakehouse/     # Databricks code
            ├── silver/           # Pipeline A: Auto Loader ingestion
            ├── gold/             # Pipeline B: registry, crosswalk, dimensions, fact
            ├── job_task/         # reconciliation SQL
            ├── validate_crosswalk.py  # crosswalk validator
            └── EU CAP Subsidy Dashboard.lvdash.json  # dashboard export
```

## How to run

### Prerequisites
Docker Desktop, a Databricks workspace (developed on the Free Edition), and a Databricks access token. Real keys and the token live in `env/.env.*`, which is excluded from Git.

### 1. Local lakehouse (MinIO managed by Silo )
0. Download the Spark jars (once). The Spark image needs four jar files that are not stored in Git (they are large and git-ignored), so on a fresh clone `docker build` fails on the first `COPY` until they exist. Download them before the first `docker compose up`:

   ```
   mkdir -p jars
   curl -fL -o hadoop-aws.jar \
     https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar
   curl -fL -o aws-java-sdk-bundle.jar \
     https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
   curl -fL -o jars/delta-spark_2.12-3.2.0.jar \
     https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar
   curl -fL -o jars/delta-storage-3.2.0.jar \
     https://repo1.maven.org/maven2/io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar
   ```

   The versions match the base image (Spark 3.5.2, Hadoop 3.3.4). Keep the file names and locations exactly as above, because the Dockerfile copies them by name.
1. Start the infrastructure: `docker compose up -d`
2. Create the MinIO buckets and users:
   `docker compose -f docker-compose.admin.yml run --rm admin-job python3 scripts/setup_minio.py`
3. Create the access policies with the MinIO client:
   ```
   docker run --rm -it --network lakehouse-net -v ${PWD}:/work --entrypoint=/bin/sh minio/mcli
   mcli alias set local http://lakehouse-minio:9000 <admin-user> <admin-password>
   mcli admin policy create local ingestion-policy /work/configs/policies/ingestion-policy.json
   mcli admin policy create local transformation-policy /work/configs/policies/transform-policy.json
   mcli admin policy create local publishing-policy /work/configs/policies/publishing-policy.json
   mcli admin policy create local analytics-policy /work/configs/policies/analytics-policy.json
   mcli admin user add local ingestion-user <password>
   mcli admin policy attach local ingestion-policy --user ingestion-user
   mcli admin user add local transform-user <password>
   mcli admin policy attach local transformation-policy --user transform-user
   mcli admin user add local publishing-user <password>
   mcli admin policy attach local publishing-policy --user publishing-user
   mcli admin policy add local analytics-user <password>
   mcli admin policy attach local analytics-policy --user analytics-user

   ```
4. Optional: check Spark with MinIO and the access policies: `docker compose -f docker-compose.test.yml up`
5. Download, stage and ingest:
   ```
   docker compose -f docker-compose.ingestion.yml run --rm ingestion-job bash
   python3 src/pipelines/ingestion/download_and_stage.py
   python3 src/pipelines/ingestion/ingestion_pipeline.py
   ```
6. Raw to Bronze to Silver:
   ```
   docker compose -f docker-compose.transform.yml run --rm transform-job bash
   python3 src/pipelines/transformation/bronze_to_silver_transformer.py
   ```
7. Notebooks (optional): `docker compose -f docker-compose.notebook.yml up -d`, find the token with `docker logs notebook-job`, and open port 8899. For the analytics notebook, set `HOST_NAME=spark-test-analytics`, `NOTEBOOK_ENV_FILE=./env/.env.analytivs`, `ENV_PATH=/opt/spark-app/env/.env.admin` and `STAGE=analytics` before `docker compose -f docker-compose.notebook.yml up -d`.

### 2. Publish Silver to Databricks
1. Put `DATABRICKS_HOST`, `DATABRICKS_TOKEN` and `DATABRICKS_VOLUME_PATH` in `env/.env.publisher`.
2. Build and start the publisher:
   ```
   docker compose -f src/pipelines/publishing/docker-compose.yml build
   docker compose -f src/pipelines/publishing/docker-compose.yml up -d
   docker exec -it publisher-job bash
   ```
3. Check the login: `databricks current-user me`
4. Publish one dataset at a time: `python -m src.pipelines.publishing.silver_publisher IRELAND_2023`

The publisher copies the files for that dataset to the landing Volume (`<COUNTRY>/<YEAR>_SILVER/`) and then checks every file name and size. It refuses to publish into a folder that already has files, and never starts a pipeline. `--force` only repairs a partial upload. Auto Loader does not reprocess changed files, so a correction must be a new file.

### 3. Databricks pipelines
1. Create the catalog objects: schemas `silver`, `gold` and `reporting` in `eu_cap_subsidy`, and the Volume `silver_landing` in `silver`.
2. Create two triggered pipelines:
   - **Pipeline A**: source `src/pipelines/eu_cap_lakehouse/silver/silver_ingestion.py`, default schema `silver`.
   - **Pipeline B**: source folder `src/pipelines/eu_cap_lakehouse/gold`, default schema `gold`.
3. Create one Job with four tasks in order: Silver ingestion, `reconcile_landing_to_silver.sql`, Gold, `reconcile_gold_against_silver.sql`.
4. Run the Job and read both reconciliation results.
5. Create the reporting views, then import the dashboard from `EU CAP Subsidy Dashboard.lvdash.json` in the pipeline folder.

Interface labels in Databricks change often; follow the intent of each step rather than exact button names.

## Data quality and reconciliation

| Control | Rule |
| --- | --- |
| Silver quarantine | Placeholder beneficiary or intervention code is held back with a reason and source file (126,389 rows; 125,557 are Ireland 2023, essentially EUR 0) |
| Gold quarantine | Intervention code with no canonical mapping (currently empty) |
| Schema safety | New columns in a landing file stop the Silver update (`failOnNewColumns`); configured, not yet run |
| Landing to Silver | Rows and amounts equal Silver plus quarantine, within EUR 1.0 |
| Silver to Gold | Rows and amounts equal fact plus quarantine; latest run 6/6 OK, largest difference EUR 0.009 |

## Results

2024 figures, net EUR, from the Gold layer (agricultural schemes only unless stated):

- Agricultural schemes paid **EUR 15,165.0m**, 93.4% of EUR 16,230.9m across all schemes. Spain is the largest at EUR 7,248.4m.
- Payment concentration among identified beneficiaries is highest in Spain: the top 10% took 60.6% (Gini 0.741), against 54.0% in Germany (0.662) and 38.5% in Ireland (0.517).
- Ireland's agricultural payments rose 31.8%. National co-funding first appears in the 2024 files for both Ireland and Germany; the cause cannot be established from the data. Counting EU funds only, Ireland's rise is 12.2%.

These are descriptive statistics on reported payments. They are not a measure of policy effectiveness, fairness, or income inequality. 

## Limitations

- Beneficiary identity is a normalised name, so name matching can merge or split real entities.
- Disclosure rules and thresholds differ by country, and no per-hectare or farm-size normalisation is possible.
- Municipalities are not comparable across countries.
- No per-hectare analysis yet: farm area per beneficiary is not in the data.
 
## Documents

- [Architecture design](docs/EU%20CAP%20subsidy%20lakehouse%20architecture%20design.md)
- [Findings deck (PPTX)](docs/slides/EU%20CAP%20subsidy%20allocation%20intelligence.pptx)
- Dashboard export: `src/pipelines/eu_cap_lakehouse/EU CAP Subsidy Dashboard.lvdash.json`


## Disclaimer

Independent portfolio project using public data. It is not affiliated with or endorsed by any institution.
