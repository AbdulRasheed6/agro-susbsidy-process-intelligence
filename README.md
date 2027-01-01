
# EU CAP Subsidy Allocation Intelligence

*Building a data platform to understand how European agricultural subsidies are distributed.*

This project is an end-to-end data engineering and analytics platform that processes public payment data published under the European Union's Common Agricultural Policy (CAP) for **Spain, Germany and Ireland (2023 and 2024)** and turns it into one reconciled, analysis-ready star schema, with a dashboard and a findings deck on top.

It answers one question:

> **Who receives agricultural subsidies, how are public funds distributed, and how concentrated are these payments across beneficiaries, countries and funding schemes?**

Each member state publishes its data with different schemas, formats, intervention codes and reporting conventions, which makes cross-country comparison difficult. This platform standardises those national records into a single analytical model and keeps every number traceable to its source file.

### Objectives
- **Distribution analysis:** how payments are distributed across beneficiaries, countries and intervention schemes.
- **Beneficiary concentration:** the Gini coefficient, Lorenz curve, top-beneficiary shares and percentiles.
- **Cross-country comparison:** one consistent structure for comparing allocation across countries and years.
- **Scheme-level analysis:** how funding splits across support interventions and policy categories, and between EU and national funds.
- **Data quality and transparency:** unmapped, placeholder or inconsistent records are quarantined with the reason and source file, and every stage is reconciled.

Not in scope: judging policy effectiveness or fairness, or simulating alternative allocation rules. The results are descriptive statistics on reported payments.

### Coverage and status
- **Data:** Spain, Germany and Ireland, 2023 and 2024. The design accepts further years and countries.
- **Status:** ingestion, standardisation, the Gold model, reconciliation, the dashboard and the findings deck are built. The Databricks pipelines are deployed from a bundle, and CI checks every change. Manual, and manual, approval-gated CD has been successfully tested through GitHub Actions.
  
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
- **Stack:** Python; MinIO-compatible object storage (Silo) in Docker; Apache Spark and Delta Lake; Databricks Lakeflow Spark Declarative Pipelines with Auto Loader; a Declarative Automation Bundle for the pipelines and Job; GitHub Actions for CI and approval-gated CD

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

Kimball star schema. The fact table is aggregated at beneficiary, scheme, municipality, country and year grain. Multiple source payment records at this grain are aggregated, with their amounts summed and their number retained in `payment_count`.

```mermaid
erDiagram
  dim_beneficiary ||--o{ fact_subsidy : "beneficiary key"
  dim_scheme ||--o{ fact_subsidy : "scheme key"
  dim_scheme ||--o{ fact_subsidy_quarantine : "none mapped"
    fact_subsidy {
    bigint fact_subsidy_key
    bigint beneficiary_key
    bigint scheme_key
    string country
    int year
    string municipality
    decimal total_eagf_income_support
    decimal total_eafrd_income_support
    decimal national_cofunding_amount
    bigint payment_count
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
├── Dockerfile, docker-compose*.yml, requirements*.txt, pyproject.toml
├── .github/workflows/            # CI and CD workflows (ci.yml, cd.yml)
├── configs/policies/             # MinIO access policies (ingestion, transform, publishing, analytics)
├── env/                          # per-stage .env files (git-ignored) and .example templates
├── scripts/                      # first-time MinIO setup (admin)
├── tests/                        # unit tests and MinIO access tests used by CI
├── notebooks/                    # bronze and silver experiments
├── docs/
│   ├── EU CAP subsidy lakehouse architecture design.md  # architecture design
│   └── slides/                   # findings deck (PPTX)
└── src/
    ├── utils/                    # config, logger, MinIO client
    └── pipelines/
        ├── ingestion/            # download, stage, ingest
        ├── transformation/       # bronze to silver
        ├── publishing/           # MinIO Silver to Databricks landing Volume
        └── eu_cap_lakehouse/     # Databricks code
            ├── databricks.yml    # bundle: two pipelines and the job
            ├── silver/           # Pipeline A: Auto Loader ingestion
            ├── gold/             # Pipeline B: registry, crosswalk, dimensions, fact
            ├── job_task/         # reconciliation SQL
            ├── validate_crosswalk.py  # crosswalk validator
            └── EU CAP Subsidy Dashboard.lvdash.json  # dashboard export
```
## Quick start

Run commands from the repository root. See [How to run](#how-to-run) for detailed prerequisites, environment configuration and setup instructions.

```bash
# 1. Create the Python environment and run development checks
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
ruff check . && pytest -q

# 2. Configure stage-specific environment files
# Create and populate the required files under env/
# See the environment configuration section.

# 3. Start object storage and initialise MinIO-compatible storage
docker compose up -d minio
# Create buckets, stage-specific users and policies.
# See the MinIO setup section.

# 4. Ingest source datasets: Raw -> Bronze
docker compose -f docker-compose.ingestion.yml up -d
docker exec -it ingestion-job bash

python src/pipelines/ingestion/download_and_stage.py
python src/pipelines/ingestion/ingestion_pipeline.py
exit

# 5. Transform Bronze -> Silver
docker compose -f docker-compose.transform.yml up -d
docker exec -it transform-job bash

python src/pipelines/transformation/bronze_to_silver_transformer.py
exit

# 6. Publish Silver Parquet to the Databricks landing Volume
docker compose -f src/pipelines/publishing/docker-compose.yml up -d
docker exec -it publisher-job bash

# One dataset per run. Repeat for IRELAND_2024, SPAIN_2023, SPAIN_2024,
# GERMANY_2023 and GERMANY_2024. A dataset already in the Volume is never
# overwritten, so re-publishing it fails by design.
python -m src.pipelines.publishing.silver_publisher IRELAND_2023

# 7. Validate and deploy the Databricks bundle
# Still inside the publisher container. Requires the Databricks CLI profile
# set up for this container (see the Databricks section). If the pipelines and
# Job already exist in your workspace, bind them first (see the bundle section).
cd /opt/src/pipelines/eu_cap_lakehouse

databricks bundle validate
databricks bundle deploy --fail-on-active-runs
exit
```

After deployment, start the Databricks orchestration Job manually from the Workflows page and inspect its execution and reconciliation results. Bundle deployment does not start the Job.

For subsequent changes, open a pull request and let CI run. After merging to `main`, manually trigger the `cd` workflow in GitHub Actions and approve the protected `production` deployment.


## How to run

### Prerequisites
Docker Desktop, a Databricks workspace (developed on the Free Edition), and a Databricks access token. Real keys and the token live in `env/.env.*`, which is excluded from Git.

### 1. Local lakehouse (MinIO-compatible storage: Silo)
MinIO removed its container images from Docker Hub in 2026, so the lakehouse runs on **Silo**, a community fork of MinIO that keeps the same S3 API, `MINIO_*` settings and data format. It is a single-maintainer project (see Limitations). The image is set in `docker-compose.yml`.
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
3. Create the access policies and users with the MinIO admin client (`mcli`, from the `pgsty/mc` release):
   ```
   curl -fL -o mcli.deb https://github.com/pgsty/mc/releases/download/RELEASE.2026-10-26T00-00-00Z/mcli_20261026000000.0.0_amd64.deb
   sudo apt install ./mcli.deb
   mcli alias set local http://localhost:9010 <admin-user> <admin-password>
   mcli admin policy create local ingestion-policy configs/policies/ingestion-policy.json
   mcli admin policy create local transformation-policy configs/policies/transform-policy.json
   mcli admin policy create local publishing-policy configs/policies/publishing-policy.json
   mcli admin policy create local analytics-policy configs/policies/analytics-policy.json
   mcli admin user add local ingestion-user <password>
   mcli admin user add local transform-user <password>
   mcli admin user add local publishing-user <password>
   mcli admin user add local analytics-user <password>
   mcli admin policy attach local ingestion-policy --user ingestion-user
   mcli admin policy attach local transformation-policy --user transform-user
   mcli admin policy attach local publishing-policy --user publishing-user
   mcli admin policy attach local analytics-policy --user analytics-user
   ```
   Port 9010 is the host port for the MinIO API (`MINIO_API_PORT`). Run the commands from the repository root. The user names are examples; use the values you put in the matching `env/.env.<stage>` files.

   
5. Optional: check Spark with MinIO and the access policies: `docker compose -f docker-compose.test.yml up`
6. Download, stage and ingest:
   ```
   docker compose -f docker-compose.ingestion.yml run --rm ingestion-job bash
   python3 src/pipelines/ingestion/download_and_stage.py
   python3 src/pipelines/ingestion/ingestion_pipeline.py
   ```
7. Notebooks (optional): each notebook runs as one stage, with that stage's env file and MinIO user. The bronze notebook uses `transform`; the silver notebook uses `analytics`. Start one with `docker compose -f docker-compose.notebook.yml up -d` after setting, for the silver notebook: `HOST_NAME=spark-test-analytics`, `NOTEBOOK_ENV_FILE=./env/.env.analytics`, `ENV_PATH=/opt/spark-app/env/.env.analytics` and `STAGE=analytics`. Find the token with `docker logs notebook-job` and open port 8899.

8. Notebooks (optional): `docker compose -f docker-compose.notebook.yml up -d`, find the token with `docker logs notebook-job`, and open port 8899. For the analytics notebook, set `HOST_NAME=spark-test-analytics`, `NOTEBOOK_ENV_FILE=./env/.env.analytics`, `ENV_PATH=/opt/spark-app/env/.env.admin` and `STAGE=analytics` before `docker compose -f docker-compose.notebook.yml up -d`.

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

### 3. Databricks pipelines and job
The two pipelines and the Job are defined in `src/pipelines/eu_cap_lakehouse/databricks.yml` (a Declarative Automation Bundle).
1. Create the catalog objects: schemas `silver`, `gold` and `reporting` in `eu_cap_subsidy`, and the Volume `silver_landing` in `silver`.
2. From the publisher container, validate and deploy:
   ```
   docker exec -it -w /opt/src/pipelines/eu_cap_lakehouse publisher-job bash
   databricks bundle validate
   databricks bundle deploy --fail-on-active-runs
   ```
   In a workspace that already has these resources, link them first with `databricks bundle deployment bind <resource-key> <id>` and read `databricks bundle plan` before deploying.
3. Run the Job from the Databricks UI and read both reconciliation results. Deploying never starts it.
4. Create the reporting views, then import the dashboard from `EU CAP Subsidy Dashboard.lvdash.json`.

After a deploy, the pipelines run from the bundle's copy of the code in the workspace and the Job is locked against UI edits. Change the code in Git and redeploy.

Interface labels in Databricks change often; follow the intent of each step rather than exact button names.

## CI and CD

**CI** (`.github/workflows/ci.yml`) runs on every pull request and every push to `main`: lint, unit tests, registry and crosswalk validation, Docker Compose validation, a build of the publisher image, an integration test that starts MinIO (Silo) and checks that each stage's user can do its job and nothing more, and a secret scan. Nothing in CI touches Databricks.

**CD** is manual. A maintainer runs the `cd` workflow from `main`, approves it in the protected `production` environment, and it validates and deploys the bundle. It never starts the Job and never destroys anything.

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
- MinIO's own images are no longer published; the project uses Silo, a community fork maintained mainly by one developer.
- Databricks Free Edition has no service principals or other users, so CD uses a personal access token held in a protected GitHub environment, and access separation between Silver and Gold is a design, not an enforced setting.
- Pipelines and the Job are managed by the bundle; edits made in the Databricks UI will be overwritten by the next deploy.
 
## Documents

- [Architecture design](docs/EU%20CAP%20subsidy%20lakehouse%20architecture%20design.md)
- [Findings deck (PPTX)](docs/slides/EU%20CAP%20subsidy%20allocation%20intelligence.pptx)
- Dashboard export: `src/pipelines/eu_cap_lakehouse/EU CAP Subsidy Dashboard.lvdash.json`


## Disclaimer

Independent portfolio project using public data. It is not affiliated with or endorsed by any institution.
