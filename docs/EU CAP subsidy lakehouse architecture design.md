# EU CAP subsidy lakehouse: architecture design

Dec 31, 2026 · @Rasheed Bakare

## Purpose, scope and principles

The platform turns annual EU CAP payment files from Spain, Germany and Ireland (2023 and 2024) into one reconciled star schema, built on a medallion flow that starts in an offline MinIO bucket and ends in Unity Catalog on Databricks. About 7.5 million Silver rows feed 7.19 million Gold fact rows.

Object storage is MinIO-compatible. MinIO withdrew its container images in 2026, so the lakehouse runs on Silo, a community fork with the same S3 API, settings and data format. It is maintained mainly by one developer, which is recorded under open items.

Design principles:

- **Quarantine, never drop.** Rejected rows are kept with a reason and source file, and counted.
- **Reconcile at every boundary.** Landing to Silver and Silver to Gold checks fail the job on a mismatch.
- **Registry as authority.** The 68-code intervention registry and the crosswalk table are the only source of scheme classification; changes need the owner’s approval.
- **Negatives are data.** Recoveries are legitimate negative amounts and are never clipped.
- **Triggered, not continuous.** Pipelines run on demand inside one Lakeflow Job; the publisher never starts them.

- **Least privilege per stage.** Each MinIO stage (ingestion, transform, publishing, analytics) has its own user and policy; admin is used only for first-time setup.
- **Everything deployable lives in Git.** CI checks every change; Databricks pipelines and the orchestration Job are deployed from a bundle. Production deployment is manual, approval-gated and successfully tested through GitHub Actions.
  
- **No external stores inside Databricks code.** No MinIO, S3A, Kafka or JDBC reads from pipeline code; data arrives only through the landing Volume.
- **Secrets stay out of Git and image layers.**

## End-to-end data flow

*Diagram: Data moves one way, from country platforms to a governed star schema (end-to-end flow · 8 stages, 2 quarantines, 2 checks)*

+ MinIO, offline, local Docker
  + Country platforms · 3 national feeds
  + Raw · files as received
  + Bronze · light enrichment
  + Silver, cleaned · Parquet by dataset
+ Databricks, Unity Catalog
  + Landing Volume · COUNTRY/DATASET
  + Silver Delta · table per country
  + Gold star schema · 2 dims + 1 fact
  + Reporting · 15 views, dashboard
+ silver\_quarantine · 126,389 rows
+ Gold quarantine · 0 rows
+ Check 1: landing against Silver plus quarantine. Check 2: Silver against Gold plus quarantine.
+ Country platforms → Raw
+ Raw → Bronze
+ Bronze → Silver, cleaned
+ Silver, cleaned → Landing Volume: publisher: Docker and Databricks CLI
+ Landing Volume → Silver Delta
+ Silver Delta → Gold star schema: check 1
+ Gold star schema → Reporting: check 2
+ Silver Delta → silver\_quarantine
+ Gold star schema → Gold quarantine

Data is acquired from each country’s platform into MinIO, refined in three steps inside MinIO, published to the Databricks landing Volume, and then modelled in Silver Delta and Gold. Quarantine branches off at Silver Delta and Gold, and two reconciliation checks guard the boundaries.

## Layer specification

There are two Silver layers: cleaned Parquet in MinIO, and Silver Delta tables in Databricks. Calling the second one “Silver Delta” in documents avoids confusion.

| # | Layer | Where | What happens | Guard |
| --- | --- | --- | --- | --- |
| 1 | Source | Each country’s publication platform | Annual payment files, three different shapes | Differences recorded in the Problem slide; no shared beneficiary ID |
| 2 | Raw | MinIO bucket, offline, local Docker | Files stored as received | Never edited after arrival |
| 3 | Bronze | MinIO | A few enrichments added to raw data&#32; | Row counts carried forward |
| 4 | Silver | MinIO, Parquet, `COUNTRY/YEAR_SILVER/` folders | Data cleaning | Dataset id = country + year |
| 5 | Landing | Unity Catalog Volume `/Volumes/eu_cap_subsidy/silver/silver_landing/<COUNTRY>/<YEAR>_SILVER/` | Publisher copies one dataset with the Databricks CLI | Refuses a non-empty destination; verifies name and size; never starts a pipeline |
| 6 | Silver Delta | `eu_cap_subsidy.silver`, Pipeline A | Auto Loader into one streaming table per country, plus `silver_quarantine` | Placeholder rows quarantined; new columns fail the update; full refresh disabled |
| 7 | Gold | `eu_cap_subsidy.gold`, Pipeline B | Registry-driven `dim_scheme`, `dim_beneficiary`, `fact_subsidy`, `fact_subsidy_quarantine` | Unmappable codes quarantined; expectations on every table |
| 8 | Reporting | `eu_cap_subsidy.reporting` | 15 governed views and a published AI/BI dashboard | Views carry no beneficiary names; reconciled to the fact |

The publisher writes into a per-country folder because Auto Loader reads each country’s path. Landing files must never be rewritten in place: Auto Loader does not reprocess changed files, so a correction arrives as a new file, not an overwrite.

## Dimensional model (Kimball star schema)

The Gold layer is a Kimball-style star: one aggregated subsidy fact table, two conformed dimensions shared by all three countries, and a quarantine table that retains excluded source records with their rejection reasons.

**Grain.** One row per beneficiary, scheme, municipality, country and year.

| Table | Type | Rows | Key columns and contents |
| --- | --- | --- | --- |
| `fact_subsidy` | Fact | 7,186,691 | Fact key, beneficiary key, scheme key; grain attributes: country, year, municipality; additive measures: total EAGF income support, total EAFRD income support and national co-funding amount (decimal 18,3); `payment_count` records the number of aggregated source rows. Net = the sum of the three amounts; negatives preserved |

| `dim_scheme` | Conformed dimension | 68 | Canonical intervention code, description, `level_1`, `level_2`, `is_agricultural_support`, `is_legacy`, `replaced_by`. Built from the registry, not from data |

| `dim_beneficiary` | Conformed dimension | 1,184,373 | Surrogate key; country; normalised name (upper-cased, trimmed, whitespace collapsed). An analytical identity, not a legal entity |
| `fact_subsidy_quarantine` | Quarantine fact | 0 | Rows whose intervention code has no canonical mapping, with the reason |

**Keys.** Surrogate keys are deterministic hashes (`abs(xxhash64(...))`), so a new release looks up existing keys instead of minting new ones: a Spain 2026 file reuses every beneficiary and scheme already known and adds only new ones. Key counts equal distinct counts in all three Gold tables, so there are no collisions in the current data. There are no cross-country keys.

**Dimension handling.** `dim_beneficiary` keeps one row per identity and does not version attributes. `dim_scheme` carries legacy and current codes side by side; both share `level_1` and `level_2`, so rollups do not double count and `replaced_by` links an old code to its successor. level\_2 supports finer analysis, for example per hectare once farm area per beneficiary is available.

**Classification path.** Source label, then the crosswalk (231 rows: passthrough, label, unspecified), then a canonical code in the registry. An unmapped label goes to Gold quarantine.

**Not modelled as dimensions.** Country, year and municipality sit on the fact as degenerate attributes. A `dim_country` or `dim_geography` would be a design addition, not a current feature; municipality counts (IE 28, ES 21,084, DE 10,648) show why geography is not comparable across countries.

## Data quality, quarantine and reconciliation

Quality control works at three points: ingestion, modelling and the job boundaries.

| Control | Where | Rule | Evidence on the 15 Dec 2026 run |
| --- | --- | --- | --- |
| Silver quarantine | Pipeline A | Placeholder beneficiary (N/A, UNKNOWN, one scraped sentence) or intervention code (22400 - Monzón, UNKNOWN, N/A), case-insensitive, trimmed | 126,389 rows; 125,557 are Ireland 2023, essentially EUR 0 |
| Gold quarantine | Pipeline B | Intervention code with no canonical mapping | Empty |
| Schema safety | Pipeline A | `failOnNewColumns`: an unexpected column stops the update until a person reviews it | Enabled in the pipeline; run verified |
| Rescue column | Auto Loader | Mismatched payloads go to `_rescued_data` | 0 rescued rows in 7,477,061 |
| Landing to Silver check | Job task 2 | Per country and year, landing rows and amounts equal Silver plus quarantine within EUR 1.0; anti-joins | Passed |
| Silver to Gold check | Job task 4 | Per country and year, Silver equals Gold fact plus Gold quarantine | 6 of 6 OK, largest difference EUR 0.009 |
| Dimension expectations | Pipeline B | Legacy flag matches `replaced_by`; no code replaces itself; no orphan keys | 0 orphans |

Two caveats apply to schema safety. With `failOnNewColumns` the stream stops instead of adding the column, so a new column is a deliberate change: update the schema or the file, then re-run.The two pipelines and the Job are defined in `src/pipelines/eu_cap_lakehouse/databricks.yml`, a Declarative Automation Bundle. After a deploy they run from the bundle's copy of the code in the workspace, the Job is locked against edits in the UI, and the two reconciliation SQL files are read from the same copy.

The quarantine tables keep the source file and ingestion time, so any excluded row can be traced back to its landing file.

## Orchestration, security and operations

**Orchestration.** Two pipelines run inside one Lakeflow Job, `eu_cap_subsidy_job`, with four fail-fast tasks in this order: Silver ingestion (Pipeline A), `reconcile_landing_to_silver`, Gold (Pipeline B), `reconcile_against_raw_silver`. Runs are triggered, never continuous. Two pipelines were chosen over one so a gate sits between the layers; Silver can be refreshed on its own as a separate pipeline update.

**Publishing.** A Docker service reads one dataset from MinIO and copies it to the landing Volume with the Databricks CLI. It is a manual, once-a-year step because the data arrives annually. It never starts a pipeline or job.

**Security.**

- MinIO keys, Databricks tokens and the CLI profile are supplied at run time, kept out of Git and out of image layers; a secret scan runs in CI.
- Containers run as a non-root user.
- Unity Catalog governs the `silver`, `gold` and `reporting` schemas; reporting views carry no beneficiary names.

| MinIO stage | Reads | Writes | Used for |
| --- | --- | --- | --- |
| admin | all | all | First-time setup only (buckets, users, policies) |
| ingestion | `temp`, `bronze` | `temp`, `bronze` | Download, stage, ingest |
| transform | `temp`, `bronze`, `silver` | `temp`, `silver` | Bronze to Silver |
| publishing | `silver` | none | Copy Silver to the Databricks landing Volume |
| analytics | `silver`, `gold` | `silver` | Silver notebook experiments |

CI starts MinIO, creates the ingestion, transform and publishing users from the committed policy files, and checks what each may and may not do.

**Access design.** The intended Databricks separation is engineers reading Silver and Gold, and analysts reading Gold only. Databricks Free Edition has one user and no groups, so this is a design recorded here and not an enforced setting. The bundle lists only the owner. Deployment access is controlled in GitHub: a protected environment with a required reviewer.

**Operations.**

- New annual release: publish the dataset, run the Job, read the two reconciliation tasks, then check the reporting views.
- Re-delivery of a corrected file: use a new file name or an agreed clean-up of the destination; never overwrite in place.
- Registry or crosswalk change: owner approval first, then a Gold refresh.
- Schema change from a publisher: the Silver task fails; review, update, re-run.

## Build, test and deploy

| Stage | What runs | Status |
| --- | --- | --- |
| CI (every pull request and push to `main`) | Lint, unit tests, registry and crosswalk validation, Docker Compose validation, publisher image build, MinIO access test, secret scan | Implemented |
| Bundle | `databricks.yml` defines Pipeline A, Pipeline B and `eu_cap_subsidy_job`; validated and deployed | Implemented, first deploy done |
| CD | Manual workflow from `main`, approval in a protected `production` environment, then `bundle validate` and `bundle deploy --fail-on-active-runs`. It never starts the Job and never destroys anything | Implemented and successfully tested |

CI touches no Databricks resources and needs no secrets. CD uses a personal access token because Free Edition has no service principals. The token lives only in the protected environment .

## Open items, assumptions and unverified

| Item | Status |
| --- | --- |
| Bronze enrichments | Not specified; list to be added |
| Raw layer immutability and retention policy | Not specified |
| Gold and reporting schema names (`gold`, `reporting`) | Assumed from the Unity Catalog layout; confirm |
| Surrogate key construction | Verified: key counts equal distinct counts in all three tables |
| `failOnNewColumns` inside the pipeline | Verified in a run; behaviour with `inferColumnTypes` confirmed |
| Publisher MinIO prefix layout | Resolved: COUNTRY/YEAR\_SILVER/ in the silver bucket |
| Databricks CLI device-code login on Free Edition | Device-code login is unavailable on Free Edition; a personal access token is used |
| Reporting view names and the dashboard | Built by Genie Code; listing reviewed&#32; |
| CD workflow and protected environment | Enabled; manual production deployment successfully tested |
| Unity Catalog grants by group | Design only; Free Edition has no other users or groups |
| Silo | Community fork with one main maintainer; image tag to be pinned |
