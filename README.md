# Azure Batch Data Pipeline

[![CI](https://github.com/SaurabhRajendra7584/azure-batch-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/SaurabhRajendra7584/azure-batch-data-pipeline/actions/workflows/ci.yml)

A portfolio-ready batch ETL reference project for turning raw operational trip records into validated, analytics-ready route metrics. The repository includes a cloud-independent implementation you can run locally, plus a concrete Azure deployment blueprint.

## Status: what is real and what is not

| Part | State |
|---|---|
| Local standard-library pipeline | Runs; tested in CI |
| PySpark Silver job (`jobs/`) | Tested in CI on a local Spark session, with plain Python data frames. Never run on Databricks; the Delta read/write lines are not tested |
| Synapse DDL (`sql/`) | Written, not executed |
| Azure resources, Data Factory pipeline, Gold job in Spark | Not built or deployed |

## What it does

The pipeline copies each input file to a Bronze layer, validates and standardizes records into Silver, and produces daily route-level KPIs in Gold. Invalid records are retained separately with their source row and a reason, rather than silently discarded.

Included metrics: trip count, average arrival delay in minutes, and on-time percentage (arrival no more than five minutes after schedule).

## Architecture

```text
CSV / REST source
       |
       v
Azure Data Factory (planned)
       |
       v
ADLS Gen2: Bronze --> Databricks / PySpark: Silver --> Gold (planned)
                                                     |
                                                     v
                                          Azure Synapse Analytics (planned)
```

The diagram is the target design. Only the Silver transformation exists as a Spark job.

The local runner mirrors the transformations without requiring an Azure account:

```text
CSV --> bronze/ --> validated silver/ --> daily route summary in gold/
```

## Quick start (local)

Requires Python 3.10 or newer; the local pipeline uses only the standard library.

```powershell
python -m pipeline run --input data\sample\trips.csv --output data\output
python -m unittest discover -s tests -v
```

The Spark test is skipped unless `pyspark` and Java are installed (`pip install "pyspark==3.5.*"`).

### Sample output

Produced by running the command above on `data/sample/trips.csv` (synthetic, 5 rows):

`gold/route_service_daily.csv`

| service_date | route_id | trip_count | average_arrival_delay_minutes | on_time_percentage |
|---|---|---|---|---|
| 2025-01-15 | R1 | 3 | 6.33 | 66.67 |
| 2025-01-15 | R2 | 1 | -1.0 | 100.0 |

`silver/rejected.csv` (selected columns)

| source_row | reason | trip_id | passenger_count |
|---|---|---|---|
| 6 | passenger_count must be zero or greater | T005 | -1 |

The output directory contains:

- `bronze/trips.csv` — copy of the input batch (a later run with the same file name overwrites it).
- `silver/trips.csv` — normalized records with calculated arrival delay.
- `silver/rejected.csv` — rejected source rows with a validation reason.
- `gold/route_service_daily.csv` — daily route KPIs.
- `manifest.json` — input/output counts, run timestamp, and batch identifier.

Re-running with the same input produces the same data outputs. A new manifest timestamp identifies each run.

## Input contract

| Column | Type | Requirement |
|---|---|---|
| `trip_id` | string | Required, unique within a batch |
| `service_date` | ISO date | Required (`YYYY-MM-DD`) |
| `route_id` | string | Required |
| `scheduled_departure`, `actual_departure` | local time | Required (`HH:MM`) |
| `scheduled_arrival`, `actual_arrival` | local time | Required (`HH:MM`) |
| `passenger_count` | integer | Required, zero or greater |

Arrival delay is the nearest-day difference between actual and scheduled arrival, so trips that cross midnight work, including a departure delayed past midnight. This assumes the true delay is within 12 hours either way. Duplicate IDs, malformed dates/times, missing required values, and negative passenger counts are rejected.

## Project layout

```text
pipeline/                 Standard-library local ETL and CLI
tests/                    Unit and end-to-end tests
data/sample/              Small synthetic input for a reproducible demo
jobs/                     PySpark Silver transformation written for Databricks
infra/azure/              Deployment design and pipeline contract
sql/synapse/              Gold table DDL
docs/PROJECT_PLAN.md      Detailed implementation phases and acceptance criteria
```

## Azure implementation plan

1. **Provisioning:** create resource group, ADLS Gen2 storage, Azure Data Factory, Azure Databricks, and Synapse workspace using infrastructure as code.
2. **Secure ingestion:** use a managed identity and Key Vault-backed linked services; parameterize source path, service date, and destination. Land each source file once in Bronze with a run ID.
3. **Transformation:** run the included Databricks job, which enforces the input contract, quarantines invalid rows and appends partitioned Silver Delta data; then add a Gold aggregation step (not written yet) and make the writes idempotent.
4. **Serving:** load Gold into a Synapse dedicated or serverless SQL endpoint; apply least-privilege access and documented retention.
5. **Operations:** add ADF retry limits, run-level audit records, freshness/quality alerts, replay support, and cost monitoring.
6. **Production readiness:** add schema evolution policy, late-arriving data handling, PII review, load/performance tests, and CI validation before deployment.

The cloud steps are a deployment blueprint, not a claim that Azure resources have been provisioned. No credentials or paid services are required for the local demo.

## Data and privacy

The checked-in sample is synthetic and contains no personal data. Use a licensed, public dataset or an approved internal source before a real deployment; do not commit secrets or production exports.

## License

MIT. See [LICENSE](LICENSE).
