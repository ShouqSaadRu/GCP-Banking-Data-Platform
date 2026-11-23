# Banking Data Platform on Google Cloud

A hands-on banking data engineering project demonstrating batch ingestion, distributed processing, analytical modeling, and event-driven streaming on Google Cloud. Apache Airflow (Cloud Composer) orchestrates workflows, while Dataflow, Dataproc, Cloud Storage, Pub/Sub, Cloud SQL, and BigQuery support ingestion and processing.


## Project at a glance

- **Batch ingestion:** Cloud SQL (MySQL) → Apache Beam / Dataflow → Cloud Storage (Parquet).
- **Bronze processing:** Cloud Storage → PySpark on Dataproc → BigQuery Bronze.
- **Analytics:** BigQuery SQL transforms Bronze data into Silver dimensions/facts and Gold reporting tables.
- **Streaming:** A Python transaction-event producer publishes to Pub/Sub; an Apache Beam streaming pipeline processes events and writes them to BigQuery.
- **Orchestration:** Cloud Composer / Apache Airflow coordinates ingestion and transformation workflows.
- **Deployment:** Cloud Build synchronizes DAGs and pipeline assets to the Composer environment.

## Architecture

The diagram represents the two data paths implemented in this repository. Airflow orchestrates the batch workflows and launches the streaming pipeline.

```mermaid
flowchart LR
    subgraph Batch["Batch data path"]
        SQL["Cloud SQL<br/>MySQL"] --> CDC["Apache Beam<br/>Dataflow"]
        CDC --> GCS["Cloud Storage<br/>Parquet"]
        GCS --> SPARK["PySpark<br/>Dataproc"]
        SPARK --> BRONZE["BigQuery<br/>Bronze"]
        BRONZE --> SILVER["BigQuery SQL<br/>Silver"]
        SILVER --> GOLD["BigQuery SQL<br/>Gold"]
    end

    subgraph Stream["Streaming data path"]
        PRODUCER["Python transaction<br/>producer"] --> PUBSUB["Pub/Sub"]
        PUBSUB --> STREAMDF["Apache Beam<br/>Dataflow streaming"]
        STREAMDF --> STREAMBQ["BigQuery<br/>Bronze streaming table"]
    end

    AIRFLOW["Cloud Composer<br/>Apache Airflow"] -. orchestrates .-> CDC
    AIRFLOW -. orchestrates .-> SPARK
    AIRFLOW -. orchestrates .-> SILVER
    AIRFLOW -. orchestrates .-> GOLD
    AIRFLOW -. launches .-> STREAMDF
    CLOUDBUILD["Cloud Build"] -. deploys DAGs and assets .-> AIRFLOW
```

## Workflow design

### 1. Batch ingestion — Cloud SQL to Cloud Storage

The Apache Beam pipeline reads source records from Cloud SQL, applies incremental extraction using stored watermark metadata, and writes Parquet files to Cloud Storage. The ingestion workflow is orchestrated by `banking_ingestion_dag.py`.

### 2. Bronze layer — Cloud Storage to BigQuery

The PySpark job on Dataproc reads configured raw files, applies schema and deduplication logic, adds load metadata, and writes the results to BigQuery Bronze tables. The Dataproc workflow is defined in `banking_bronze_dag.py`.

### 3. Silver and Gold analytics

BigQuery SQL transformations build curated Silver dimensions and fact tables, followed by Gold reporting and analytical tables. The Silver and Gold workflows are defined in their respective DAGs.

### 4. Streaming transactions

A Python producer publishes sample transaction events to Pub/Sub. An Apache Beam streaming pipeline consumes the subscription, validates and processes events, and writes accepted events to a BigQuery streaming Bronze table.

## Screenshots



### Airflow orchestration

The master DAG coordinates ingestion, Bronze, Silver, and Gold workflows. This screenshot captures the Bronze trigger running while the master workflow is in progress.

![Master DAG while Bronze workflow is running](assets/screenshots/01-master-dag-in-progress.png)

*Figure 1. Cloud Composer / Airflow Graph view showing the master DAG progressing through its child workflows.*

The later run shows the master workflow and its trigger tasks completed successfully.

![Master DAG completed successfully](assets/screenshots/05-master-dag-success.png)

*Figure 2. Airflow Graph view showing successful completion of the master DAG tasks.*

### Batch processing with Dataflow

The Dataflow job graph shows the transaction, account, and customer branches with successful stages visible in the captured job graph.

![Dataflow batch job graph](assets/screenshots/02-dataflow-batch-job-succeeded.png)

*Figure 3. Dataflow job graph with the displayed processing stages marked as succeeded.*

### PySpark processing with Dataproc

The Dataproc cluster's job history shows PySpark jobs with a `Succeeded` status. 

![Dataproc PySpark job history](assets/screenshots/03-dataproc-pyspark-job-history.png)

*Figure 4. Dataproc cluster job history showing successful PySpark executions.*

### Streaming ingestion with Pub/Sub

The Cloud Shell output shows the Python producer publishing transaction events to the `banking-transactions-topic`.

![Pub Sub transaction producer logs](assets/screenshots/04-pubsub-transaction-producer.png)

*Figure 5. Producer execution logs showing transaction events published to Pub/Sub.*

### BigQuery output

The BigQuery table preview shows records in `banking_bronze.bronze_streaming_transactions`. The captured preview reports 548 rows.

![BigQuery streaming Bronze table preview](assets/screenshots/06-bigquery-streaming-bronze-preview.png)

*Figure 6. BigQuery preview of the Bronze streaming transactions table.*

## Technology stack

| Area | Technology |
|---|---|
| Workflow orchestration | Apache Airflow / Google Cloud Composer |
| Batch processing | Apache Beam on Dataflow |
| Distributed processing | PySpark on Dataproc |
| Streaming ingestion | Pub/Sub and Apache Beam |
| Operational source | Cloud SQL for MySQL |
| Data lake storage | Google Cloud Storage, Parquet |
| Data warehouse | BigQuery |
| Transformations | BigQuery SQL |
| Deployment | Cloud Build |
| Language | Python |

## Repository structure

```text
.
├── airflow/
│   ├── dags/
│   │   ├── banking_master_dag.py
│   │   ├── banking_ingestion_dag.py
│   │   ├── banking_bronze_dag.py
│   │   ├── banking_silver_dag.py
│   │   ├── banking_gold_dag.py
│   │   └── banking_config.py
│   └── data/
│       ├── dataflow/
│       ├── dataproc/
│       └── bigquery/
│           ├── silver/
│           ├── gold/
│           └── table_ddl/
├── cloudsql/
├── config/
│   ├── dev/
│   └── prd/
├── pubsub/
├── assets/
│   └── screenshots/
├── cloudbuild.yaml
├── requirements.txt
└── README.md
```

## Configuration and deployment

Configure project-specific values, regions, bucket names, dataset names, connection IDs, and service accounts for your own Google Cloud environment before deployment.

The repository includes a Cloud Build configuration for synchronizing Airflow DAGs and supporting data assets to the Composer environment. Review the substitutions, Composer environment, region, service account, and IAM permissions before running it.


## Local checks

Create a virtual environment and install the dependencies needed for the components you intend to run:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Run a Python syntax compilation check:



## What this project demonstrates

- Orchestrating multi-stage data workflows with Airflow.
- Building incremental ingestion patterns using metadata and watermarks.
- Processing batch data with Apache Beam and PySpark.
- Using Cloud Storage and Parquet as a data lake layer.
- Implementing a Bronze, Silver, and Gold analytical structure in BigQuery.
- Building an event-driven ingestion path with Pub/Sub and Dataflow.
- Deploying workflow code and supporting assets with Cloud Build.
- Monitoring pipeline execution and validating warehouse output.

