# 🔄 02. Pipeline Orchestration & Apache Airflow DAGs

## 1. Orchestration Architecture

The orchestration engine coordinates data generation, regression integrity checks, multi-bucket/prefix S3 ingestion, parallel AWS Glue jobs, and downstream **AWS SageMaker ML Pipeline** execution using **Apache Airflow 2.8+** (`dags/dag_raw_ingestion_s3.py`) on Docker Compose.

```
DAG ID:   smart_warehouse_lakehouse_end_to_end
Schedule: Manual / On-Demand Trigger (schedule=None; daily cron option commented in DAG)
Executor: CeleryExecutor (Redis + PostgreSQL)
Region:   eu-north-1 (Default Lakehouse Bucket: smart-lakehouse)
```

---

## 2. DAG Topology & Dependency Graph

![Airflow DAG Graph](../images/airflow_dag_graph.png)

```mermaid
flowchart TD
    T1["generate_raw_data"] --> T2["validate_raw_data_quality"]
    T2 --> S3_ING

    subgraph S3_ING["Stage 2: Parallel S3 Ingestion"]
        T3A["ingest_master_tables_to_s3"]
        T3B["ingest_transactional_tables_to_s3"]
        T3C["ingest_event_and_weather_streams_to_s3"]
    end

    S3_ING --> T4["cleanup_local_raw_files"]
    T4 --> T5["preflight_glue_check"]

    subgraph S_BRONZE["Stage 5: Bronze Layer (Concurrent Glue Jobs)"]
        T6A["glue_bronze_01_reference"]
        T6B["glue_bronze_02_transactions"]
        T6C["glue_bronze_03_inventory_ops"]
    end

    T5 --> S_BRONZE
    S_BRONZE --> T7["bronze_layer_completed"]

    subgraph S_SILVER["Stage 7: Silver Layer (Concurrent Glue Jobs)"]
        T8A["glue_silver_01_master_commercial"]
        T8B["glue_silver_02_transactions"]
        T8C["glue_silver_03_inventory_ops"]
    end

    T7 --> S_SILVER
    S_SILVER --> T9["silver_layer_completed"]

    subgraph S_GOLD["Stage 9: Gold Layer (Sequential Glue Jobs)"]
        T10A["glue_gold_01_dimensions"] --> T10B["glue_gold_02_facts"] --> T10C["glue_gold_03_business_marts"]
    end

    T9 --> S_GOLD
    S_GOLD --> T11["gold_layer_completed"]

    subgraph S_ML["Stage 11: AWS SageMaker ML Pipeline (Gold-Fed)"]
        T12A["trigger_sagemaker_ml_pipeline<br/>(02_temporal_validation_and_shap -> 03_feature_engineering_and_tuning)"]
        T12B["sagemaker_ml_completed"]
        T12A --> T12B
    end

    T11 --> T12A
    T12B --> T13["run_optional_platinum_glue_job"] --> T14["pipeline_completed"]
```

---

## 3. The 12 Cohesive Execution Stages

| Stage # | Airflow Task ID(s) | Description & Success Criteria |
| :---: | :--- | :--- |
| **01** | `generate_raw_data`, `validate_raw_data_quality` | Simulates high-cardinality Egyptian FMCG orders, shipments, inventory snapshots, and weather telemetry, then runs 41 deterministic integrity checks before cloud transfer. |
| **02** | `ingest_master_tables_to_s3`, `ingest_transactional_tables_to_s3`, `ingest_event_and_weather_streams_to_s3` | Multi-threaded Python/Boto3 uploads streaming master, transactional, and gzipped/JSON event datasets into S3 `raw/`. |
| **03** | `cleanup_local_raw_files` | Removes local temporary raw files after S3 upload to prevent disk pressure inside Docker worker containers. |
| **04** | `preflight_glue_check` | Verifies AWS credentials, checks all 9 Bronze/Silver/Gold Glue jobs (plus optional Platinum Glue job if configured), and validates that SageMaker Pipeline `shelfmind-ml-pipeline` exists. |
| **05** | `glue_bronze_01_reference`, `glue_bronze_02_transactions`, `glue_bronze_03_inventory_ops` | Triggers 3 concurrent AWS Glue Bronze jobs with strict schema enforcement and quarantine routing. |
| **06** | `bronze_layer_completed` | Synchronization barrier (`ALL_SUCCESS`) ensuring all 3 Bronze jobs finish cleanly before Silver starts. |
| **07** | `glue_silver_01_master_commercial`, `glue_silver_02_transactions`, `glue_silver_03_inventory_ops` | Triggers 3 concurrent AWS Glue Silver jobs applying Levenshtein fuzzy matching, thermal conversion, and defect remediation rules. |
| **08** | `silver_layer_completed` | Synchronization barrier validating that cleansed Silver Iceberg tables are committed. |
| **09** | `glue_gold_01_dimensions` ➔ `glue_gold_02_facts` ➔ `glue_gold_03_business_marts` | Sequentially builds Conformed Dimensions ➔ Core Facts (including `fact_inventory_daily_balance`) ➔ Executive Business Marts. |
| **10** | `gold_layer_completed` | Gold synchronization barrier gating downstream ML execution until Gold tables and marts are available in AWS Glue Catalog. |
| **11** | `trigger_sagemaker_ml_pipeline` ➔ `sagemaker_ml_completed` | Triggers registered AWS SageMaker Pipeline `shelfmind-ml-pipeline` (`NotebookJobStep`: `02_temporal_validation_and_shap.ipynb` ➔ `03_feature_engineering_and_tuning.ipynb`), passing `ExecutionDate`, `AirflowRunId`, `LakehouseBucket`, and `InstanceType`. Reads Gold tables via Athena and persists mismatch scores to Platinum S3. |
| **12** | `run_optional_platinum_glue_job` ➔ `pipeline_completed` | Optionally launches the Glue Platinum replenishment job (if `PLATINUM_GLUE_JOB_NAME` is configured), then emits the final completion marker. |

---

## 4. SageMaker ML Orchestration Controls (`Stage 11`)

* **Pipeline Definition ([`sagemaker_pipeline/register_pipeline.py`](../sagemaker_pipeline/register_pipeline.py)):** Uses `sagemaker==2.257.7` `NotebookJobStep` on verified `eu-north-1` infrastructure (`SmartLakeSageMakerExecutionRole`, registered from notebook instance `shelfmind-ai`).
* **Runtime Overrides (`dag_run.conf` / Env Vars):**
  * `skip_sagemaker`: Pass `{"skip_sagemaker": true}` in `dag_run.conf` to bypass Stage 11 while testing upstream ETL.
  * `sagemaker_pipeline_name` / `SAGEMAKER_PIPELINE_NAME`: Defaults to `shelfmind-ml-pipeline`.
  * `sagemaker_instance_type` / `SAGEMAKER_JOB_INSTANCE_TYPE`: Configurable compute instance passed into the pipeline execution parameters.
  * `PLATINUM_GLUE_JOB_NAME`: Controls whether Stage 12 invokes the separate Silver-fed Glue replenishment job or skips cleanly.

---

## 5. Execution Trace & Task Tree View

![Airflow Tasks Execution](../images/airflow_tasks_execution.png)

### Failure Recovery & Idempotency:
* All AWS Glue jobs use **Iceberg Atomic Merges (`MERGE INTO`)** or **Overwrite with Partition Pruning**.
* Re-running any failed task in Airflow does not cause duplicate records or partial writes in the lakehouse.
