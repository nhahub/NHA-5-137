# 08. AWS SageMaker ML Inventory Mismatch & Value-at-Risk Engine

Beyond rule-based prescriptive replenishment, **ShelfMind Intelligence** operates an end-to-end supervised Machine Learning anomaly-detection pipeline on **AWS SageMaker** ([`shelfmind-ai-model/`](../shelfmind-ai-model/)) that detects **inventory ledger mismatches (`ledger_mismatch_flag`)** and quantifies financial **Value-at-Risk (`value_at_risk_egp`)** across Egyptian distribution centers.

> **Important Architectural Boundary — Gold Source vs. Platinum Output:**
> The SageMaker ML pipeline **reads training and inference features from the Gold layer** (`gold.fact_inventory_daily_balance` joined with `gold.dim_product` via Amazon Athena), **not** from the Platinum layer. Scored predictions and alerts are **persisted out to Platinum on S3** (`s3://smart-lakehouse/platinum/ml_mismatch_predictions/`) and cataloged in AWS Glue under `gold.platinum_ml_mismatch_predictions`.
>
> By contrast, the AWS Glue PySpark replenishment engine ([`platinum_replenishment_engine.py`](../glue_jobs/platinum/platinum_replenishment_engine.py)) reads from **Silver** to generate 7d/14d/30d purchasing recommendations in `platinum.smart_replenishment_recommendations`. See [06_PLATINUM_PRESCRIPTIVE_ENGINE.md](./06_PLATINUM_PRESCRIPTIVE_ENGINE.md) for the rule-based replenishment engine.

---

## 1. End-to-End Gold → SageMaker → Platinum Architecture

```mermaid
flowchart TB
    subgraph GOLD["AWS Glue Gold Iceberg Layer (Source of ML Features)"]
        G_FACT["gold.fact_inventory_daily_balance<br/>(455,221 daily snapshots · 2024-01-01 to 2024-12-30)"]
        G_DIM["gold.dim_product<br/>(is_active = true SKU attributes & margins)"]
        ATHENA["Amazon Athena Feature Query<br/>15-day lookback window + SQL rolling features"]
        G_FACT & G_DIM --> ATHENA
    end

    subgraph AIRFLOW["Apache Airflow Orchestration"]
        BARRIER["Gold Layer Completion Gate"]
        TRIGGER["Airflow SageMaker Pipeline Trigger<br/>(dags/dag_raw_ingestion_s3.py)"]
        BARRIER --> TRIGGER
    end

    subgraph SAGEMAKER["AWS SageMaker Pipeline (eu-north-1 · shelfmind-ai)"]
        STEP02["NotebookJobStep:<br/>02_temporal_validation_and_shap.ipynb<br/>(production_oot_v1 · XGBoost 3.2.0 + SHAP)"]
        STEP03["NotebookJobStep:<br/>03_feature_engineering_and_tuning.ipynb<br/>(29 Gold Window Features + Optuna HPO Gate)"]
        STEP02 --> STEP03
    end

    subgraph OUTPUT["Model Artifacts & Scored Platinum Outputs"]
        MODELS["s3://smart-lakehouse/models/shelfmind/production_oot_v1/<br/>(Model artifact, threshold metadata & shap_summary.png)"]
        PLAT_ML["s3://smart-lakehouse/platinum/ml_mismatch_predictions/<br/>Glue Table: gold.platinum_ml_mismatch_predictions"]
        BI["Microsoft Fabric Direct Lake / BI Alerting<br/>(mismatch_risk_score · high_risk_alert · value_at_risk_egp)"]
        PLAT_ML --> BI
    end

    ATHENA --> SAGEMAKER
    TRIGGER --> STEP02
    STEP02 --> MODELS
    STEP03 --> PLAT_ML
```

---

## 2. Verified AWS & SageMaker Environment Configuration

| Component | Verified Value |
| :--- | :--- |
| **AWS Account ID** | `014512980425` |
| **AWS Region** | `eu-north-1` |
| **SageMaker IAM Role** | `arn:aws:iam::014512980425:role/SmartLakeSageMakerExecutionRole` |
| **Notebook Instance** | `shelfmind-ai` (`arn:aws:sagemaker:eu-north-1:014512980425:notebook-instance/shelfmind-ai`) |
| **Instance Hardware & OS** | `ml.t3.medium` · `notebook-al2023-v1` · `5 GB` storage · Direct Internet Access enabled |
| **Project Path (Instance)** | `/home/ec2-user/SageMaker/shelfmind-project/` |
| **Notebooks Path (Instance)** | `/home/ec2-user/SageMaker/shelfmind-project/notebooks/` |
| **SageMaker Python SDK & Python** | `sagemaker==2.257.7` · Python `3.10` (`3.10.22`) · `XGBoost 3.2.0` |
| **Available Jupyter Kernels** | `python3` (`/home/ec2-user/anaconda3/envs/python3/share/jupyter/kernels/python3`), `conda_pytorch`, `ir` |
| **Verified S3 Buckets (`eu-north-1`)** | `smart-lakehouse` · `aws-glue-assets-014512980425-eu-north-1` · `amazon-sagemaker-014512980425-eu-north-1-cyd7z4xtv0qryr` |

---

## 3. Notebook-by-Notebook Breakdown (`shelfmind-ai-model/`)

The repository tracks all four notebooks stored under [`shelfmind-ai-model/`](../shelfmind-ai-model/):

### A. [`00_system_check.ipynb`](../shelfmind-ai-model/00_system_check.ipynb) — Environment & Class Imbalance Audit
- Validates the active `SmartLakeSageMakerExecutionRole` session in `eu-north-1`, Python `3.10.22`, and `XGBoost 3.2.0`.
- Audits the target variable `ledger_mismatch_flag` across the historical dataset (`2024-01-01` to `2024-12-30`):
  - **Total Rows:** `455,221` inventory-date-warehouse-SKU snapshots (`24` base columns).
  - **Mismatch Positives (`True`):** `688` (`0.1511%`).
  - **Normal Records (`False`):** `454,533` (`99.8489%`).
- Confirms extreme class imbalance (~`1:660`), justifying Precision-Recall AUC (`aucpr`) optimization and `scale_pos_weight` weighting.

### B. [`01_xgboost_baseline.ipynb`](../shelfmind-ai-model/01_xgboost_baseline.ipynb) — Random-Split Baseline & Feature Ratios
- Drops raw identifiers `["snapshot_date", "warehouse_id", "product_id"]` and engineers four instantaneous inventory ratio/margin features (24 total features):
  - `allocated_to_onhand_ratio`
  - `blocked_to_onhand_ratio`
  - `available_to_onhand_ratio`
  - `unit_margin_egp`
- Evaluates a stratified random `70% / 15% / 15%` split (`318,654` train / `68,283` val / `68,284` test, `scale_pos_weight=660.11`).
- Achieves Test `PR-AUC: 0.9846` and `ROC-AUC: 0.9941` (optimal threshold `0.2828`, Precision `0.9519`, Recall `0.9612`, F1 `0.9565`, confusion matrix `[[68176, 5], [4, 99]]`) and persists `s3://smart-lakehouse/models/shelfmind/baseline_v1/`.
- **Key Finding:** Random row splitting introduces temporal leakage across adjacent daily SKU snapshots, inflating offline metrics relative to real-world forward prediction.

### C. [`02_temporal_validation_and_shap.ipynb`](../shelfmind-ai-model/02_temporal_validation_and_shap.ipynb) — Production Out-of-Time Champion (`production_oot_v1`)
- **Leakage Remediation:** Explicitly drops `negative_on_hand_flag` before training so the model relies on genuine operational inventory patterns rather than post-facto flags.
- **Strict Out-of-Time (OOT) Temporal Split:**
  - **Train (`< 2024-10-01`):** `342,992` rows (`scale_pos_weight=906.39`)
  - **Validation (`2024-10-01` to `2024-10-31`):** `37,830` rows
  - **Test (`2024-11-01` to `2024-12-30`):** `74,399` rows (`218` positive mismatch events)
- **Model Hyperparameters (`XGBClassifier`):** `n_estimators=500`, `max_depth=6`, `learning_rate=0.07`, `subsample=0.8`, `colsample_bytree=0.8`, `tree_method="hist"`, `eval_metric="aucpr"`, `early_stopping_rounds=30`.
- **Verified Production Metrics (OOT Test Set):**
  - **PR-AUC:** `0.8218` | **ROC-AUC:** `0.9939`
  - **Optimal Decision Threshold:** `0.1242`
  - **Precision:** `1.0000` (`0` False Positives) | **Recall:** `0.7385` | **F1-Score:** `0.8496` | **Accuracy:** `0.9992`
  - **Confusion Matrix:** `[[74181, 0], [57, 161]]`
- **SHAP Explainability & Scoring:** Patches XGBoost 3.x bracketed `base_score` for `shap.TreeExplainer`, saves `shap_summary.png`, scores the latest snapshot date (`2024-12-30`, flagging `3` high-risk alerts), uploads artifacts to `s3://smart-lakehouse/models/shelfmind/production_oot_v1/`, and registers Glue table `gold.platinum_ml_mismatch_predictions` pointing to `s3://smart-lakehouse/platinum/ml_mismatch_predictions/`.

> **Note on Legacy Comments in `00`–`02`:** Earlier comments and helper references in notebooks `00`–`02` referred to `config.PLATINUM_PARQUET_S3`, even though the dataset schema is the 24-column Gold daily inventory balance table. Notebook `03` and the updated batch inference script resolve this ambiguity by querying the Gold Iceberg tables directly via Amazon Athena.

### D. [`03_feature_engineering_and_tuning.ipynb`](../shelfmind-ai-model/03_feature_engineering_and_tuning.ipynb) — Gold SQL Window Features, Optuna HPO & Champion Gate
- **Direct Gold Layer Extraction (`ml_config` / Amazon Athena):** Queries:
  ```sql
  SELECT ...
  FROM "fact_inventory_daily_balance" f
  LEFT JOIN "dim_product" p ON f.product_key = p.product_key
  WHERE p.is_active = true
  ```
- **Temporal Feature Expansion (29 Total Features):** Adds **5 SQL window features** computed per SKU/warehouse partition plus **1 Python derived feature**:
  1. `on_hand_diff_1d` (1-day stock delta)
  2. `on_hand_avg_7d` (7-day rolling mean on-hand balance)
  3. `allocated_avg_7d` (7-day rolling mean allocated units)
  4. `allocated_max_7d` (7-day rolling peak allocated units)
  5. `stockout_days_14d` (14-day rolling count of stockout days)
  6. `on_hand_vs_7d_avg` (Python deviation ratio against 7-day rolling average)
- **Optuna Hyperparameter Optimization (`20` Trials, `TPESampler`):**
  - Best Validation `PR-AUC`: `0.8225`
  - OOT Test `PR-AUC`: `0.7987` | `ROC-AUC`: `0.9941` | Threshold: `0.6846` | Precision: `1.0000` | Recall: `0.5917`
- **Automated Champion-Challenger Gate:** Compares Challenger v2 OOT Test PR-AUC (`0.7987`) against the Champion `production_oot_v1` threshold (`0.8218`):
  ```python
  if oot_pr_auc_v2 > 0.8218:
      # Promote challenger
  else:
      # [KEEP] Current production_oot_v1 (0.8218) remains the best model. No changes needed.
  ```
  As a result, **`production_oot_v1` remains the active production champion**, preventing overfitting to a single validation month.
- **Updated Batch Inference Script:** Generates `/home/ec2-user/SageMaker/shelfmind-project/src/inference_pipeline.py` to pull a **15-day lookback window from Gold** around `MAX(snapshot_date)` in Athena, compute identical rolling window features without future leakage, score active SKU-warehouse snapshots, and write partitioned predictions (`partitioned by snapshot_date`) to S3 Platinum.

---

## 4. Model Evaluation Comparison

| Model Version | Data Source & Split | Features | Threshold | PR-AUC | ROC-AUC | Precision | Recall | F1 | Confusion Matrix | Status |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- | :--- |
| **`baseline_v1`** (`01`) | Random Stratified 70/15/15 | 24 | `0.2828` | `0.9846` | `0.9941` | `0.9519` | `0.9612` | `0.9565` | `[[68176, 5], [4, 99]]` | Baseline (has temporal leakage) |
| **`production_oot_v1`** (`02`) | Strict Out-of-Time (Nov–Dec Test) | 23 | `0.1242` | **`0.8218`** | `0.9939` | **`1.0000`** | **`0.7385`** | **`0.8496`** | `[[74181, 0], [57, 161]]` | **Active Production Champion** |
| **`challenger_v2`** (`03`) | Gold Window + Optuna (20 trials, OOT Test) | 29 | `0.6846` | `0.7987` | `0.9941` | `1.0000` | `0.5917` | — | — | Not promoted (`0.7987 <= 0.8218`) |

---

## 5. Production Prediction Output Schema

Batch predictions are persisted in Parquet format at `s3://smart-lakehouse/platinum/ml_mismatch_predictions/` (partitioned by `snapshot_date`) and registered in AWS Glue Catalog under `gold.platinum_ml_mismatch_predictions`:

| Column | Type | Description |
| :--- | :--- | :--- |
| `mismatch_risk_score` | `double` | Predicted probability `[0.0, 1.0]` of an inventory ledger discrepancy |
| `high_risk_alert` | `boolean / int` | Alert indicator (`True` when score exceeds the champion threshold `0.1242`) |
| `value_at_risk_egp` | `double` | Financial stock valuation exposed at risk in Egyptian Pounds (EGP) |
| `model_version` | `string` | Active champion tag (e.g., `production_oot_v1`) |
| `snapshot_date` | `string / date` | Partition column matching the scored daily Gold snapshot |

---

## 6. Airflow & SageMaker Pipeline Orchestration (`NotebookJobStep`)

Rather than executing notebooks manually in Jupyter, automated runs are wired through **SageMaker Pipelines (`sagemaker==2.257.7`)** and **Apache Airflow**:

1. **Pipeline Registration (`sagemaker_pipeline/register_pipeline.py`):**
   - Run on notebook instance `shelfmind-ai` (`ml.t3.medium`), registering AWS SageMaker Pipeline `shelfmind-ml-pipeline` which chains two `NotebookJobStep` executions (defaulting to `ml.m5.large`, `volume_size=30` GB, configurable via `InstanceType`, kernel `python3`, `SmartLakeSageMakerExecutionRole`):
     1. `02_temporal_validation_and_shap.ipynb`
     2. `03_feature_engineering_and_tuning.ipynb` (depends on step 1)
   - Uses S3 staging in `smart-lakehouse` for notebook inputs/outputs (`NotebookJobStep` supports `input_notebook`, `image_uri`, `kernel_name`, `role`, `s3_root_uri`, `parameters`, `environment_variables`, `instance_type`, `volume_size`, `max_retry_attempts`, `max_runtime_in_seconds`, `additional_dependencies`).
2. **Airflow Execution Gate (`dags/dag_raw_ingestion_s3.py`):**
   - Upstream Airflow stages enforce `Bronze` ➔ `Silver` ➔ `Gold` completion barriers before starting ML inference.
   - Once the Gold mart job completes, Airflow triggers the SageMaker Pipeline execution (`trigger_sagemaker_ml_pipeline`) asynchronously or synchronously depending on DAG parameters, while the Silver-fed Glue prescriptive engine remains an optional downstream task.
