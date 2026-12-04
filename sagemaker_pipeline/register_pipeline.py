# -*- coding: utf-8 -*-
"""
Register / Update the ShelfMind Intelligence AWS SageMaker ML Pipeline
using verified NotebookJobStep configuration on instance `shelfmind-ai`.

Run this script ONCE (or whenever notebooks change) from the SageMaker Notebook Instance:
  Instance:   shelfmind-ai (ml.t3.medium, notebook-al2023-v1, Python 3.10)
  Directory:  /home/ec2-user/SageMaker/shelfmind-project/
  SDK:        sagemaker==2.257.7

Usage:
  python /home/ec2-user/SageMaker/shelfmind-project/sagemaker_pipeline/register_pipeline.py
  # Optional image override if your notebooks need custom preinstalled packages:
  python /home/ec2-user/SageMaker/shelfmind-project/sagemaker_pipeline/register_pipeline.py \
      --image-uri <your-verified-eu-north-1-image-uri>

Once registered via pipeline.upsert(), Apache Airflow (`smart_warehouse_lakehouse_end_to_end`)
triggers this pipeline automatically after `gold_layer_completed`.
"""

import argparse
import inspect
import os
import sys

import boto3
import sagemaker
from sagemaker import image_uris
from sagemaker.workflow.notebook_job_step import NotebookJobStep
from sagemaker.workflow.parameters import ParameterString
from sagemaker.workflow.pipeline import Pipeline
from sagemaker.workflow.pipeline_context import PipelineSession


# ==============================================================================
# Verified AWS & SageMaker Configuration (Account 014512980425 / eu-north-1)
# ==============================================================================
AWS_ACCOUNT_ID = "014512980425"
AWS_REGION = "eu-north-1"
SAGEMAKER_ROLE_ARN = "arn:aws:iam::014512980425:role/SmartLakeSageMakerExecutionRole"

SAGEMAKER_BUCKET = "amazon-sagemaker-014512980425-eu-north-1-cyd7z4xtv0qryr"
GLUE_ASSETS_BUCKET = "aws-glue-assets-014512980425-eu-north-1"
LAKEHOUSE_BUCKET = "smart-lakehouse"

DEFAULT_PIPELINE_NAME = "shelfmind-ml-pipeline"
DEFAULT_PROJECT_DIR = "/home/ec2-user/SageMaker/shelfmind-project"
DEFAULT_NOTEBOOKS_DIR = f"{DEFAULT_PROJECT_DIR}/notebooks"

NOTEBOOK_02_NAME = "02_temporal_validation_and_shap.ipynb"
NOTEBOOK_03_NAME = "03_feature_engineering_and_tuning.ipynb"

DEFAULT_KERNEL_NAME = "python3"
DEFAULT_S3_ROOT_URI = f"s3://{SAGEMAKER_BUCKET}/shelfmind-project/notebook-jobs"
DEFAULT_INSTANCE_TYPE = "ml.g5.xlarge"
DEFAULT_DISTRIBUTION_IMAGE_URI = (
    f"175620155138.dkr.ecr.{AWS_REGION}.amazonaws.com/sagemaker-distribution-prod:1-cpu"
)


def resolve_notebook_image_uri(region: str, explicit_image_uri: str | None = None) -> str:
    """Resolve the execution container image URI for NotebookJobStep."""
    if explicit_image_uri:
        return explicit_image_uri.strip()
    env_uri = os.environ.get("SAGEMAKER_NOTEBOOK_IMAGE_URI", "").strip()
    if env_uri:
        return env_uri
    # NotebookJobStep requires a SageMaker Distribution image (or custom image with
    # sagemaker-headless-execution-driver preinstalled).
    if region == "eu-north-1":
        return DEFAULT_DISTRIBUTION_IMAGE_URI
    return image_uris.get_base_python_image_uri(region=region, py_version="310")


def collect_project_dependencies(project_dir: str, notebooks_dir: str) -> list[str]:
    """Attach optional local helper folders/files if present in project_dir or notebooks_dir."""
    deps: list[str] = []
    candidates = [
        os.path.join(project_dir, rel)
        for rel in ("requirements.txt", "src", "utils", "config", "ml_config.py", "config.py")
    ] + [
        os.path.join(notebooks_dir, rel)
        for rel in ("ml_config.py", "config.py")
    ]
    for candidate in candidates:
        if os.path.exists(candidate) and candidate not in deps:
            deps.append(candidate)
    return deps


def build_pipeline(
    pipeline_name: str = DEFAULT_PIPELINE_NAME,
    project_dir: str = DEFAULT_PROJECT_DIR,
    notebooks_dir: str = DEFAULT_NOTEBOOKS_DIR,
    image_uri: str | None = None,
    instance_type_default: str = DEFAULT_INSTANCE_TYPE,
    volume_size_gb: int = 30,
    max_runtime_seconds: int = 3600,
) -> Pipeline:
    """Construct the 2-step NotebookJobStep SageMaker Pipeline:
    Step 1: 02_temporal_validation_and_shap.ipynb
    Step 2: 03_feature_engineering_and_tuning.ipynb
    """
    nb_02_path = os.path.join(notebooks_dir, NOTEBOOK_02_NAME)
    nb_03_path = os.path.join(notebooks_dir, NOTEBOOK_03_NAME)

    missing = [p for p in (nb_02_path, nb_03_path) if not os.path.isfile(p)]
    if missing:
        raise FileNotFoundError(
            "Required notebook file(s) not found on this host: "
            + ", ".join(missing)
            + ". Run this registration script on SageMaker Notebook Instance 'shelfmind-ai' "
            "or pass --notebooks-dir."
        )

    boto_sess = boto3.Session(region_name=AWS_REGION)
    pipeline_session = PipelineSession(boto_session=boto_sess, default_bucket=SAGEMAKER_BUCKET)
    resolved_image_uri = resolve_notebook_image_uri(AWS_REGION, explicit_image_uri=image_uri)
    deps = collect_project_dependencies(project_dir, notebooks_dir)

    # Runtime parameters controllable by Airflow on each pipeline execution
    param_exec_date = ParameterString(name="ExecutionDate", default_value="manual")
    param_airflow_run_id = ParameterString(name="AirflowRunId", default_value="manual")
    param_lakehouse_bucket = ParameterString(name="LakehouseBucket", default_value=LAKEHOUSE_BUCKET)
    param_instance_type = ParameterString(name="InstanceType", default_value=instance_type_default)

    shared_env = {
        "AWS_DEFAULT_REGION": AWS_REGION,
        "AWS_ACCOUNT_ID": AWS_ACCOUNT_ID,
        "S3_LAKEHOUSE_BUCKET": LAKEHOUSE_BUCKET,
        "S3_SAGEMAKER_BUCKET": SAGEMAKER_BUCKET,
        "S3_GLUE_ASSETS_BUCKET": GLUE_ASSETS_BUCKET,
        "EXECUTION_ROLE_ARN": SAGEMAKER_ROLE_ARN,
    }

    shared_params = {
        "execution_date": param_exec_date,
        "airflow_run_id": param_airflow_run_id,
        "lakehouse_bucket": param_lakehouse_bucket,
        "region_name": AWS_REGION,
    }

    nb_step_sig = inspect.signature(NotebookJobStep.__init__).parameters

    def _build_notebook_step(
        step_name: str,
        job_name_prefix: str,
        notebook_path: str,
    ) -> NotebookJobStep:
        # NotebookJobStep validates job names must start with a letter; our filenames
        # start with digits ("02_...", "03_..."), so set a letter-prefixed job name.
        kwargs = {
            "name": step_name,
            "input_notebook": notebook_path,
            "image_uri": resolved_image_uri,
            "kernel_name": DEFAULT_KERNEL_NAME,
            "role": SAGEMAKER_ROLE_ARN,
            "s3_root_uri": DEFAULT_S3_ROOT_URI,
            "parameters": dict(shared_params),
            "environment_variables": dict(shared_env),
            "instance_type": param_instance_type,
            "volume_size": volume_size_gb,
            "max_retry_attempts": 1,
            "max_runtime_in_seconds": max_runtime_seconds,
        }
        if "notebook_job_name" in nb_step_sig:
            kwargs["notebook_job_name"] = job_name_prefix
        if deps:
            kwargs["additional_dependencies"] = list(deps)
        step = NotebookJobStep(**kwargs)
        if hasattr(step, "notebook_job_name") and not getattr(step, "notebook_job_name", None):
            step.notebook_job_name = job_name_prefix
        return step

    step_02_validation = _build_notebook_step(
        step_name="Step_02_TemporalValidationAndSHAP",
        job_name_prefix="shelfmind-nb02-validation",
        notebook_path=nb_02_path,
    )

    step_03_feature_tuning = _build_notebook_step(
        step_name="Step_03_FeatureEngineeringAndTuning",
        job_name_prefix="shelfmind-nb03-tuning",
        notebook_path=nb_03_path,
    )
    step_03_feature_tuning.add_depends_on([step_02_validation])

    return Pipeline(
        name=pipeline_name,
        parameters=[
            param_exec_date,
            param_airflow_run_id,
            param_lakehouse_bucket,
            param_instance_type,
        ],
        steps=[step_02_validation, step_03_feature_tuning],
        sagemaker_session=pipeline_session,
    )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Register ShelfMind NotebookJobStep Pipeline in AWS SageMaker (eu-north-1)."
    )
    parser.add_argument("--pipeline-name", default=DEFAULT_PIPELINE_NAME)
    parser.add_argument("--project-dir", default=DEFAULT_PROJECT_DIR)
    parser.add_argument("--notebooks-dir", default=DEFAULT_NOTEBOOKS_DIR)
    parser.add_argument("--image-uri", default=None)
    parser.add_argument("--instance-type", default=DEFAULT_INSTANCE_TYPE)
    parser.add_argument("--volume-size", type=int, default=30)
    parser.add_argument("--max-runtime", type=int, default=3600)
    parser.add_argument(
        "--start-test-run",
        action="store_true",
        help="Optionally trigger one immediate pipeline execution after upsert.",
    )
    args = parser.parse_args()

    print(f"[ShelfMind ML] SageMaker SDK version : {sagemaker.__version__}")
    print(f"[ShelfMind ML] Account / Region      : {AWS_ACCOUNT_ID} / {AWS_REGION}")
    print(f"[ShelfMind ML] Execution Role ARN    : {SAGEMAKER_ROLE_ARN}")
    print(f"[ShelfMind ML] Target Pipeline Name  : {args.pipeline_name}")
    print(f"[ShelfMind ML] Notebooks Directory   : {args.notebooks_dir}")
    print(f"[ShelfMind ML] S3 Root URI           : {DEFAULT_S3_ROOT_URI}")

    pipeline = build_pipeline(
        pipeline_name=args.pipeline_name,
        project_dir=args.project_dir,
        notebooks_dir=args.notebooks_dir,
        image_uri=args.image_uri,
        instance_type_default=args.instance_type,
        volume_size_gb=args.volume_size,
        max_runtime_seconds=args.max_runtime,
    )
    response = pipeline.upsert(
        role_arn=SAGEMAKER_ROLE_ARN,
        description=(
            "ShelfMind Intelligence ML pipeline executing "
            "02_temporal_validation_and_shap -> 03_feature_engineering_and_tuning"
        ),
    )
    pipeline_arn = response.get("PipelineArn")
    print(f"[ShelfMind ML] Pipeline upserted OK  : {pipeline_arn}")

    if args.start_test_run:
        execution = pipeline.start(
            parameters={
                "ExecutionDate": "manual-test",
                "AirflowRunId": "register_pipeline_smoke_test",
                "LakehouseBucket": LAKEHOUSE_BUCKET,
                "InstanceType": args.instance_type,
            }
        )
        print(f"[ShelfMind ML] Started execution ARN : {execution.arn}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
