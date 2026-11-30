from pathlib import Path
from typing import Optional

from aws_cdk import aws_glue as glue
from aws_cdk import aws_s3_assets as s3_assets
from constructs import Construct

SCRIPT_PATH = Path(__file__).parent / "script.py"


class OrbitingDataJob(Construct):
    """Full rebuild: reads the orbiting-data DynamoDB catalog table and writes
    cleaned, monthly-partitioned Parquet to s3://<bucket>/cleaned/.

    This is a full re-read of the whole source table on every run (not an
    incremental append), so job bookmarks must stay disabled here.
    """

    JOB_NAME = "orbiting-data-job"

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        role_arn: str,
        glue_assets_bucket: str,
        cross_account_dynamodb_account: Optional[str] = None,
    ) -> None:
        super().__init__(scope, construct_id)

        script_asset = s3_assets.Asset(self, "Script", path=str(SCRIPT_PATH))

        default_arguments = {
            "--job-language": "python",
            "--job-bookmark-option": "job-bookmark-disable",
            "--enable-glue-datacatalog": "",
            "--enable-continuous-cloudwatch-log": "true",
            "--enable-job-insights": "true",
            "--enable-observability-metrics": "true",
            "--enable-metrics": "",
            "--enable-spark-ui": "true",
            "--TempDir": f"s3://{glue_assets_bucket}/temporary/",
            "--spark-event-logs-path": f"s3://{glue_assets_bucket}/sparkHistoryLogs/",
            "--conf": (
                "spark.eventLog.rolling.enabled=true "
                "--conf spark.sql.catalog.glue_catalog.glue.skip-name-validation=true"
            ),
        }
        # Read the DynamoDB table cross-account via the read-only role there, instead of the local Catalog table.
        if cross_account_dynamodb_account:
            default_arguments["--dynamodb_account"] = cross_account_dynamodb_account

        self.job = glue.CfnJob(
            self,
            "Job",
            name=self.JOB_NAME,
            description="job for processing data from orbiting-data ddb table",
            role=role_arn,
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                script_location=script_asset.s3_object_url,
                python_version="3",
            ),
            default_arguments=default_arguments,
            glue_version="5.1",
            worker_type="G.1X",
            number_of_workers=10,
            timeout=480,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(
                max_concurrent_runs=1
            ),
        )
