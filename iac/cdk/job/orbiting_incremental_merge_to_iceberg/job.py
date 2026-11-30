from pathlib import Path

from aws_cdk import aws_glue as glue
from aws_cdk import aws_s3_assets as s3_assets
from constructs import Construct

SCRIPT_PATH = Path(__file__).parent / "script.py"


class OrbitingIncrementalMergeToIcebergJob(Construct):
    """MERGE INTO the Iceberg table from the cleaned incremental staging Parquet.

    Bookmarks stay enabled here: the staging prefix is genuinely append-only
    incremental output from the upstream cleanup job, so tracking "already
    merged" files is correct (and the MERGE itself is idempotent on sat_id +
    orbiting_date as a safety net).
    """

    JOB_NAME = "orbiting-incremental-merge-to-iceberg"

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        role_arn: str,
        glue_assets_bucket: str,
    ) -> None:
        super().__init__(scope, construct_id)

        script_asset = s3_assets.Asset(self, "Script", path=str(SCRIPT_PATH))

        self.job = glue.CfnJob(
            self,
            "Job",
            name=self.JOB_NAME,
            description="incrementally add orbiting data items to the iceberg table",
            role=role_arn,
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                script_location=script_asset.s3_object_url,
                python_version="3",
            ),
            default_arguments={
                "--job-language": "python",
                "--job-bookmark-option": "job-bookmark-enable",
                "--datalake-formats": "iceberg",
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
            },
            glue_version="5.1",
            worker_type="G.1X",
            number_of_workers=2,
            timeout=30,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(
                max_concurrent_runs=1
            ),
        )
