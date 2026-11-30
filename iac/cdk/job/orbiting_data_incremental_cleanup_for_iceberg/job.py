from pathlib import Path

from aws_cdk import aws_glue as glue
from aws_cdk import aws_s3_assets as s3_assets
from constructs import Construct

SCRIPT_PATH = Path(__file__).parent / "script.py"

# AWS-owned, read-only bucket hosting Glue Studio's built-in transforms (gs_flatten,
# gs_common). Same owner account in every region; only the region suffix changes.
GLUE_STUDIO_TRANSFORMS_ACCOUNT = "251189692203"


class OrbitingDataIncrementalCleanupJob(Construct):
    """Flattens/cleans the newly-crawled incremental DynamoDB export records and
    writes them as Parquet to s3://<bucket>/incremental-staging/, ready to be
    merged into Iceberg by the next job in the regular workflow.
    """

    JOB_NAME = "orbiting-data-incremental-cleanup-for-iceberg"

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        role_arn: str,
        glue_assets_bucket: str,
        region: str,
    ) -> None:
        super().__init__(scope, construct_id)

        script_asset = s3_assets.Asset(self, "Script", path=str(SCRIPT_PATH))
        transforms_bucket = f"aws-glue-studio-transforms-{GLUE_STUDIO_TRANSFORMS_ACCOUNT}-prod-{region}"

        self.job = glue.CfnJob(
            self,
            "Job",
            name=self.JOB_NAME,
            description="orbiting-test-data processing job",
            role=role_arn,
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                script_location=script_asset.s3_object_url,
                python_version="3",
            ),
            default_arguments={
                "--job-language": "python",
                "--job-bookmark-option": "job-bookmark-enable",
                "--extra-py-files": (
                    f"s3://{transforms_bucket}/gs_common.py,"
                    f"s3://{transforms_bucket}/gs_flatten.py"
                ),
                "--enable-glue-datacatalog": "",
                "--enable-continuous-cloudwatch-log": "true",
                "--enable-job-insights": "true",
                "--enable-observability-metrics": "true",
                "--enable-metrics": "",
                "--spark-event-logs-path": f"s3://{glue_assets_bucket}/orbiting-test-data-sparkHistoryLogs/",
                "--TempDir": f"s3://{glue_assets_bucket}/temporary/",
                "--conf": (
                    "spark.eventLog.rolling.enabled=true "
                    "--conf spark.sql.catalog.glue_catalog.glue.skip-name-validation=true"
                ),
            },
            glue_version="5.1",
            worker_type="G.1X",
            number_of_workers=10,
            timeout=480,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(
                max_concurrent_runs=1
            ),
        )
