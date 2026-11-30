from pathlib import Path

from aws_cdk import aws_glue as glue
from aws_cdk import aws_s3_assets as s3_assets
from constructs import Construct

SCRIPT_PATH = Path(__file__).parent / "script.py"


class TransferIncrementalDataJob(Construct):
    """Python Shell job: copies new DynamoDB export data-shard files from the
    raw incremental export prefix into a flat per-day prefix, skipping
    manifest files and already-processed subfolders. No Spark cluster needed
    for this pure S3 file-copy task.
    """

    JOB_NAME = "transfer-incremental-data-inside-s3"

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
            description=(
                "Copies new DynamoDB raw export data files into "
                "raw/dynamodb-incremental/data/<subfolder>/, skipping manifests "
                "and subfolders already processed."
            ),
            role=role_arn,
            command=glue.CfnJob.JobCommandProperty(
                name="pythonshell",
                script_location=script_asset.s3_object_url,
                python_version="3.9",
            ),
            default_arguments={
                "--job-language": "python",
                "library-set": "analytics",
                "--enable-glue-datacatalog": "",
                "--enable-job-insights": "false",
                "--enable-observability-metrics": "false",
                "--TempDir": f"s3://{glue_assets_bucket}/temporary/",
            },
            glue_version="3.0",
            max_capacity=0.0625,
            timeout=15,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(
                max_concurrent_runs=1
            ),
        )
