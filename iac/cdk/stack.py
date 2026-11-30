from typing import Optional

from aws_cdk import Stack
from constructs import Construct

from all_resource.data_bucket import DataBucket
from data_catalog.database import GlueDatabase
from iam.glue_role import GlueExecutionRole
from workflow.orbiting_regular_wf.workflow import OrbitingRegularWorkflow
from workflow.orbiting_start_wf.workflow import OrbitingStartWorkflow

# Matches `${ProjectName}-ml-proc-ddb-read-role` in OrbitaPermanentResourceTemplate.yml,
# where ProjectName="orbita". Update this if that template's ProjectName ever changes.
CROSS_ACCOUNT_DDB_ROLE_NAME = "orbita-ml-proc-ddb-read-role"


class OrbitingDataProcessingStack(Stack):
    """Glue jobs, crawlers and workflows for the orbiting-data pipeline.

    The DynamoDB table and S3 data bucket are owned by the CloudFormation
    stack(s) in the 'orbita' repo (account 1); this stack only references
    them by name/ARN and never creates, deletes, or copies them. The Glue
    Data Catalog database, however, is this stack's own responsibility (it
    was never defined in CloudFormation either) and is created here when
    create_glue_database is True. Names/flags are resolved at synth time
    from a JSON file under config/ (see app.py), not as CloudFormation
    parameters.
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        dynamodb_table_name: str,
        s3_bucket_name: str,
        glue_database_name: str,
        create_s3_bucket: bool = False,
        create_glue_database: bool = False,
        cross_account_dynamodb_account: Optional[str] = None,
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        dynamodb_table_arn = (
            f"arn:{self.partition}:dynamodb:{self.region}:{self.account}:"
            f"table/{dynamodb_table_name}"
        )
        # Glue auto-creates this bucket per account/region for job scripts, temp data and Spark logs.
        glue_assets_bucket = f"aws-glue-assets-{self.account}-{self.region}"

        cross_account_dynamodb_role_arn = (
            f"arn:{self.partition}:iam::{cross_account_dynamodb_account}:"
            f"role/{CROSS_ACCOUNT_DDB_ROLE_NAME}"
            if cross_account_dynamodb_account
            else None
        )

        # Only needed in a fresh account where the data bucket doesn't exist yet;
        # the original account's bucket is created/owned outside this stack.
        if create_s3_bucket:
            DataBucket(self, "DataBucket", bucket_name=s3_bucket_name)

        # Likewise only needed where the Glue database doesn't exist yet.
        database = (
            GlueDatabase(self, "Database", database_name=glue_database_name)
            if create_glue_database
            else None
        )

        role = GlueExecutionRole(
            self,
            "GlueRole",
            s3_bucket_name=s3_bucket_name,
            dynamodb_table_arn=dynamodb_table_arn,
            cross_account_dynamodb_role_arn=cross_account_dynamodb_role_arn,
        )

        OrbitingStartWorkflow(
            self,
            "StartWorkflow",
            role_arn=role.role.role_arn,
            glue_assets_bucket=glue_assets_bucket,
            database_name=glue_database_name,
            dynamodb_table_name=dynamodb_table_name,
            database=database,
            cross_account_dynamodb_account=cross_account_dynamodb_account,
        )

        OrbitingRegularWorkflow(
            self,
            "RegularWorkflow",
            role_arn=role.role.role_arn,
            glue_assets_bucket=glue_assets_bucket,
            s3_bucket_name=s3_bucket_name,
            database_name=glue_database_name,
            region=self.region,
            database=database,
        )
