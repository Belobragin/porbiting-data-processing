from typing import Optional

from aws_cdk import aws_iam as iam
from constructs import Construct


class GlueExecutionRole(Construct):
    """IAM role assumed by every Glue job/crawler in this pipeline.

    Grants only what the jobs need: the AWS-managed Glue service role plus
    read/write on the external data bucket and the external DynamoDB table.
    If cross_account_dynamodb_role_arn is given, also grants permission to
    assume that role (the read-only role created in the DynamoDB table's
    own account) so jobs can reach the table cross-account.
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        s3_bucket_name: str,
        dynamodb_table_arn: str,
        cross_account_dynamodb_role_arn: Optional[str] = None,
    ) -> None:
        super().__init__(scope, construct_id)

        self.role = iam.Role(
            self,
            "Role",
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSGlueServiceRole"
                )
            ],
        )

        self.role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "s3:GetObject",
                    "s3:PutObject",
                    "s3:DeleteObject",
                    "s3:ListBucket",
                    "s3:GetBucketLocation",
                ],
                resources=[
                    f"arn:aws:s3:::{s3_bucket_name}",
                    f"arn:aws:s3:::{s3_bucket_name}/*",
                ],
            )
        )

        self.role.add_to_policy(
            iam.PolicyStatement(
                actions=["dynamodb:*"],
                resources=[dynamodb_table_arn],
            )
        )

        # Only granted when reading the DynamoDB table cross-account (--context dynamodb=<account-id>);
        # the job scripts themselves must still explicitly assume this role to use it.
        if cross_account_dynamodb_role_arn:
            self.role.add_to_policy(
                iam.PolicyStatement(
                    actions=["sts:AssumeRole"],
                    resources=[cross_account_dynamodb_role_arn],
                )
            )
