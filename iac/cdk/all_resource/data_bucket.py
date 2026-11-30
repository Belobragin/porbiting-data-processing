from aws_cdk import RemovalPolicy
from aws_cdk import aws_s3 as s3
from constructs import Construct


class DataBucket(Construct):
    """Project-wide S3 bucket collecting all orbiting-data-processing data
    (raw DynamoDB exports, cleaned Parquet, Iceberg warehouse).

    Mirrors the existing "orbiting-data-for-glue" bucket's configuration:
    SSE-S3 encryption, full public access block, bucket-owner-enforced
    (ACLs disabled), no versioning, no lifecycle rules. Bucket names are
    globally unique across all AWS accounts, so a new account needs its
    own distinct name here - it cannot reuse "orbiting-data-for-glue".
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        bucket_name: str,
    ) -> None:
        super().__init__(scope, construct_id)

        self.bucket = s3.Bucket(
            self,
            "Bucket",
            bucket_name=bucket_name,
            encryption=s3.BucketEncryption.S3_MANAGED,
            bucket_key_enabled=True,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            object_ownership=s3.ObjectOwnership.BUCKET_OWNER_ENFORCED,
            versioned=False,
            removal_policy=RemovalPolicy.RETAIN,
        )
