import logging

import boto3

BUCKET = "orbiting-data-for-glue"
INCREMENTAL_PREFIX = "raw/dynamodb-incremental/"
PROCESSED_PREFIX = f"{INCREMENTAL_PREFIX}data/"
EXPORT_MARKER = "AWSDynamoDB"

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

s3 = boto3.client("s3")


def list_subfolders(bucket, prefix):
    """Return the immediate subfolder names directly under prefix (no trailing slash)."""
    subfolders = set()
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter="/"):
        for common_prefix in page.get("CommonPrefixes", []):
            name = common_prefix["Prefix"][len(prefix):].rstrip("/")
            if name:
                subfolders.add(name)
    return subfolders


def find_new_subfolders(bucket):
    processed = list_subfolders(bucket, PROCESSED_PREFIX)
    raw_subfolders = list_subfolders(bucket, INCREMENTAL_PREFIX)
    raw_subfolders.discard("data")
    return raw_subfolders - processed


def list_export_data_files(bucket, subfolder):
    """List data-shard keys under <subfolder>/AWSDynamoDB/, skipping manifest files."""
    prefix = f"{INCREMENTAL_PREFIX}{subfolder}/{EXPORT_MARKER}/"
    keys = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith("/"):
                continue
            # the export nests a hash-named folder before "data/", so match "data" anywhere in the path
            if "data" in key[len(prefix):].split("/")[:-1]:
                keys.append(key)
    return keys


def copy_new_data(bucket, subfolder):
    keys = list_export_data_files(bucket, subfolder)
    if not keys:
        logger.info("No export data files found for subfolder %s", subfolder)
        return

    dest_prefix = f"{PROCESSED_PREFIX}{subfolder}/"
    for key in keys:
        filename = key.rsplit("/", 1)[-1]
        dest_key = f"{dest_prefix}{filename}"
        s3.copy_object(Bucket=bucket, CopySource={"Bucket": bucket, "Key": key}, Key=dest_key)
        logger.info("Copied s3://%s/%s -> s3://%s/%s", bucket, key, bucket, dest_key)


def main():
    new_subfolders = find_new_subfolders(BUCKET)
    if not new_subfolders:
        logger.info("No new incremental data subfolder found")
        return

    for subfolder in sorted(new_subfolders):
        logger.info("Processing new incremental subfolder: %s", subfolder)
        copy_new_data(BUCKET, subfolder)


if __name__ == "__main__":
    main()
