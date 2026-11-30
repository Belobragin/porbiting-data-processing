from aws_cdk import Stack
from aws_cdk import aws_glue as glue
from constructs import Construct

# Hardcoded, not crawler-inferred: TLE data is a rigid, validated format (see
# TLESatellite in odsp/spider/app/utils/tle_format.py) - every item stored in
# DynamoDB has already passed strict parsing/checksum/range validation before
# being written, so any drift from this exact shape is a real data-format
# change that should fail loudly, not something to silently re-infer.
#
# Two corrections versus what the local-account crawler actually produced:
# first_derivative_mean_motion/second_derivative_mean_motion came out as
# "bigint" in the crawled table (an artifact of the sampled values it saw),
# but TLESatellite always stores them as Python float
# (float(...) / _parse_exponential(...) both return float) - "double" here.
COLUMNS = [
    ("satellite_name", "string"),
    ("name", "string"),
    ("date", "string"),
    ("sat_id", "string"),
    ("classification", "string"),
    ("intl_designator", "string"),
    ("epoch_year", "bigint"),
    ("epoch_day", "double"),
    ("first_derivative_mean_motion", "double"),
    ("second_derivative_mean_motion", "double"),
    ("bstar_drag_term", "double"),
    ("ephemeris_type", "bigint"),
    ("element_set_number", "bigint"),
    ("inclination", "double"),
    ("right_ascension", "double"),
    ("eccentricity", "double"),
    ("argument_of_perigee", "double"),
    ("mean_anomaly", "double"),
    ("mean_motion", "double"),
    ("revolution_number", "bigint"),
    ("sat_key", "string"),
    ("ddb_record_at", "string"),
    ("record_type", "string"),
    ("epoch_datetime", "string"),
]


class RawDataTable(Construct):
    """Glue Catalog table for the raw orbiting-data DynamoDB table, with a
    schema hardcoded from the TLE format instead of crawler-inferred.

    Used only in the cross-account case, where no crawler can run against the
    DynamoDB table at all (crawlers can't target a table in another account).
    This publishes the known-rigid schema for other consumers - Athena, other
    Glue jobs, Lake Formation - the way a crawled table normally would.

    It is NOT how orbiting-data-job itself reads the data: that job still
    does its own cross-account boto3 Scan with assumed-role credentials,
    because the Glue DynamoDB connector behind from_catalog() has no way to
    use assumed-role credentials for a table in another account, regardless
    of what this table's Location points at.
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        database_name: str,
        dynamodb_table_name: str,
        dynamodb_account: str,
    ) -> None:
        super().__init__(scope, construct_id)

        region = Stack.of(self).region
        table_parameters = {
            "classification": "dynamodb",
            "typeOfData": "table",
            "hashKey": "sat_key",
            "rangeKey": "date",
        }

        self.table = glue.CfnTable(
            self,
            "Table",
            catalog_id=Stack.of(self).account,
            database_name=database_name,
            table_input=glue.CfnTable.TableInputProperty(
                name="orbiting_data",
                table_type="EXTERNAL_TABLE",
                parameters=table_parameters,
                storage_descriptor=glue.CfnTable.StorageDescriptorProperty(
                    location=(
                        f"arn:aws:dynamodb:{region}:{dynamodb_account}:"
                        f"table/{dynamodb_table_name}"
                    ),
                    compressed=False,
                    columns=[
                        glue.CfnTable.ColumnProperty(name=name, type=col_type)
                        for name, col_type in COLUMNS
                    ],
                    serde_info=glue.CfnTable.SerdeInfoProperty(parameters={}),
                    parameters=table_parameters,
                ),
            ),
        )
