# repository for TLE data processing with AWS Glue
Batch pre-processing of TLE data

## TLE data overview
- TLE data format is a traditional way to describe satellite orbiting position. More about it in [wikipedia](https://en.wikipedia.org/wiki/Two-line_element_set)   
- TLE data format is rigid and is not prone to change   
- examples of TLE data are in the folder `./tle-ex`   


## Project overview
1. Raw TLE data are may be stored in different sources or databases. As a rule, before any processing, raw data must be cleaned, standardized and organized for search  with a relevant tool.
2. TLE format is static and immutable. Because of historical grounds, raw TLE data for this project are kept in the AWS DynamoDb table, which is regularly updated from the external TLE data sources (update script is not the part of this project). Though excellent for prime data collection and not expensive, AWS DynamoDb table is far from being convinient for random (arbitrary) data queries and has other limitations. 
3. The collected raw data need cleanup and pre-processing before quering. Since the number of the TLE data lines in the DynamoDb table is not huge (somewhere millions of data lines with the DynamoDb table size of several Gbs), and pre-processing transformations are simple and straightforward, AWS Glue is a good choice for TLE data cleanup and preparation for ML tasks.
4. For this project data are pulled from the DynamoDb table and put to the iceberg table in batches. The workflow is initiated manually on demand. 


## License and terms of use
This repo is covered by the standard `BSD 3-Clause "New" or "Revised" License`. 
For citing use the next information:
```
Vladimir Belobragin
e-mail:   vblvbl133@gmail.com
linkedin: https://www.linkedin.com/in/belovl%D0%B0d/
```


## Security
No additional measures over standard aws infrascructure security were implemented


## Project structure
Rename Makefile.example to Makefile
Makefile has single command:
```
make setcdkresource PROFILE=[aws profile] AWS_ACCOUNT=[aws account id]      AWS_RAW_DATA_ACCOUNT=[DynamoDb account id] CDK_ENV=[parameters file name] AWS_REGION=[aws region where cdk pipeline is run]
```
here: 
1. [aws profile] - profile with aws credentials, as described [here](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-files.html), must be set (no defaults)   
2. [aws account id] - aws account id, where infrastructure for AWS Glue workflows is created; must be set (no defaults)   
3. [parameters file name] - json file in the folder `./iac/cdk/config/`,  which has parameters of the infrastructure objects; parameters meaning is clear from their titles; if omitted the default prameter file is "dev.json"   
4. [DynamoDb account id] - id of the aws account with DynamoDb table, in the case when DynamoDb table is in the other account than an account where infrastructure for AWS Glue workflows is created. This parameter may be omitted, in sudh a cse DynamoDb table is implied to be present in AWS_ACCOUNT   
5. [aws region where cdk pipeline is run] - set aws region, "us-east-1" by default    

You may put default values to the Makefile

**Attention:** 
1) DynamoDb table is implied to be pre-created and not empty, filled with TLE data. Put its name to the parameter "DynamoDbTableName" in the json config file. You may get the DynamoDb schema in the file `./iac/cdk/data_catalog/raw_data_table.py`
2) CDK scripts create s3 bucket for data. If you have a preferable bucket, put it name to the parameter "S3BucketNameset and set to "false" the parameter "CreateS3Bucket" in the json config file 
3) CDK scripts create the AWS Glue database. If you have a preferable AWS Glue database, put it name to the parameter "GlueDatabaseName" and set to "false" the parameter "CreateGlueDatabase" in the json config file 


## workflows and jobs description

- workflow "orbiting start wf" is intended to put data in the DynamoDb initially. It scans DynamoDb table and collects data to the iceberg table in .parquet format. It has two jobs:
    1. orbiting-data-job                                :: cleans an prepare data from the dynamodb
    2. orbiting-data-incremental-cleanup-for-iceberg    :: put cleaned and prepared data to the iceberg table
this workflow is runned once

- workflow "orbiting-regular-wf" is intended to incrementally update iceberg table with new data. It incrementally scans DynamoDb table, sets job bookmarks to avoid re-scan on a new run, and collects incrental data to the iceberg table in .parquet format. It has three jobs: 
    1. transfer-incremental-data-inside-s3              :: takes increments from the dynamodb table and puts data to the s3 bucket to ``raw/dynamodb-incremental/data/<subfolder>` subfolder, where "subfolder" name looks like `2026-09-29_2026-09-30/` and reflects day of TLE data collection. This script is required because of DynamoDb-save-to-s3 nuances
    2. orbiting-data-incremental-cleanup-for-iceberg    :: increments cleanuo and preparation job
    3. orbiting-incremental-merge-to-iceberg            :: merges incremental data to iceberg table

workflows schemes are put to the repository
    

