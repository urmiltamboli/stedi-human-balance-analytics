import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
import re

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node AWS Glue Data Catalog
AWSGlueDataCatalog_node1754864713067 = glueContext.create_dynamic_frame.from_catalog(database="project", table_name="customer_landing", transformation_ctx="AWSGlueDataCatalog_node1754864713067")

# Script generated for node Change Schema
ChangeSchema_node1754865152478 = ApplyMapping.apply(frame=AWSGlueDataCatalog_node1754864713067, mappings=[("customername", "string", "customername", "string"), ("email", "string", "email", "string"), ("phone", "string", "phone", "string"), ("birthday", "string", "birthday", "string"), ("serialnumber", "string", "serialnumber", "string"), ("registrationdate", "long", "registrationdate", "bigint"), ("lastupdatedate", "long", "lastupdatedate", "bigint"), ("sharewithresearchasofdate", "long", "sharewithresearchasofdate", "bigint"), ("sharewithpublicasofdate", "long", "sharewithpublicasofdate", "bigint"), ("sharewithfriendsasofdate", "long", "sharewithfriendsasofdate", "bigint")], transformation_ctx="ChangeSchema_node1754865152478")

# Script generated for node Filter
Filter_node1754864931425 = Filter.apply(frame=ChangeSchema_node1754865152478, f=lambda row: (not(row["sharewithresearchasofdate"] == 0)), transformation_ctx="Filter_node1754864931425")

# Script generated for node Trusted Customer Zone
EvaluateDataQuality().process_rows(frame=Filter_node1754864931425, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1754777177326", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
TrustedCustomerZone_node1754777474712 = glueContext.getSink(path="s3://udacity-stedi-project-ut/customer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="TrustedCustomerZone_node1754777474712")
TrustedCustomerZone_node1754777474712.setCatalogInfo(catalogDatabase="project",catalogTableName="customer_trusted")
TrustedCustomerZone_node1754777474712.setFormat("json")
TrustedCustomerZone_node1754777474712.writeFrame(Filter_node1754864931425)
job.commit()