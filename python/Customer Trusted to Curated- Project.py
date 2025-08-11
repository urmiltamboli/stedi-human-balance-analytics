import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from awsglue import DynamicFrame

def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)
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

# Script generated for node Accelerometer Trusted
AccelerometerTrusted_node1754869999447 = glueContext.create_dynamic_frame.from_catalog(database="project", table_name="accelerometer_trusted", transformation_ctx="AccelerometerTrusted_node1754869999447")

# Script generated for node Customer Trusted
CustomerTrusted_node1754864713067 = glueContext.create_dynamic_frame.from_catalog(database="project", table_name="customer_trusted", transformation_ctx="CustomerTrusted_node1754864713067")

# Script generated for node Join
Join_node1754870027257 = Join.apply(frame1=CustomerTrusted_node1754864713067, frame2=AccelerometerTrusted_node1754869999447, keys1=["email"], keys2=["user"], transformation_ctx="Join_node1754870027257")

# Script generated for node SQL Query
SqlQuery5547 = '''
select distinct 
customername,
email,
phone,
birthday,
serialnumber,
sharewithresearchasofdate,
sharewithfriendsasofdate,
sharewithpublicasofdate,
lastupdatedate,
registrationdate
from myDataSource
'''
SQLQuery_node1754870153167 = sparkSqlQuery(glueContext, query = SqlQuery5547, mapping = {"myDataSource":Join_node1754870027257}, transformation_ctx = "SQLQuery_node1754870153167")

# Script generated for node Change Schema
ChangeSchema_node1754870971236 = ApplyMapping.apply(frame=SQLQuery_node1754870153167, mappings=[("customername", "string", "customername", "string"), ("email", "string", "email", "string"), ("phone", "string", "phone", "string"), ("birthday", "string", "birthday", "string"), ("serialnumber", "string", "serialnumber", "string"), ("sharewithresearchasofdate", "bigint", "sharewithresearchasofdate", "bigint"), ("sharewithfriendsasofdate", "bigint", "sharewithfriendsasofdate", "bigint"), ("sharewithpublicasofdate", "bigint", "sharewithpublicasofdate", "bigint"), ("lastupdatedate", "bigint", "lastupdatedate", "bigint"), ("registrationdate", "bigint", "registrationdate", "bigint")], transformation_ctx="ChangeSchema_node1754870971236")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=ChangeSchema_node1754870971236, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1754870414201", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1754871243465 = glueContext.getSink(path="s3://udacity-stedi-project-ut/customer/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1754871243465")
AmazonS3_node1754871243465.setCatalogInfo(catalogDatabase="project",catalogTableName="customer_curated")
AmazonS3_node1754871243465.setFormat("json")
AmazonS3_node1754871243465.writeFrame(ChangeSchema_node1754870971236)
job.commit()