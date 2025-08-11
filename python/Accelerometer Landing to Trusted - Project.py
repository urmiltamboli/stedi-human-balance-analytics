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

# Script generated for node Customer Trusted
CustomerTrusted_node1754868572261 = glueContext.create_dynamic_frame.from_catalog(database="project", table_name="customer_trusted", transformation_ctx="CustomerTrusted_node1754868572261")

# Script generated for node Accelerometer  Landing
AccelerometerLanding_node1754864713067 = glueContext.create_dynamic_frame.from_catalog(database="project", table_name="accelerometer_landing", transformation_ctx="AccelerometerLanding_node1754864713067")

# Script generated for node Join
Join_node1754868610766 = Join.apply(frame1=AccelerometerLanding_node1754864713067, frame2=CustomerTrusted_node1754868572261, keys1=["user"], keys2=["email"], transformation_ctx="Join_node1754868610766")

# Script generated for node SQL Query
SqlQuery5452 = '''
select user,timestamp, x,y, z from myDataSource
'''
SQLQuery_node1754868651490 = sparkSqlQuery(glueContext, query = SqlQuery5452, mapping = {"myDataSource":Join_node1754868610766}, transformation_ctx = "SQLQuery_node1754868651490")

# Script generated for node Change Schema
ChangeSchema_node1754865152478 = ApplyMapping.apply(frame=SQLQuery_node1754868651490, mappings=[("user", "string", "user", "string"), ("timestamp", "bigint", "timestamp", "bigint"), ("x", "double", "x", "float"), ("y", "double", "y", "float"), ("z", "double", "z", "float")], transformation_ctx="ChangeSchema_node1754865152478")

# Script generated for node Trusted Accelerometer Zone
EvaluateDataQuality().process_rows(frame=ChangeSchema_node1754865152478, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1754777177326", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
TrustedAccelerometerZone_node1754777474712 = glueContext.getSink(path="s3://udacity-stedi-project-ut/accelerometer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="TrustedAccelerometerZone_node1754777474712")
TrustedAccelerometerZone_node1754777474712.setCatalogInfo(catalogDatabase="project",catalogTableName="accelerometer_trusted")
TrustedAccelerometerZone_node1754777474712.setFormat("json")
TrustedAccelerometerZone_node1754777474712.writeFrame(ChangeSchema_node1754865152478)
job.commit()