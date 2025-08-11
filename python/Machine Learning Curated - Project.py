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

# Script generated for node Accerelometer Trusted
AccerelometerTrusted_node1754873649796 = glueContext.create_dynamic_frame.from_catalog(database="project", table_name="accelerometer_trusted", transformation_ctx="AccerelometerTrusted_node1754873649796")

# Script generated for node Step Trainer Trusted
StepTrainerTrusted_node1754873631945 = glueContext.create_dynamic_frame.from_catalog(database="project", table_name="step_trainer_trusted", transformation_ctx="StepTrainerTrusted_node1754873631945")

# Script generated for node SQL Query
SqlQuery5226 = '''
SELECT * FROM step_trainer_trusted 
join accelerometer_trusted
on step_trainer_trusted.sensorreadingtime = accelerometer_trusted.timestamp
'''
SQLQuery_node1754873791994 = sparkSqlQuery(glueContext, query = SqlQuery5226, mapping = {"step_trainer_trusted":StepTrainerTrusted_node1754873631945, "accelerometer_trusted":AccerelometerTrusted_node1754873649796}, transformation_ctx = "SQLQuery_node1754873791994")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1754873791994, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1754873452227", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1754873901569 = glueContext.getSink(path="s3://udacity-stedi-project-ut/machine-learning/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1754873901569")
AmazonS3_node1754873901569.setCatalogInfo(catalogDatabase="project",catalogTableName="machine_learning_curated")
AmazonS3_node1754873901569.setFormat("json")
AmazonS3_node1754873901569.writeFrame(SQLQuery_node1754873791994)
job.commit()