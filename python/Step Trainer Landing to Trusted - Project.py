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

# Script generated for node Step Trainer Landing
StepTrainerLanding_node1754872452752 = glueContext.create_dynamic_frame.from_catalog(database="project", table_name="step_trainer_landing", transformation_ctx="StepTrainerLanding_node1754872452752")

# Script generated for node Customer Curated
CustomerCurated_node1754872428216 = glueContext.create_dynamic_frame.from_catalog(database="project", table_name="customer_curated", transformation_ctx="CustomerCurated_node1754872428216")

# Script generated for node SQL Query
SqlQuery5110 = '''
select step_trainer_landing.* from customer_curated
join step_trainer_landing 
on customer_curated.serialnumber = step_trainer_landing.serialnumber
'''
SQLQuery_node1754872654727 = sparkSqlQuery(glueContext, query = SqlQuery5110, mapping = {"step_trainer_landing":StepTrainerLanding_node1754872452752, "customer_curated":CustomerCurated_node1754872428216}, transformation_ctx = "SQLQuery_node1754872654727")

# Script generated for node Step Trainer Trusted
EvaluateDataQuality().process_rows(frame=SQLQuery_node1754872654727, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1754872408824", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
StepTrainerTrusted_node1754873051068 = glueContext.getSink(path="s3://udacity-stedi-project-ut/step_trainer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="StepTrainerTrusted_node1754873051068")
StepTrainerTrusted_node1754873051068.setCatalogInfo(catalogDatabase="project",catalogTableName="step_trainer_trusted")
StepTrainerTrusted_node1754873051068.setFormat("json")
StepTrainerTrusted_node1754873051068.writeFrame(SQLQuery_node1754872654727)
job.commit()