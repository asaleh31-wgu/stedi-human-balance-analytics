import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# ── 1. Read step_trainer_landing from S3 ──────────────────────────────────
step_trainer_landing = glueContext.create_dynamic_frame.from_options(
    format_options={"multiline": False},
    connection_type="s3",
    format="json",
    connection_options={
        "paths": ["s3://stedi-project-asma/step_trainer/landing/"],
        "recurse": True,
    },
    transformation_ctx="step_trainer_landing",
)

# ── 2. Read customers_curated from Glue Data Catalog ─────────────────────
# IMPORTANT: Use Data Catalog node (not S3) for consistent results
customers_curated = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="customers_curated",
    transformation_ctx="customers_curated",
)

# ── 3. Register as SQL views ───────────────────────────────────────────────
step_trainer_landing.toDF().createOrReplaceTempView("step_trainer_landing")
customers_curated.toDF().createOrReplaceTempView("customers_curated")

# ── 4. Use EXISTS / IN instead of JOIN to avoid row duplication ───────────
# The serial number is NOT unique — using a JOIN would produce duplicate rows.
# Instead, filter step_trainer rows that have a matching serial number
# in the curated customer table. This matches what Athena produces.
step_trainer_trusted_df = spark.sql("""
    SELECT DISTINCT
        s.sensorreadingtime,
        s.serialnumber,
        s.distancefromobject
    FROM step_trainer_landing s
    WHERE s.serialnumber IN (
        SELECT serialnumber FROM customers_curated
    )
""")

step_trainer_trusted_dyf = DynamicFrame.fromDF(
    step_trainer_trusted_df, glueContext, "step_trainer_trusted_dyf"
)

# ── 5. Write to S3 trusted zone and update Glue catalog ───────────────────
glueContext.write_dynamic_frame.from_catalog(
    frame=step_trainer_trusted_dyf,
    database="stedi",
    table_name="step_trainer_trusted",
    additional_options={
        "enableUpdateCatalog": True,
        "updateBehavior": "UPDATE_IN_DATABASE",
    },
    transformation_ctx="step_trainer_trusted_sink",
)

glueContext.write_dynamic_frame.from_options(
    frame=step_trainer_trusted_dyf,
    connection_type="s3",
    format="json",
    connection_options={
        "path": "s3://stedi-project-asma/step_trainer/trusted/",
        "partitionKeys": [],
    },
    transformation_ctx="step_trainer_trusted_s3_sink",
)

job.commit()
