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

# ── 1. Read accelerometer data from S3 landing zone ───────────────────────
accelerometer_landing = glueContext.create_dynamic_frame.from_options(
    format_options={"multiline": False},
    connection_type="s3",
    format="json",
    connection_options={
        "paths": ["s3://stedi-project-asma/accelerometer/landing/"],
        "recurse": True,
    },
    transformation_ctx="accelerometer_landing",
)

# ── 2. Read customer_trusted from Glue Data Catalog ───────────────────────
customer_trusted = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="customer_trusted",
    transformation_ctx="customer_trusted",
)

# ── 3. Register both as temp SQL views ────────────────────────────────────
accelerometer_landing.toDF().createOrReplaceTempView("accelerometer_landing")
customer_trusted.toDF().createOrReplaceTempView("customer_trusted")

# ── 4. Inner join on email — keep only accelerometer columns ──────────────
# Using SQL Query node approach (most consistent per rubric hints)
accelerometer_trusted_df = spark.sql("""
    SELECT a.timestamp, a.user, a.x, a.y, a.z
    FROM accelerometer_landing a
    INNER JOIN customer_trusted c
        ON a.user = c.email
""")

accelerometer_trusted_dyf = DynamicFrame.fromDF(
    accelerometer_trusted_df, glueContext, "accelerometer_trusted_dyf"
)

# ── 5. Write to S3 trusted zone and update Glue catalog ───────────────────
glueContext.write_dynamic_frame.from_catalog(
    frame=accelerometer_trusted_dyf,
    database="stedi",
    table_name="accelerometer_trusted",
    additional_options={
        "enableUpdateCatalog": True,
        "updateBehavior": "UPDATE_IN_DATABASE",
    },
    transformation_ctx="accelerometer_trusted_sink",
)

glueContext.write_dynamic_frame.from_options(
    frame=accelerometer_trusted_dyf,
    connection_type="s3",
    format="json",
    connection_options={
        "path": "s3://stedi-project-asma/accelerometer/trusted/",
        "partitionKeys": [],
    },
    transformation_ctx="accelerometer_trusted_s3_sink",
)

job.commit()
