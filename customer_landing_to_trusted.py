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

# ── 1. Read customer data from S3 landing zone ─────────────────────────────
customer_landing = glueContext.create_dynamic_frame.from_options(
    format_options={"multiline": False},
    connection_type="s3",
    format="json",
    connection_options={
        "paths": ["s3://stedi-project-asma/customer/landing/"],
        "recurse": True,
    },
    transformation_ctx="customer_landing",
)

# ── 2. Convert to Spark DataFrame and run SQL filter ───────────────────────
customer_landing.toDF().createOrReplaceTempView("customer_landing")

# Keep ONLY customers who have agreed to share data for research
# (shareWithResearchAsOfDate must not be null and not zero)
customer_trusted_df = spark.sql("""
    SELECT *
    FROM customer_landing
    WHERE sharewithresearchasofdate IS NOT NULL
      AND sharewithresearchasofdate != 0
""")

customer_trusted_dyf = DynamicFrame.fromDF(
    customer_trusted_df, glueContext, "customer_trusted_dyf"
)

# ── 3. Write to S3 trusted zone and update Glue catalog ───────────────────
glueContext.write_dynamic_frame.from_catalog(
    frame=customer_trusted_dyf,
    database="stedi",
    table_name="customer_trusted",
    additional_options={
        "enableUpdateCatalog": True,
        "updateBehavior": "UPDATE_IN_DATABASE",
    },
    transformation_ctx="customer_trusted_sink",
)

# Fallback: also write directly to S3 in case catalog sink is not configured
glueContext.write_dynamic_frame.from_options(
    frame=customer_trusted_dyf,
    connection_type="s3",
    format="json",
    connection_options={
        "path": "s3://stedi-project-asma/customer/trusted/",
        "partitionKeys": [],
    },
    transformation_ctx="customer_trusted_s3_sink",
)

job.commit()
