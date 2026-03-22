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

# ── 1. Read customer_trusted from Glue Data Catalog ───────────────────────
customer_trusted = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="customer_trusted",
    transformation_ctx="customer_trusted",
)

# ── 2. Read accelerometer_trusted from Glue Data Catalog ──────────────────
accelerometer_trusted = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="accelerometer_trusted",
    transformation_ctx="accelerometer_trusted",
)

# ── 3. Register as SQL views ───────────────────────────────────────────────
customer_trusted.toDF().createOrReplaceTempView("customer_trusted")
accelerometer_trusted.toDF().createOrReplaceTempView("accelerometer_trusted")

# ── 4. Inner join on email — keep ONLY customer columns ───────────────────
# This ensures we only keep customers who actually have accelerometer readings
customers_curated_df = spark.sql("""
    SELECT DISTINCT
        c.serialnumber,
        c.sharewithpublicasofdate,
        c.birthday,
        c.registrationdate,
        c.sharewithresearchasofdate,
        c.customername,
        c.email,
        c.lastupdatedate,
        c.phone,
        c.sharewithfriendsasofdate
    FROM customer_trusted c
    INNER JOIN accelerometer_trusted a
        ON c.email = a.user
""")

customers_curated_dyf = DynamicFrame.fromDF(
    customers_curated_df, glueContext, "customers_curated_dyf"
)

# ── 5. Write to S3 curated zone and update Glue catalog ───────────────────
glueContext.write_dynamic_frame.from_catalog(
    frame=customers_curated_dyf,
    database="stedi",
    table_name="customers_curated",
    additional_options={
        "enableUpdateCatalog": True,
        "updateBehavior": "UPDATE_IN_DATABASE",
    },
    transformation_ctx="customers_curated_sink",
)

glueContext.write_dynamic_frame.from_options(
    frame=customers_curated_dyf,
    connection_type="s3",
    format="json",
    connection_options={
        "path": "s3://stedi-project-asma/customer/curated/",
        "partitionKeys": [],
    },
    transformation_ctx="customers_curated_s3_sink",
)

job.commit()
