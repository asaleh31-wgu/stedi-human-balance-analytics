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

# ── 1. Read step_trainer_trusted from Glue Data Catalog ───────────────────
step_trainer_trusted = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="step_trainer_trusted",
    transformation_ctx="step_trainer_trusted",
)

# ── 2. Read accelerometer_trusted from Glue Data Catalog ──────────────────
accelerometer_trusted = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="accelerometer_trusted",
    transformation_ctx="accelerometer_trusted",
)

# ── 3. Register as SQL views ───────────────────────────────────────────────
step_trainer_trusted.toDF().createOrReplaceTempView("step_trainer_trusted")
accelerometer_trusted.toDF().createOrReplaceTempView("accelerometer_trusted")

# ── 4. Join on matching timestamps — the ML-ready aggregated table ─────────
# Using SQL Query node approach as recommended by rubric for consistent results.
# Each step trainer reading is paired with the accelerometer reading
# at the same moment in time.
machine_learning_curated_df = spark.sql("""
    SELECT
        s.sensorreadingtime,
        s.serialnumber,
        s.distancefromobject,
        a.user,
        a.timestamp,
        a.x,
        a.y,
        a.z
    FROM step_trainer_trusted s
    INNER JOIN accelerometer_trusted a
        ON s.sensorreadingtime = a.timestamp
""")

machine_learning_curated_dyf = DynamicFrame.fromDF(
    machine_learning_curated_df, glueContext, "machine_learning_curated_dyf"
)

# ── 5. Write to S3 curated zone and update Glue catalog ───────────────────
glueContext.write_dynamic_frame.from_catalog(
    frame=machine_learning_curated_dyf,
    database="stedi",
    table_name="machine_learning_curated",
    additional_options={
        "enableUpdateCatalog": True,
        "updateBehavior": "UPDATE_IN_DATABASE",
    },
    transformation_ctx="machine_learning_curated_sink",
)

glueContext.write_dynamic_frame.from_options(
    frame=machine_learning_curated_dyf,
    connection_type="s3",
    format="json",
    connection_options={
        "path": "s3://stedi-project-asma/machine_learning/curated/",
        "partitionKeys": [],
    },
    transformation_ctx="machine_learning_curated_s3_sink",
)

job.commit()
