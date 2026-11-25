from databricks.connect import DatabricksSession

spark = (
    DatabricksSession.builder
    .serverless()
    .getOrCreate()
)

CATALOG = "cs4411"
spark.sql(f"USE CATALOG '{CATALOG}'")
spark.sql("""CREATE SCHEMA IF NOT EXISTS omicsQ""")
spark.sql("""CREATE VOLUME IF NOT EXISTS omicsQ.data""")