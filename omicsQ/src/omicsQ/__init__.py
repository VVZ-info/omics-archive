from databricks.connect import DatabricksSession

spark = (
    DatabricksSession.builder
    .profile("vzhang44")
    .serverless()
    .getOrCreate()
)

print("Testing Spark connection...")
spark.sql("SELECT 1 AS connection_test").show()

print("Testing Unity Catalog...")
spark.sql("SHOW CATALOGS").show()

print("Connection successful!")