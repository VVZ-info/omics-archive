from databricks.connect import DatabricksSession
import pyspark.sql

spark = DatabricksSession.builder.serverless().getOrCreate()

df = spark.table("cs4411.omicsQ.silver")
df.printSchema()

# df.groupBy("type").count().show()

# # Check for missing or invalid values.
# spark.sql(f"""
#     SELECT
#         COUNT(*) AS total_records,
#         SUM(CASE WHEN gene_id IS NULL THEN 1 ELSE 0 END)
#             AS missing_genes,
#         SUM(CASE WHEN sample_id IS NULL THEN 1 ELSE 0 END)
#             AS missing_samples,
#         SUM(CASE WHEN tpm IS NULL THEN 1 ELSE 0 END)
#             AS missing_counts,
#         SUM(CASE WHEN tpm < 0 THEN 1 ELSE 0 END)
#             AS negative_counts
#     FROM {"cs4411.omicsQ.silver"}
# """).show()

# # Check for duplicate gene/sample pairs.
# spark.sql(f"""
#     SELECT gene_id, sample_id, COUNT(*) AS occurrences
#     FROM {"cs4411.omicsQ.silver"}
#     GROUP BY gene_id, sample_id
#     HAVING COUNT(*) > 1
#     LIMIT 20
# """).show()

# spark.sql(f"""SELECT sample_id FROM {"cs4411.omicsQ.silver"} LIMIT 20""").show()