from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

spark = DatabricksSession.builder.serverless().getOrCreate()

CATALOG = "cs4411"
SCHEMA = "omicsQ"
VOLUME = "data"

O = f"{CATALOG}.{SCHEMA}.silver"
PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

files = {
    "N": "N_CancerType.csv",
    "T": "T_CancerType.csv"
}

dfs = []

# Load cancer type metadata.
for tissue_type, file in files.items():

    df = (
        spark.read
        .option("header", "false")
        .option("sep", ",")
        .csv(f"{PATH}/{file}")
        .toDF("sample_id", "cancer_type")
        .withColumn("type", F.lit(tissue_type))
        .withColumn(
            "sample_id",
            F.upper(
                F.regexp_replace(F.trim("sample_id"), r"\.", "-")
            )
        )
        .withColumn(
            "cancer_type",
            F.upper(F.trim("cancer_type"))
        )
    )

    dfs.append(df)

# Concatenate normal and tumor metadata.
metadata = dfs[0].unionByName(dfs[1])

# Verify metadata keys are unique.
assert (
    metadata.groupBy("sample_id", "type")
    .count()
    .filter(F.col("count") > 1)
    .limit(1)
    .count() == 0
), "Duplicate sample identifiers detected."

# Create a temporary view, NOT a permanent table.
metadata.createOrReplaceTempView("cancer_metadata")

# Verify that expression samples match the metadata.
unmatched = spark.sql(f"""
    SELECT DISTINCT e.sample_id, e.type
    FROM {O} e
    LEFT ANTI JOIN cancer_metadata m
        ON UPPER(REPLACE(TRIM(e.sample_id), '.', '-')) = m.sample_id
        AND e.type = m.type
""")

if unmatched.limit(1).count() > 0:
    unmatched.show(20, truncate=False)
    raise ValueError("Unmatched sample identifiers detected.")

# Add cancer_type to the existing Silver table.
if "cancer_type" not in spark.table(O).columns:

    spark.sql(f"""
        ALTER TABLE {O}
        ADD COLUMNS (cancer_type STRING)
    """)

# Merge cancer classifications into the existing table.
spark.sql(f"""
    MERGE INTO {O} AS target
    USING cancer_metadata AS source
    ON UPPER(REPLACE(TRIM(target.sample_id), '.', '-'))
        = source.sample_id
        AND target.type = source.type

    WHEN MATCHED THEN
        UPDATE SET
            target.cancer_type = source.cancer_type
""")

print("Successfully integrated cancer type metadata.")

spark.table(O).show(10, truncate=False)