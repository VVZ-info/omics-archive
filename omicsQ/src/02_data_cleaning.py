from databricks.connect import DatabricksSession
import pyspark.sql

spark = DatabricksSession.builder.serverless().getOrCreate()

CATALOG = "cs4411"
SCHEMA = "omicsQ"

O = f"{CATALOG}.{SCHEMA}.silver"
BATCH_SIZE = 100

types = ["N", "T"]

B = True
for type in types:
    source = f"{CATALOG}.{SCHEMA}.bronze_{type}"
    df = spark.table(source)
    df = df.drop(df.columns[0])       # Remove accessory .csv index col.

    cols = [c for c in df.columns if c != "gene_id"]

    # To_long.
    for i in range(0, len(cols), BATCH_SIZE):
        batch = cols[i:i+BATCH_SIZE]
        long_df = (
            df.select("gene_id", *batch)
            .unpivot(
                ids="gene_id",
                values=batch,
                variableColumnName="sample_id",
                valueColumnName="#"
            )
            .withColumn(
                "#", pyspark.sql.functions.col("#").cast("long")
            )
            .withColumn(
                "type", pyspark.sql.functions.lit(type)
            )
            .select(
                "gene_id",
                "sample_id",
                "#",
                "type"
            )
        )

        (
            long_df.write
            .format("delta")
            .mode("overwrite" if B else "append")
            .saveAsTable(O)
        )

        B = False

    print(f"Processed {type}: {len(cols)} samples")

print("Created Long Table.")