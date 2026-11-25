from databricks.connect import DatabricksSession
from databricks.sdk import WorkspaceClient
import os
from pathlib import Path

spark = DatabricksSession.builder.profile("vzhang44").serverless().getOrCreate()

CATALOG = "cs4411"
SCHEMA = "omicsQ"
VOLUME = "data"

files = {
    "N": "N_FeatureCounts.csv",
    "T": "T_FeatureCounts.csv"
}

for type, file in files.items():
    path = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/{file}"

    df = (
        spark.read
        .option("header", "true")
        .option("sep", ",")
        .option("inferSchema", "false")
        .csv(path)
    )
    assert df.columns[1] == "gene_id"
    tb = f"{CATALOG}.{SCHEMA}.bronze_{type}"
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(tb)
    )
    print(f"Created {tb}")

