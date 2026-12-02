from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

spark = DatabricksSession.builder.serverless().getOrCreate()

CATALOG = "cs4411"
SCHEMA = "omicsQ"
VOLUME = "data"

S = f"{CATALOG}.{SCHEMA}.silver"
O = f"{CATALOG}.{SCHEMA}.silver_clinical"

PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/patient_info.csv"

df = (
    spark.read
    .option("header", "true")
    .option("sep", ",")
    .option("inferSchema", "false")
    .csv(PATH)
)

# Standardize missing values.
missing = ["", "NA", "N/A", "NAN", "NULL", 
           "UNKNOWN", "[UNKNOWN]",
           "[NOT AVAILABLE]", "[NOT APPLICABLE]", "[NOT EVALUATED]",
           "[DISCREPANCY]"]

for c in df.columns:
    value = F.trim(F.col(c))

    df = df.withColumn(
        c,
        F.when(F.upper(value).isin(missing), None).otherwise(value)
    )

df = (
    df.withColumnRenamed("bcr_patient_barcode", "patient_id")
    .withColumn("patient_id", F.upper(F.trim("patient_id")))
    .withColumn("age",
                F.coalesce(F.expr("try_cast(age_at_initial_pathologic_diagnosis AS DOUBLE)"),
                           F.expr("try_cast(age_at_diagnosis AS DOUBLE)")).cast("int"))
    .withColumn("histology",
                F.coalesce("histologic_diagnosis","histological_type"))
    .withColumnRenamed("ajcc_pathologic_tumor_stage", 
                       "tumor_stage")
    .withColumnRenamed("tobacco_smoking_history_indicator", 
                       "smoking_history")
    .withColumnRenamed("family_history_cancer_indicator", 
                       "family_history")
    .withColumnRenamed("history_other_malignancy", 
                       "previous_malignancy")
    .select("patient_id", "age", "gender", "race", "ethnicity",
            "histology", "tumor_stage", "smoking_history", "previous_malignancy",
            "family_history", "vital_status")
)

categorical_cols = ["gender", "race", "ethnicity", "histology", "tumor_stage", 
                    "smoking_history", "previous_malignancy", "family_history", 
                    "vital_status"]

for c in categorical_cols:
    df = df.withColumn(c, F.upper(F.col(c)))

df = df.withColumn(
    "smoking_history",
    F.when(F.col("smoking_history") == "LIFELONG NON-SMOKER", "NEVER")
    .when(F.col("smoking_history").startswith("CURRENT REFORMED SMOKER"), "FORMER")
    .when(F.col("smoking_history") == "CURRENT SMOKER", "CURRENT")
    .otherwise(F.col("smoking_history"))
)

patients = (
    spark.table(S)
    .filter(F.col("type") == "T")
    .select(
        F.substring(F.upper(F.regexp_replace(F.trim("sample_id"), r"\.", "-")), 1, 12)
        .alias("patient_id"), "cancer_type")
        .distinct()
)

# Ensure clinical records have unique patient IDs.
assert (
    df.groupBy("patient_id")
    .count()
    .filter(F.col("count") > 1)
    .limit(1)
    .count() == 0
), "Duplicate clinical patient IDs detected."

# Identify patients without clinical metadata.
unmatched = patients.join(
    df.select("patient_id"),
    on="patient_id",
    how="left_anti"
)

print("Patients without clinical metadata:")
print(unmatched.count())

# Identify clinical records without an expression cohort.
unmatched_clinical = df.join(
    patients.select("patient_id").distinct(),
    on="patient_id",
    how="left_anti"
)

print("Clinical records without an expression cohort:")
print(unmatched_clinical.count())

# Integrate clinical information and cancer classifications.
clinical = (
    patients.join(
        df,
        on="patient_id",
        how="left"
    )
    .select(
        "patient_id",
        "cancer_type",
        *[c for c in df.columns if c != "patient_id"]
    )
)

(
    clinical.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(O)
)

print(f"Created {O}")

clinical.printSchema()
clinical.show(10, truncate=False)