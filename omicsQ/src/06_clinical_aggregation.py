from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

spark = DatabricksSession.builder.serverless().getOrCreate()

CATALOG = "cs4411"
SCHEMA = "omicsQ"

DB = f"{CATALOG}.{SCHEMA}"
S = f"{DB}.silver_clinical"
O = f"{DB}.gold_cancer_profile"

spark.sql(f"""
CREATE OR REPLACE TABLE {O}
USING DELTA AS
SELECT
    cancer_type,

    COUNT(DISTINCT patient_id) AS n_patients,

    COUNT(age) AS n_age_known,

    ROUND(AVG(age), 2) AS mean_age,
    MEDIAN(age) AS median_age,
    ROUND(STDDEV_SAMP(age), 2) AS std_age,

    MIN(age) AS min_age,
    MAX(age) AS max_age,

    ROUND(
        100.0 * COUNT(age) / COUNT(*),
        2
    ) AS age_coverage
FROM {S}
GROUP BY cancer_type
""").collect()

print(f"Created {O}")

O = f"{DB}.gold_clinical_traits"
df = spark.table(S)

# Convert numerical ages into categorical age groups.
df = df.withColumn(
    "age_group",
    F.when(F.col("age").isNull(), None)
    .when(F.col("age") < 30, "Under 30")
    .when(F.col("age") < 40, "30-39")
    .when(F.col("age") < 50, "40-49")
    .when(F.col("age") < 60, "50-59")
    .when(F.col("age") < 70, "60-69")
    .when(F.col("age") < 80, "70-79")
    .otherwise("80+")
)

traits = [
    "age_group",
    "gender",
    "race",
    "ethnicity",
    "histology",
    "tumor_stage",
    "smoking_history",
    "previous_malignancy",
    "family_history",
    "vital_status"
]

# Transform the clinical table into long format.
clinical_long = (
    df.select(
        "patient_id",
        "cancer_type",
        *[
            F.col(c).cast("string").alias(c)
            for c in traits
        ]
    )
    .unpivot(
        ids=["patient_id", "cancer_type"],
        values=traits,
        variableColumnName="trait",
        valueColumnName="category"
    )
)

clinical_long.createOrReplaceTempView("clinical_long")

spark.sql(f"""
CREATE OR REPLACE TABLE {O}
USING DELTA
AS

WITH frequencies AS (
    SELECT
        cancer_type,
        trait,
        category,
        COUNT(*) AS patient_count

    FROM clinical_long

    GROUP BY
        cancer_type,
        trait,
        category
),

totals AS (
    SELECT
        *,

        SUM(patient_count) OVER (
            PARTITION BY cancer_type, trait
        ) AS total_patients,

        SUM(
            CASE
                WHEN category IS NOT NULL
                THEN patient_count
                ELSE 0
            END
        ) OVER (
            PARTITION BY cancer_type, trait
        ) AS known_count

    FROM frequencies
)

SELECT
    cancer_type,
    trait,
    category,
    patient_count,
    total_patients,
    known_count,

    CASE
        WHEN category IS NOT NULL
        THEN ROUND(
            100.0 * patient_count /
            NULLIF(known_count, 0),
            2
        )
    END AS percentage,

    ROUND(
        100.0 * known_count / total_patients,
        2
    ) AS coverage

FROM totals
""").collect()

print(f"Created {O}")

spark.sql(f"""
SELECT
    trait,
    category,
    patient_count,
    percentage,
    coverage

FROM {O}

WHERE cancer_type = 'BRCA'
  AND category IS NOT NULL

ORDER BY trait, percentage DESC
""").show(100, truncate=False)