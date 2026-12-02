from databricks.connect import DatabricksSession

spark = DatabricksSession.builder.serverless().getOrCreate()

CATALOG = "cs4411"
SCHEMA = "omicsQ"

DB = f"{CATALOG}.{SCHEMA}"
S = f"{DB}.silver"

G = f"{DB}.gold_gene_expression"

spark.sql(f"""
CREATE OR REPLACE TABLE {G}
USING DELTA
AS

WITH cleaned AS (
    SELECT
        gene_id,
        cancer_type,
        type,
        CASE
            WHEN tpm BETWEEN 0 AND 1000000 THEN tpm
            ELSE NULL
        END AS tpm
    FROM {S}
)

SELECT
    gene_id,
    cancer_type,
    type,

    COUNT(tpm) AS n_samples,
    COUNT(*) - COUNT(tpm) AS n_invalid,

    SUM(tpm) AS sum_tpm,
    AVG(tpm) AS mean_tpm,
    STDDEV_SAMP(tpm) AS std_tpm,

    MIN(tpm) AS min_tpm,
    MAX(tpm) AS max_tpm,

    COUNT_IF(tpm >= 1.0) AS n_expressed

FROM cleaned

GROUP BY
    gene_id,
    cancer_type,
    type
""").collect()

print(f"Created {G}")

A = f"{DB}.gold_gene_association"

spark.sql(f"""
CREATE OR REPLACE TABLE {A}
USING DELTA AS
WITH tumor AS (
    SELECT *
    FROM {G}
    WHERE type = 'T'
      AND n_samples > 0
      AND cancer_type IS NOT NULL
),

normal AS (
    SELECT *
    FROM {G}
    WHERE type = 'N'
      AND n_samples > 0
      AND cancer_type IS NOT NULL
),

-- T vs. N Block.
tumor_normal AS (
    SELECT
        t.gene_id,
        t.cancer_type,

        t.mean_tpm AS tumor_tpm,
        n.mean_tpm AS normal_tpm,

        t.n_samples AS n_tumor,
        n.n_samples AS n_normal,

        t.n_expressed AS expressed_tumor,
        n.n_expressed AS expressed_normal,

        'tumor_vs_normal' AS comparison

    FROM tumor t
    INNER JOIN normal n
        ON t.gene_id = n.gene_id
        AND t.cancer_type = n.cancer_type
),

-- Aggregate expression across all tumor samples
tumor_totals AS (
    SELECT
        gene_id,
        SUM(sum_tpm) AS total_tpm,
        SUM(n_samples) AS total_samples,
        SUM(n_expressed) AS total_expressed

    FROM tumor
    GROUP BY gene_id
),

-- T vs. OT Block.
one_vs_rest AS (
    SELECT
        t.gene_id,
        t.cancer_type,

        t.mean_tpm AS tumor_tpm,

        GREATEST(
            0.0,
            (a.total_tpm - t.sum_tpm) /
            NULLIF(a.total_samples - t.n_samples, 0)
        ) AS normal_tpm,

        t.n_samples AS n_tumor,

        a.total_samples - t.n_samples
            AS n_normal,

        t.n_expressed AS expressed_tumor,

        a.total_expressed - t.n_expressed
            AS expressed_normal,

        'tumor_vs_other_cancers' AS comparison

    FROM tumor t
    INNER JOIN tumor_totals a
        ON t.gene_id = a.gene_id

    WHERE a.total_samples > t.n_samples
),

combined AS (
    SELECT * FROM tumor_normal
    UNION ALL
    SELECT * FROM one_vs_rest
),

filtered AS (
    SELECT
        *,
        expressed_tumor / n_tumor
            AS tumor_prevalence,

        expressed_normal / n_normal
            AS normal_prevalence

    FROM combined

    WHERE n_tumor >= 10
      AND n_normal >= 10
),

scored AS (
    SELECT
        *,
        LOG2(
            (tumor_tpm + 1.0) /
            (normal_tpm + 1.0)
        ) AS log2_fc

    FROM filtered

    WHERE
        (tumor_tpm >= 1 AND tumor_prevalence >= 0.2)
        OR
        (normal_tpm >= 1 AND normal_prevalence >= 0.2)
)

SELECT
    *,
    ABS(log2_fc) AS association_score,

    CASE
        WHEN log2_fc > 0 THEN 'HIGHER'
        WHEN log2_fc < 0 THEN 'LOWER'
        ELSE 'UNCHANGED'
    END AS direction

FROM scored
""").collect()

print(f"Created {A}")

O = f"{DB}.gold_top_genes"

spark.sql(f"""
CREATE OR REPLACE TABLE {O}
USING DELTA
AS

WITH ranked AS (
    SELECT
        gene_id,
        cancer_type,
        comparison,
        tumor_tpm,
        normal_tpm,
        log2_fc,
        association_score,
        direction,
        n_tumor,
        n_normal,

        ROW_NUMBER() OVER (
            PARTITION BY cancer_type, comparison
            ORDER BY association_score DESC, gene_id ASC
        ) AS rank

    FROM {A}

    WHERE association_score > 0
)

SELECT *
FROM ranked
WHERE rank <= 5
""").collect()

print(f"Created {O}")

