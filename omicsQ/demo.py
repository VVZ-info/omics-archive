from backend.queries import spark, query_gene, GENES

"""
Test 1: Summary.
"""

print(f"No.1-------------------------------------------------------")
spark.sql(f"""
    SELECT
        COUNT(*) AS total_records,
        COUNT(DISTINCT gene_id) AS unique_genes,
        COUNT(DISTINCT cancer_type) AS cancer_types
    FROM cs4411.omicsQ.gold_gene_association
""").show(truncate=False)


"""
Test 2: Query PySpark and Databricks API. (Gene-ID Query)
"""

print(f"No.2-------------------------------------------------------")
df_pyspark = query_gene(
    "BRCA1",
    "tumor_vs_normal"
)

df_pyspark.show(truncate=False)


"""
Test 3: SQL Query. - Gene-ID Query.
"""

print(f"No.3-------------------------------------------------------")
df_sql = spark.sql(f"""
    SELECT
        gene_id,
        cancer_type,
        tumor_tpm,
        normal_tpm,
        log2_fc,
        association_score,
        direction
    FROM cs4411.omicsQ.gold_gene_association
    WHERE UPPER(gene_id) = 'BRCA1'
        AND comparison = 'tumor_vs_normal'
    ORDER BY
        association_score DESC,
        cancer_type ASC
    LIMIT 5
""")

df_sql.show(truncate=False)


"""
Test 4: SQL Query - Cancer-ID Query.
"""

print(f"No.4-------------------------------------------------------")
df_sql = spark.sql(f"""
    SELECT
        gene_id,
        tumor_tpm,
        normal_tpm,
        log2_fc,
        association_score,
        direction
    FROM cs4411.omicsQ.gold_gene_association
    WHERE cancer_type = 'BRCA'
        AND comparison = 'tumor_vs_other_cancers'
    ORDER BY
        association_score DESC,
        gene_id ASC
    LIMIT 5
""")

df_sql.show(truncate=False)

"""
Test 5: Demographics.
"""

print(f"No.5-------------------------------------------------------")
df_sql = spark.sql(f"""
    SELECT * 
    FROM cs4411.omicsQ.gold_cancer_profile
    WHERE cancer_type = 'BRCA'
""")

df_sql.show(truncate=False)

"""
Test 6: Clinical Characteristics.
"""

print(f"No.6-------------------------------------------------------")
df_sql = spark.sql(f"""
    SELECT * 
    FROM cs4411.omicsQ.gold_clinical_traits
    WHERE cancer_type = 'BRCA'
    ORDER BY
        trait ASC,
        percentage DESC
""", n=100)

df_sql.show(truncate=False)