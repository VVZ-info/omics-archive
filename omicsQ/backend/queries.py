from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

spark = DatabricksSession.builder.serverless().getOrCreate()

CATALOG = "cs4411"
SCHEMA = "omicsQ"

DB = f"{CATALOG}.{SCHEMA}"

GENES = f"{DB}.gold_gene_association"
PROFILE = f"{DB}.gold_cancer_profile"
CLINICAL = f"{DB}.gold_clinical_traits"

def query_gene(gene_id, comparison="tumor_vs_normal"):

    gene_id = gene_id.strip().upper()

    df = (
        spark.table(GENES)
        .filter(
            (F.upper(F.col("gene_id")) == gene_id)
            & (F.col("comparison") == comparison)
        )
        .select(
            "gene_id",
            "cancer_type",
            "tumor_tpm",
            "normal_tpm",
            "log2_fc",
            "association_score",
            "direction"
        )
        .orderBy(
            F.desc("association_score"),
            F.asc("cancer_type")
        )
        .limit(5)
    )

    return df

def query_cancer(cancer_type, comparison="tumor_vs_normal"):

    cancer_type = cancer_type.strip().upper()

    # Top 5 associated genes
    genes = (
        spark.table(GENES)
        .filter(
            (F.col("cancer_type") == cancer_type)
            & (F.col("comparison") == comparison)
        )
        .select(
            "gene_id",
            "tumor_tpm",
            "normal_tpm",
            "log2_fc",
            "association_score",
            "direction"
        )
        .orderBy(
            F.desc("association_score"),
            F.asc("gene_id")
        )
        .limit(5)
    )

    # General demographic information
    demographics = (
        spark.table(PROFILE)
        .filter(F.col("cancer_type") == cancer_type)
    )

    # Clinical characteristics
    clinical = (
        spark.table(CLINICAL)
        .filter(F.col("cancer_type") == cancer_type)
        .orderBy(
            "trait",
            F.desc("percentage")
        )
    )

    return genes, demographics, clinical

def main():

    while True:

        print("\n========== omicsQ ==========")
        print("1. Query by Gene")
        print("2. Query by Cancer")
        print("3. Exit")

        option = input("\nSelect an option: ").strip()

        if option == "3":
            break

        if option not in ["1", "2"]:
            print("Invalid option.")
            continue

        print("\nComparison Method:")
        print("1. Tumor vs Other Cancers")
        print("2. Tumor vs Normal")

        method = input("Select method [1]: ").strip()

        if method in ["", "1"]:
            comparison = "tumor_vs_other_cancers"
        elif method == "2":
            comparison = "tumor_vs_normal"
        else:
            print("Invalid comparison method.")
            continue

        if option == "1":

            gene_id = input("\nEnter gene ID: ").strip()

            result = query_gene(gene_id, comparison)

            print(f"\nTop 5 Cancers Associated with {gene_id}")
            print(f"Comparison: {comparison}")

            result.show(truncate=False)

        elif option == "2":

            cancer_type = input("\nEnter cancer type: ").strip()

            genes, demographics, clinical = query_cancer(
                cancer_type,
                comparison
            )

            print(f"\nTop 5 Genes Associated with {cancer_type}")
            print(f"Comparison: {comparison}")

            genes.show(truncate=False)

            print("\nPatient Demographics")
            demographics.show(truncate=False)

            print("\nClinical Characteristics")
            clinical.show(100, truncate=False)


if __name__ == "__main__":
    main()