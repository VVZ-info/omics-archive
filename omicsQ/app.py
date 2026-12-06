import streamlit as st
import pandas as pd

# Page config.
st.set_page_config(page_title="omicsQ", layout="centered")

CANCER = {
    "ACC": "Adrenocortical carcinoma",
    "BLCA": "Bladder urothelial carcinoma",
    "BRCA": "Breast invasive carcinoma",
    "CESC": "Cervical squamous cell carcinoma and endocervical adenocarcinoma",
    "CHOL": "Cholangiocarcinoma",
    "COAD": "Colon adenocarcinoma",
    "DLBC": "Diffuse large B-cell lymphoma",
    "ESCA": "Esophageal carcinoma",
    "GBM": "Glioblastoma multiforme",
    "HNSC": "Head and neck squamous cell carcinoma",
    "KICH": "Kidney chromophobe",
    "KIRC": "Kidney renal clear cell carcinoma",
    "KIRP": "Kidney renal papillary cell carcinoma",
    "LAML": "Acute myeloid leukemia",
    "LGG": "Brain lower grade glioma",
    "LIHC": "Liver hepatocellular carcinoma",
    "LUAD": "Lung adenocarcinoma",
    "LUSC": "Lung squamous cell carcinoma",
    "MESO": "Mesothelioma",
    "OV": "Ovarian serous cystadenocarcinoma",
    "PAAD": "Pancreatic adenocarcinoma",
    "PCPG": "Pheochromocytoma and paraganglioma",
    "PRAD": "Prostate adenocarcinoma",
    "READ": "Rectum adenocarcinoma",
    "SARC": "Sarcoma",
    "SKCM": "Skin cutaneous melanoma",
    "STAD": "Stomach adenocarcinoma",
    "TGCT": "Testicular germ cell tumors",
    "THCA": "Thyroid carcinoma",
    "THYM": "Thymoma",
    "UCEC": "Uterine corpus endometrial carcinoma",
    "UCS": "Uterine carcinosarcoma",
    "UVM": "Uveal melanoma",
}

@st.cache_data
def load_identifiers():

    from backend.queries import spark, GENES, PROFILE, CLINICAL

    # Retrieve all unique gene IDs
    genes = (spark.table(GENES).select("gene_id").dropna().distinct().orderBy("gene_id").toPandas())

    # Retrieve all unique cancer ID
    cancers = (spark.table(GENES).select("cancer_type").union(spark.table(PROFILE).select("cancer_type"))
               .union(spark.table(CLINICAL).select("cancer_type")).dropna().distinct()
               .orderBy("cancer_type").toPandas())

    return genes, cancers

@st.dialog("Identifier Reference Guide", width="large")
def show_info():

    st.write(
        "List of supported gene and cancer identifiers in omicsQ."
    )

    genes, cancers = load_identifiers()

    # Map cancer codes to their legit names.
    cancers["cancer_name"] = (cancers["cancer_type"].map(CANCER).fillna("Unknown"))

    # Rename columns for display.
    genes = genes.rename(columns={"gene_id": "Gene ID"})

    cancers = cancers.rename(columns={"cancer_type": "Cancer ID", "cancer_name": "Cancer Name"})

    # Create 2 tabs.
    gene_tab, cancer_tab = st.tabs(["Gene IDs", "Cancer IDs"])

    with gene_tab:
        st.caption(f"Total: {len(genes):,} gene identifiers")
        st.dataframe(genes, hide_index=True, height=450, width="stretch")

    with cancer_tab:
        st.caption(f"Total: {len(cancers)} cancer identifiers")
        st.dataframe(cancers, hide_index=True, height=450, width="stretch")

with st.container(horizontal=True, horizontal_alignment="distribute", vertical_alignment="center"):
    st.title("omicsQ")

    if st.button("(?)"):
        show_info()

st.caption("Cancer-Gene Association Explorer")

comparisons = {
    "Tumor vs. Normal": "tumor_vs_normal",
    "Tumor vs. Other Cancers": "tumor_vs_other_cancers",
}

with st.form("search"):
    mode = st.radio("Query type", ["Gene", "Cancer"], horizontal=True)
    identifier = st.text_input(
        "Enter a gene ID or cancer code",
        placeholder="e.g. BRCA1 or BRCA2 for gene ID; BRCA for cancer code",
    )
    comparison = st.selectbox("Comparison method", list(comparisons))
    search = st.form_submit_button("Search", type="primary")

# 3. Get results.
if search:
    st.session_state.pop("result", None)
    identifier = identifier.strip().upper()

    if not identifier:
        st.warning("Please enter a gene ID or cancer code.")
    else:
        try:
            with st.spinner("Querying Databricks..."):
                # Import here because queries.py initializes Spark on import.
                from backend.queries import query_gene, query_cancer

                if mode == "Gene":
                    associations = query_gene(
                        identifier, comparisons[comparison]
                    ).toPandas()
                    demographics = clinical = None
                else:
                    genes, profile, traits = query_cancer(
                        identifier, comparisons[comparison]
                    )
                    associations = genes.toPandas()
                    demographics = profile.toPandas()
                    clinical = traits.toPandas()

                # Save the results so finding another Gene/Cancer do not repeat the query...
                st.session_state["result"] = {
                    "mode": mode,
                    "identifier": identifier,
                    "comparison": comparison,
                    "associations": associations,
                    "demographics": demographics,
                    "clinical": clinical,
                }
        except Exception as exc:
            st.error(f"Query failed: {exc}")

# 4. Display results.
if "result" in st.session_state:
    result = st.session_state["result"]
    df = result["associations"]
    target = "cancers" if result["mode"] == "Gene" else "genes"
    label = "cancer_type" if result["mode"] == "Gene" else "gene_id"

    st.divider()
    st.subheader(f"Top 5 {target} associated with {result['identifier']}")
    st.caption(result["comparison"])

    if df.empty:
        st.info("No associations found for this search.")
    else:
        st.bar_chart(df, x=label, y="association_score", horizontal=True, sort=False)
        st.subheader("Expression statistics")
        st.dataframe(df, hide_index=True)

        if result["comparison"] == "Tumor vs. Other Cancers":
            st.caption("Column names are retained from the backend; verify "
                       "the meaning of normal_tpm for this comparison.")

    # 5. Show clinical data for cancer queries
    if result["mode"] == "Cancer":
        st.subheader("Patient demographics")
        if result["demographics"].empty:
            st.info("No demographic information available.")
        else:
            st.dataframe(result["demographics"], hide_index=True)

        st.subheader("Clinical characteristics")
        if result["clinical"].empty:
            st.info("No clinical information available.")
        else:
            st.dataframe(result["clinical"], hide_index=True)

        # FIXIT: ...ugh. Have to make a graph here. Nah.