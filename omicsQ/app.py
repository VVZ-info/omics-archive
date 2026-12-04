import streamlit as st

# Page config.
st.set_page_config(page_title="omicsQ", layout="centered")

st.title("omicsQ")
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

        # FIXIT: ...ugh. Have to make a graph here.
        # FIXIT: Add a INFO page.
