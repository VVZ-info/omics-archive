# omicsQ

A cancer–gene association explorer built using Databricks, Apache Spark, and Streamlit, with data from [GSE62944](https://www.ncbi.nlm.nih.gov/geo/query/acc.cgi?acc=GSE62944).

## 1. Setup: Data Collection

- Use Python 3.12 and a virtual environment with Databricks Connect, pandas, and Streamlit installed.
- Install dependencies. All necessary dependencies are included in the files `requirements-uv.txt` and `requirements-pip.txt`.
- Download the tumor TPM	(`GSM1536837 Patient tumor samples`), normal TPM (`GSM1697009	Patient normal samples`), and clinical variables (`GSE62944_06_01_15_TCGA_24_548_Clinical_Variables_9264_Samples.txt.gz`) files from [GSE62944](https://www.ncbi.nlm.nih.gov/geo/query/acc.cgi?acc=GSE62944).
- Set dest_folder in both notebooks to the directory containing your downloaded files. Open the notebooks in Jupyter or VS Code and run all cells in this order:
1. `0_data_exploration.ipynb` — converts tab-separated .txt files to CSV, selects 10% of the sample columns from each TPM matrix, and generates T_TPM.csv and N_TPM.csv. (Note: The first notebook deletes the original .txt files after conversion. Keep a backup if necessary.)
2. `1_metadata_preprocessing.ipynb` — cleans selected clinical variables from clinical_variables.csv and generates patient_info.csv. Rename the converted clinical variables CSV to clinical_variables.csv before running this notebook.

## 2. Connect to Databricks
- In Visual Code Studio, connect to your Databricks workspace using the Databricks VS Code extension or a configured authentication profile.

## 3. Upload Data
- Upload the expression and clinical metadata files (T_TPM.csv, N_TPM.csv, clinical_variables.csv, patient_info.csv) required by the ETL scripts to `/Volumes/cs4411/omicsQ/data/`.

## 4. Run the ETL pipeline

Run the numbered ETL scripts in order, starting with ingestion and cleaning. From the directory containing the scripts, run:

```powershell
python 01_data_ingestion.py

python 02_data_cleaning.py

python 03_add_cancer_labels.py

python 04_clinical_variable_cleaning.py

python 05_gene_aggregation.py

python 06_clinical_aggregation.py
```

This will generate the Bronze, Silver, and Gold Layer tables.

## 5. Run the application

From the `omicsQ` directory, run:

```powershell
python -m streamlit run app.py
```

Open http://localhost:8501 in your browser and use the application.
