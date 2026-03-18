# Databricks notebook source
# MAGIC %pip install kaggle

# COMMAND ----------



import os


os.environ["KAGGLE_API_TOKEN"] = "KGAT_4daa3b79fbea99532162e747041df470"

import kaggle

kaggle.api.competitions_list()

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit
from pyspark.sql.utils import AnalysisException
import uuid


# COMMAND ----------

def create_raw(download_path,filename):

    run_id = str(uuid.uuid4())

    try:

        df = spark.read.csv(os.path.join(download_path, filename), header=True, inferSchema=True)

        if df.limit(1).count() == 0:
            raise Exception("No data found")

        df = (
            df
            .withColumn("ingestion_timestamp", current_timestamp())
            .withColumn("run_id", lit(run_id))
            .withColumn("source_file", lit(filename))
        )

        print(f"SUCCESS → Loaded {filename}")

        return df

    except AnalysisException as e:
        raise Exception(f"TABLE ERROR: {e}")

    except Exception as e:
        raise Exception(f"INGESTION FAILED: {e}")

# COMMAND ----------

import os

download_path = "/Workspace/tmp/kaggle_petrol/"

os.makedirs(download_path, exist_ok=True)

kaggle.api.dataset_download_files(
    "zkskhurram/global-petrol-prices-impact-of-2026-us-iran-war",
    path=download_path,
    unzip=True
)

print("The /Workspace/tmp directory is located at:", os.path.abspath(download_path))

files = os.listdir(download_path)
print(files)


# for file in files:
#     if file.endswith(".csv"):
#         print(os.path.join(download_path, file))
#         # df = spark.read.csv(os.path.join(download_path, file), header=True, inferSchema=True)
#         df = create_raw(download_path, file)
#         print(df)


        





# COMMAND ----------

import dlt
@dlt.table(name="country_impact_raw")
def country_impact_raw():
    return create_raw(download_path,"country_impact.csv")
@dlt.table(name="crude_oil_daily_raw")
def crude_oil_daily_raw():
    return create_raw(download_path,"crude_oil_daily.csv")
@dlt.table(name="petrol_prices_comparison_raw")
def petrol_prices_comparison_raw():
    return create_raw(download_path,"petrol_prices_comparison.csv")
@dlt.table(name="pros_cons_analysis_raw")
def pros_cons_analysis_raw():
    return create_raw(download_path,"pros_cons_analysis.csv")
@dlt.table(name="war_timeline_raw")
def war_timeline_raw():
    return create_raw(download_path,"war_timeline.csv")



