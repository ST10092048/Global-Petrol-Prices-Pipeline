# Databricks notebook source
from pyspark.sql.functions import col, trim,lower,date_format,to_date
from pyspark.sql.functions import max as spark_max
import dlt

# COMMAND ----------


def latest_batch(df):
    latest_ts_df = df.select(
        spark_max("ingestion_timestamp").alias("latest_ts")
    )
    df = df.join(
        latest_ts_df,
        df.ingestion_timestamp == latest_ts_df.latest_ts
    ).drop("latest_ts")

    return df

def standardize_data_strings(df, columns):
    for c in columns:
        df = df.withColumn(c, lower(trim(col(c))))
    return df

def lower_column_names(df):
    df = df.toDF(*[c.lower() for c in df.columns])
    return df

def read_dlt_table(table_name):
    return dlt.read(f"global_petrol_prices.data.{table_name}")

def make_date_key(df,column):
    df = df.withColumn(column, to_date(col(column), 'yyyy-MM-dd'))
    df = df.withColumn("date_key",date_format(column,"yyyyMMdd"))
        
    return df

# def check_df_working(df):
#     if df.count() == 0:
#         raise Exception("No data found in table")


# COMMAND ----------


@dlt.table(name="country_impact_clean")
@dlt.expect("country_not_null", "country IS NOT NULL")
@dlt.expect("region_not_null", "region IS NOT NULL")
def country_impact_clean():
    df = read_dlt_table("country_impact_raw")
    df = latest_batch(df)
    df = lower_column_names(df)
    df = standardize_data_strings(df, ["country","region","inflation_risk","currency_pressure","vulnerability"])

    return df

@dlt.table(name="crude_oil_daily_clean")
@dlt.expect("date_not_null", "date IS NOT NULL")
def crude_oil_daily_clean():

    df = read_dlt_table("crude_oil_daily_raw")

    df = latest_batch(df)
    df = lower_column_names(df)
    df = standardize_data_strings(df, ["phase","strait_hormuz"])
    df = make_date_key(df,"date")

    return df
@dlt.table(name="petrol_prices_comparison_clean")
@dlt.expect("country_not_null", "country IS NOT NULL")
@dlt.expect("iso_not_null", "iso IS NOT NULL")
@dlt.expect("region_not_null", "region IS NOT NULL")
def petrol_prices_comparison_clean():

    df = read_dlt_table("petrol_prices_comparison_raw")

    df = latest_batch(df)
    df = lower_column_names(df)
    df = standardize_data_strings(df, ["country","iso","region","currency","unit","trend","oil_import_dep"])

    return df

@dlt.table(name="pros_cons_analysis_clean")
@dlt.expect("category_not_null","category IS NOT NULL")
@dlt.expect("impact_level_not_null","impact_level IS NOT NULL")
def pros_cons_analysis_clean():

    df = read_dlt_table("pros_cons_analysis_raw")
    df = latest_batch(df)
    df = lower_column_names(df)
    df = standardize_data_strings(df, ["category","type","title","description","impact_level","affected","source"])

    return df

@dlt.table(name="war_timeline_clean")
@dlt.expect("date_not_null","date IS NOT NULL")
@dlt.expect("location_not_null","location IS NOT NULL")
def war_timeline_clean():
    df = read_dlt_table("war_timeline_raw")
    df = latest_batch(df)
    df = lower_column_names(df)
    df = standardize_data_strings(df, ["event","description","location","category"])
    df = make_date_key(df,"date")

    return df

