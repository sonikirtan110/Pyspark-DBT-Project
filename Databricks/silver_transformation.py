# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import *
from typing import List
from pyspark.sql import DataFrame
from pyspark.sql.window import Window
from pyspark.sql.functions import col, row_number, concat_ws
from delta.tables import DeltaTable

# COMMAND ----------

# DBTITLE 1,transformations class with DeltaTable.forPath
from typing import List
from pyspark.sql import DataFrame
from pyspark.sql.window import Window
from pyspark.sql.functions import col, row_number, concat_ws, current_timestamp
from delta.tables import DeltaTable

class transformations:
    
    def dedup(self, df: DataFrame, dedup_cols: List[str], cdc_col: str) -> DataFrame:
        df = df.withColumn('dedupKey', concat_ws('', *[col(c) for c in dedup_cols]))
        window_spec = Window.partitionBy('dedupKey').orderBy(col(cdc_col).desc())
        df = df.withColumn('dedupCounts', row_number().over(window_spec))
        df = df.filter(col('dedupCounts') == 1)
        df = df.drop('dedupKey', 'dedupCounts')
        return df
    
    def process_timestamp(self, df: DataFrame) -> DataFrame:
        df = df.withColumn('process_timestamp', current_timestamp())
        return df
    
    def upsert(self, df: DataFrame, key_cols: List[str], table: str, cdc_col: str) -> None:
        merge_condition = ' AND '.join([f"src.{i}=trg.{i}" for i in key_cols])
        dlt_obj = DeltaTable.forPath(f"/mnt/pysparkdbt_silver/{table}")
        dlt_obj.alias('trg').merge(
            df.alias('src'),
            merge_condition
        ).whenMatchedUpdateAll(condition=f"src.{cdc_col} >= trg.{cdc_col}")\
        .whenNotMatchedInsertAll().execute()

# COMMAND ----------

# MAGIC %md
# MAGIC ### CUSTOMERS

# COMMAND ----------

df_cust = spark.read.table('pysparkdbt.bronze.customers')

# COMMAND ----------

df_cust = df_cust.withColumn('domain',split(col('email'),'@')[1])

# COMMAND ----------

df_cust = df_cust.withColumn('full_name',concat_ws(' ',col('first_name'),col('last_name')))
df_cust = df_cust.drop(col('first_name'),col('last_name'))

# COMMAND ----------

df_cust = df_cust.withColumn('phone_number',regexp_replace(col('phone_number'),r'[^0-9]',''))


# COMMAND ----------

from utils.custom_utils import transformations

# COMMAND ----------

cust_obj = transformations()
cust_df_trns = cust_obj.dedup(df_cust, ['customer_id'], 'last_updated_timestamp')

# COMMAND ----------

df_cust = cust_obj.process_timestamp(cust_df_trns)

# COMMAND ----------

# DBTITLE 1,Untitled
from delta.tables import DeltaTable

try:
    dlt_obj = DeltaTable.forPath("/mnt/pysparkdbt_silver/customers")
    cust_obj.upsert(df_cust, ['customer_id'], 'customers', 'last_updated_timestamp')
except Exception:
    df_cust.write.format('delta')\
        .mode('append')\
        .saveAsTable('pysparkdbt.silver.customers')

# COMMAND ----------

# MAGIC %md
# MAGIC ### DRIVERS
# MAGIC

# COMMAND ----------

df_driver = spark.read.table('pysparkdbt.bronze.drivers')

# COMMAND ----------

df_driver = df_driver.withColumn('phone_number',regexp_replace(col('phone_number'),r'[^0-9]',''))

# COMMAND ----------

df_driver = df_driver.withColumn('full_name',concat_ws(' ',col('first_name'),col('last_name')))
df_driver = df_driver.drop(col('first_name'),col('last_name'))

# COMMAND ----------

driver_obj = transformations()

# COMMAND ----------

df_driver = driver_obj.dedup(df_driver,['driver_id'],'last_updated_timestamp')


# COMMAND ----------

df_driver = driver_obj.process_timestamp(df_driver)

# COMMAND ----------

# DBTITLE 1,Cell 19: upsert/append drivers with DeltaTable.forPath
from delta.tables import DeltaTable

try:
    dlt_obj = DeltaTable.forPath("/mnt/pysparkdbt_silver/drivers")
    driver_obj.upsert(df_driver, ['driver_id'], 'drivers', 'last_updated_timestamp')
except Exception:
    df_driver.write.format('delta')\
        .mode('append')\
        .saveAsTable('pysparkdbt.silver.drivers')

# COMMAND ----------

# MAGIC %md
# MAGIC ### LOCATIONS

# COMMAND ----------

df_loc = spark.read.table('pysparkdbt.bronze.locations')

# COMMAND ----------

loc_obj = transformations()

# COMMAND ----------

df_loc = loc_obj.dedup(df_loc,['location_id'],'last_updated_timestamp')
df_loc = loc_obj.process_timestamp(df_loc)

# COMMAND ----------

from delta.tables import DeltaTable

try:
    dlt_obj = DeltaTable.forPath("/mnt/pysparkdbt_silver/locations")
    loc_obj.upsert(df_loc.select(*dlt_obj.toDF().columns), ['location_id'], 'locations', 'last_updated_timestamp')
except Exception:
    df_loc.select(*spark.table('pysparkdbt.silver.locations').columns)\
        .write.format('delta')\
        .mode('append')\
        .saveAsTable('pysparkdbt.silver.locations')

# COMMAND ----------

# MAGIC %md
# MAGIC ### PAYMENTS
# MAGIC

# COMMAND ----------

df_pay = spark.read.table('pysparkdbt.bronze.payments')

# COMMAND ----------

df_pay = df_pay.withColumn('online_payment_status',
            when(((col('payment_method')=='Card') & (col('payment_status')=='Success')),'online-success')
            .when(((col('payment_method')=='Card') & (col('payment_status')=='Failed')),'online-failed')
            .when(((col('payment_method')=='Card') & (col('payment_status')=='Pending')),'online-pending')
            .otherwise('offline'))

# COMMAND ----------

payment_obj = transformations()
df_pay = payment_obj.dedup(df_pay,['payment_id'],'last_updated_timestamp')
df_pay = payment_obj.process_timestamp(df_pay)


# COMMAND ----------

from delta.tables import DeltaTable

try:
    dlt_obj = DeltaTable.forPath("/mnt/pysparkdbt_silver/payments")
    payment_obj.upsert(df_pay, ['payment_id'], 'payments', 'last_updated_timestamp')
except Exception:
    df_pay.write.format('delta')\
        .mode('append')\
        .saveAsTable('pysparkdbt.silver.payments')

# COMMAND ----------

# MAGIC %md
# MAGIC ### VEHICLES

# COMMAND ----------

df_veh = spark.read.table('pysparkdbt.bronze.vehicles')

# COMMAND ----------

from pyspark.sql.functions import upper, col

df_veh = df_veh.withColumn('make', upper(col('make')))

# COMMAND ----------

vehicle_obj = transformations()

# COMMAND ----------

df_veh = vehicle_obj.dedup(df_veh,['vehicle_id'],'last_updated_timestamp')
df_veh = vehicle_obj.process_timestamp(df_veh)

# COMMAND ----------

from delta.tables import DeltaTable

try:
    dlt_obj = DeltaTable.forPath("/mnt/pysparkdbt_silver/vehicles")
    vehicle_obj.upsert(df_veh, ['vehicle_id'], 'vehicles', 'last_updated_timestamp')
except Exception:
    df_veh.write.format('delta')\
        .mode('append')\
        .saveAsTable('pysparkdbt.silver.vehicles')

# COMMAND ----------

# DBTITLE 1,TRIPS section
# MAGIC %md
# MAGIC ### TRIPS

# COMMAND ----------

# DBTITLE 1,Create df_trip
df_trip = spark.read.table('pysparkdbt.bronze.trips')

# COMMAND ----------

# DBTITLE 1,Create trip_obj and preprocess df_trip
trip_obj = transformations()
df_trip = trip_obj.dedup(df_trip, ['trip_id'], 'last_updated_timestamp')
df_trip = trip_obj.process_timestamp(df_trip)

# COMMAND ----------

# DBTITLE 1,Cell 36: upsert/append trips with DeltaTable.forPath
from delta.tables import DeltaTable

try:
    dlt_obj = DeltaTable.forPath("/mnt/pysparkdbt_silver/trips")
    trip_obj.upsert(df_trip, ['trip_id'], 'trips', 'last_updated_timestamp')
except Exception:
    df_trip.write.format('delta')\
        .mode('append')\
        .saveAsTable('pysparkdbt.silver.trips')

# COMMAND ----------

