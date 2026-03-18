from typing import List
from pyspark.sql import DataFrame
from pyspark.sql.window import Window
from pyspark.sql.functions import col, row_number, concat_ws, current_timestamp
from delta.tables import DeltaTable

class transformations:
    """
    Provides dedup, timestamp, and upsert pipeline functions for any Delta table.
    Use upsert for both customers and drivers pipelines by passing the correct table name.
    Example for drivers:
        upsert(df_driver, ['driver_id'], 'drivers', 'last_updated_timestamp')  # Table path: /mnt/pysparkdbt_silver/drivers
    """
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
        # The 'table' argument should be set to 'drivers' when handling driver data
        dlt_obj = DeltaTable.forPath(f"/mnt/pysparkdbt_silver/{table}")
        dlt_obj.alias('trg').merge(
            df.alias('src'),
            merge_condition
        ).whenMatchedUpdateAll(condition=f"src.{cdc_col} >= trg.{cdc_col}")\
        .whenNotMatchedInsertAll().execute()