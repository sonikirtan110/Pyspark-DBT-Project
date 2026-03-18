# Databricks notebook source
# MAGIC %md
# MAGIC ### SPARK STREAMING

# COMMAND ----------

entities = ['customers','trips','locations','payments','vehicles','drivers']

# COMMAND ----------

# DBTITLE 1,Streaming ingest to existing bronze tables
for entity in entities:
    df_batch = spark.read.format('csv')\
        .option('header', True)\
        .option('inferSchema', True)\
        .load(f'/Volumes/pysparkdbt/source/source_data/{entity}/')
    
    schema_entity = df_batch.schema

    df = spark.readStream.format('csv')\
        .option('header', True)\
        .schema(schema_entity)\
        .load(f'/Volumes/pysparkdbt/source/source_data/{entity}/')

    df.writeStream.format('delta')\
        .outputMode('append')\
        .option('checkpointLocation', f'/Volumes/pysparkdbt/bronze/checkpoint/{entity}')\
        .trigger(once=True)\
        .toTable(f'pysparkdbt.bronze.{entity}')

# COMMAND ----------

