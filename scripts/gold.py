from spark_config import spark_configuration

spark=spark_configuration()

silver_delta_path="/home/vivekpanthi/DataEngineering/e_commerce_transaction_real_time_processing/data/silver/click_event/delta"

df=spark.read\
    .format("delta")\
    .option("fullTable",True)\
    .load(silver_delta_path)

df_analysis=df.count()
print(df_analysis)