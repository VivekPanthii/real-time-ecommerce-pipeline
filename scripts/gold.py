from spark_config import spark_configuration
import os
from pyspark.sql.functions import *

spark=spark_configuration()

root_dir=os.getcwd()

silver_delta=["click_event","purchase_event","payment_event","shipment_event"]


def gold_stream():
    queries=[]
    for delta in silver_delta:

        silver_delta_path=os.path.join(root_dir,"data","silver",delta,"delta")

        gold_delta_path=os.path.join(root_dir,"data","gold",delta,"delta")
        gold_checkpoint_path=os.path.join(root_dir,"data","gold",delta,"checkpoint")
        df_silver=spark.readStream\
                        .format("delta")\
                        .option("startingOffsets", "earliest") \
                        .load(silver_delta_path)
        
        if delta=="click_event":
            gold_df=df_silver.groupBy("event_type").agg(count("*").alias("total_click"))

        elif delta=="purchase_event":
            gold_df=df_silver.groupBy("product_id","category")\
                                    .agg(
                                    round(sum("order_value"),2).alias("total_revenue")
                                    ,round(avg("order_value"),2).alias("avg_order_value")
                                    ,count("transaction_id").alias("number_of_transaction")
                        
                )
        elif delta=="payment_event":
            gold_df=df_silver\
                .groupBy("payment_method")\
                .agg(
                    (round(count(when(col("payment_status")=='success',1))
                     /count("*")
                     ,2)*100).alias("success_rate")
                )
        else:
            gold_df=df_silver\
                .groupBy("carrier")\
                        .agg(
                            (round(count(when(col("status")=="delivered",1))/count("*"),2)*100).alias("delivery_success_rate")
                        )

        query=gold_df.writeStream\
                        .format("delta")\
                        .outputMode("complete")\
                        .option("checkpointLocation",gold_checkpoint_path)\
                        .start(gold_delta_path)

        queries.append(query)
    for q in queries:
        q.awaitTermination()

if __name__=="__main__":
    gold_stream()
