
from pyspark.sql.types import *
from pyspark.sql.functions import from_json, col
import os
from delta import *
from spark_config import spark_configuration

# Create dynamically delta directory and checkpoint for bronze layer


root_dir=os.path.abspath(os.getcwd())

spark=spark_configuration()


topic_schema={
    "click_event":StructType([
                    StructField("event_id",StringType(),False),
                    StructField("event_time",TimestampType(),True),
                    StructField("user_id",StringType(),True),
                    StructField("session_id",StringType(),True),
                    StructField("event_type",StringType(),True),
                    StructField("product_id",StringType(),True),
                    StructField("category",StringType(),True),
                    StructField("page_url",StringType(),True),
                    StructField("referrer_page",StringType(),True),
                    StructField("device_type",StringType(),True),
                    StructField("ip_address",StringType(),True),
                    StructField("user_agent",StringType(),True),
                    StructField("store_location",StringType(),True)

                ]),
    "purchase_event":StructType([
                        StructField("transaction_id",StringType(),False),
                        StructField("event_time",TimestampType(),True),
                        StructField("user_id",StringType(),True),
                        StructField("session_id",StringType(),True),
                        StructField("product_id",StringType(),True),
                        StructField("category",StringType(),True),
                        StructField("quantity",IntegerType(),True),
                        StructField("price",DoubleType(),True),
                        StructField("order_value",DoubleType(),True),
                        StructField("currency",StringType(),True),
                        StructField("billing_country",StringType(),True),
                        StructField("shipping_country",StringType(),True),
                        StructField("ip_address",StringType(),True),
                        StructField("device_type",StringType(),True),
                        StructField("user_agent",StringType(),True),
                        StructField("store_location",StringType(),True),
                        StructField("fraud_label",StringType(),True)
                ]),
    "payment_event":StructType([
                        StructField("payment_id",StringType(),False),
                        StructField("event_time",TimestampType(),True),
                        StructField("transaction_id",StringType(),True),
                        StructField("user_id",StringType(),True),
                        StructField("amount",DoubleType(),True),
                        StructField("currency",StringType(),True),
                        StructField("payment_method",StringType(),True),
                        StructField("payment_status",StringType(),True),
                        StructField("failure_reason",StringType(),True),
                        StructField("ip_address",StringType(),True),
                        StructField("device_type",StringType(),True),
                        StructField("user_agent",StringType(),True),
                        StructField("billing_country",StringType(),True),
                        StructField("store_location",StringType(),True)
                ]),
    "shipment_event":StructType([
                        StructField("shipment_id",StringType(),False),
                        StructField("event_time",TimestampType(),True),
                        StructField("transaction_id",StringType(),True),
                        StructField("user_id",StringType(),True),
                        StructField("carrier",StringType(),True),
                        StructField("status",StringType(),True),
                        StructField("estimated_delivery",TimestampType(),True),
                        StructField("actual_delivery",StringType(),True),
                        StructField("tracking_number",StringType(),True),
                        StructField("shipping_country",StringType(),True),
                        StructField("billing_country",StringType(),True),
                        StructField("store_location",StringType(),True)
                ])
}

def bronze_stream():
    queries=[]
    # Read kafka topic in stream manner, if the read() used that is for static
    for topic_name,schema in topic_schema.items():
            # delta_table=root_dir/data/bronze/{topic}/delta/
            # checkpoint =root_dir/data/bronze/{topic}/checkpoint/

            # print(schema.simpleString())


            bronze_delta_path=os.path.join(root_dir,"data","bronze",topic_name,"delta")
            bronze_checkpoint_path=os.path.join(root_dir,"data","bronze",topic_name,"checkpoint")

            # Make directory if not exists
            os.makedirs(bronze_delta_path,exist_ok=True)
            os.makedirs(bronze_checkpoint_path, exist_ok=True)

            print(bronze_delta_path)
            df = spark.readStream \
                .format("kafka") \
                .option("kafka.bootstrap.servers", "localhost:9092") \
                .option("subscribe", topic_name) \
                .option("startingOffsets", "earliest") \
                .option("failOnDataLoss", "false")\
                .load()\
                .selectExpr("CAST(key AS STRING)","CAST(value AS STRING)")\
                .select(from_json(col("value"),schema).alias("data"))\
                .select("data.*")

            query=df.writeStream\
                .format("delta")\
                .option("checkpointLocation",bronze_checkpoint_path)\
                .outputMode("append")\
                .trigger(processingTime="12 seconds") \
                .start(bronze_delta_path)
            queries.append(query)
    for q in queries:
            q.awaitTermination()

bronze_stream()
# queries=[]
# # Read kafka topic in stream manner, if the read() used that is for static
# for topic_name,schema in topic_schema.items():
#         # delta_table=root_dir/data/bronze/{topic}/delta/
#         # checkpoint =root_dir/data/bronze/{topic}/checkpoint/
#         df = spark.readStream \
#             .format("kafka") \
#             .option("kafka.bootstrap.servers", "localhost:9092") \
#             .option("subscribe", topic_name) \
#             .option("startingOffsets", "earliest") \
#             .option("failOnDataLoss", "false")\
#             .load()\
#             .selectExpr("CAST(key AS STRING)","CAST(value AS STRING)")\
#             .select(from_json(col("value"),schema).alias("data"))\
#             .select("data.*")

#         query=df.writeStream\
#             .format("console")\
#             .option("truncate","false")\
#             .start()
#         queries.append(query)
# for q in queries:
#         q.awaitTermination()