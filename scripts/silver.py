from spark_config import spark_configuration
from pyspark.sql.functions import *
import os

root_dir=os.getcwd()


spark=spark_configuration()
queries=[]
def silver_stream():
        bronze_delta=["click_event","purchase_event","payment_event","shipment_event"]
    

        for delta in bronze_delta:
                bronze_delta_path=os.path.join(root_dir,"data","bronze",delta,"delta")

                silver_delta_path=os.path.join(root_dir,"data","silver",delta,"delta")
                silver_checkpoint_path=os.path.join(root_dir,"data","silver",delta,"checkpoint")

                        # Make directory if not exists
                os.makedirs(silver_delta_path,exist_ok=True)
                os.makedirs(silver_checkpoint_path, exist_ok=True)

                df_bronze=spark.readStream\
                                .format("delta")\
                                .option("startingOffsets", "earliest") \
                                .load(bronze_delta_path)
                
                #Clean Data here using if would be better for specific column
                df_cleaned=df_bronze.dropDuplicates()
                query=df_cleaned.writeStream\
                        .format("delta")\
                        .outputMode("append")\
                        .option("checkpointLocation",silver_checkpoint_path)\
                        .start(silver_delta_path)
                queries.append(query)
        for q in queries:
                q.awaitTermination()

if __name__=="__main__":
        silver_stream()






        # spark=spark_configuration()


        # # df_bronze_click_event=spark.read\
        # #         .format("delta")\
        # #         .load("/home/vivekpanthi/DataEngineering/e_commerce_transaction_real_time_processing/data/bronze/click_event/delta")


        # # query=df_bronze_click_event.write\
        # #         .format("console")\
        # #         .option("truncate",False)\
        # #         .start().awaitTermination()
        # df_bronze_click_event=spark.read\
        #         .format("delta")\
        #         .load(f"/home/vivekpanthi/DataEngineering/e_commerce_transaction_real_time_processing/data/bronze/click_event/delta")
        # df_bronze_purchase_event=spark.read\
        #         .format("delta")\
        #         .load(f"/home/vivekpanthi/DataEngineering/e_commerce_transaction_real_time_processing/data/bronze/purchase_event/delta")
        # df_bronze_payment_event=spark.read\
        #         .format("delta")\
        #         .load(f"/home/vivekpanthi/DataEngineering/e_commerce_transaction_real_time_processing/data/bronze/payment_event/delta")
        # df_bronze_shipment_event=spark.read\
        #         .format("delta")\
        #         .load(f"/home/vivekpanthi/DataEngineering/e_commerce_transaction_real_time_processing/data/bronze/shipment_event/delta")

        # df_bronze_click_event.show()
        # df_bronze_purchase_event.show()
        # df_bronze_payment_event.show()
        # df_bronze_shipment_event.show()