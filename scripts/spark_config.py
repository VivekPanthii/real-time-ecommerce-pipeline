from pyspark.sql import SparkSession

def spark_configuration():
    return (
        SparkSession\
        .builder\
        .appName("streaming_kafka_pipeline")\
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")\
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,"
                "io.delta:delta-spark_2.13:4.0.0"
                )\
        .getOrCreate()
    )