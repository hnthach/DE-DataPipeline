from pyspark.sql import  SparkSession, DataFrame
from typing import Dict

class SparkWriteMongoDB:
    def __init__(self, spark : SparkSession, mongodb_config: Dict ):
        self.spark = spark
        self.mongodb_config = mongodb_config

    def spark_write_mongodb(self,df_to_write: DataFrame, database: str, uri:str, collection:str, mode: str):
        df_to_write.write \
            .format("mongodb") \
            .option("database", database) \
            .option("uri", uri) \
            .option("collection", collection) \
            .mode(mode) \
            .save()

        print(f"Successfully wrote data to Mongodb collection: {collection}")