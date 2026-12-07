# bronze schema making for po data
from pyspark.sql.types import *



def create_bronze_schema(columns):
    schema = StructType([
        StructField(col, StringType(), True)
        for col in columns
    ])
    return schema
