from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, StringType

transaction_schema = StructType([
    StructField("transaction_id", IntegerType(), True),
    StructField("user_id", IntegerType(), True),
    StructField("amount", DoubleType(), True),
    StructField("timestamp", StringType(), True),
])
