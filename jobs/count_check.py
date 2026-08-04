from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("CountCheck").getOrCreate()

try:
    valid = spark.read.parquet("/storage/raw/events").count()
except Exception as e:
    valid = 0
    print("No valid data found:", e)

try:
    rejected = spark.read.parquet("/storage/dlq/events").count()
except Exception as e:
    rejected = 0
    print("No rejected data found:", e)

print(f"VALID RECORDS: {valid}")
print(f"REJECTED RECORDS: {rejected}")
total = valid + rejected
if total > 0:
    print(f"VALIDATION RATE: {valid/total*100:.2f}%")
spark.stop()
