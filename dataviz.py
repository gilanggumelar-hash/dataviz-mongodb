from pyspark.sql import SparkSession
import matplotlib.pyplot as plt


spark = SparkSession.builder \
    .appName("MongoDB-Spark-Visualization") \
    .config("spark.jars.packages",
            "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0,"
            "org.mongodb:mongodb-driver-sync:4.11.1") \
    .config("spark.mongodb.read.connection.uri", "mongodb://127.0.0.1:27017") \
    .config("spark.mongodb.write.connection.uri", "mongodb://127.0.0.1:27017") \
    .config("spark.mongodb.read.database", "PU_BIG_DATA") \
    .config("spark.mongodb.read.collection", "RUMKIT") \
    .getOrCreate()

df = spark.read.format("mongodb").load()

print("=== Check Connection ===")
df.show(1)


df.createOrReplaceTempView("RUMKIT_VIEW")


rumkit_summary = spark.sql("""
SELECT propinsi, SUM(total_layanan) AS total_layanan
FROM RUMKIT_VIEW
GROUP BY propinsi
ORDER BY total_layanan DESC
LIMIT 5
""")

rumkit_summary.show()

pdf = rumkit_summary.toPandas()

# -------- BAR CHART --------
plt.figure()
plt.bar(pdf['propinsi'], pdf['total_layanan'])
plt.xlabel('Province')
plt.ylabel('Total Services')
plt.title('Total Hospital Services per Province')
plt.xticks(rotation=45)
plt.tight_layout()
plt.show()


# -------- PIE CHART --------
plt.figure()
plt.pie(pdf['total_layanan'], labels=pdf['propinsi'], autopct='%1.1f%%')
plt.title('Service Distribution by Province')
plt.tight_layout()
plt.show()

spark.stop()
