"""
Thực hành "Chapter 2: A Gentle Introduction to Spark" (Spark: The Definitive Guide).
Các ví dụ Python trong sách được chạy lại theo đúng thứ tự, mỗi bước in tiêu đề để dễ đối chiếu.

Chạy:  spark-submit --master local[*] ch02/chapter2_gentle_intro.py ch02/data
"""
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import max, desc  # noqa: A004 (giữ đúng như sách)

data_dir = sys.argv[1] if len(sys.argv) > 1 else "ch02/data"


def step(title):
    print("\n" + "-" * 70 + f"\n>>> {title}\n" + "-" * 70)


# --- The SparkSession ---------------------------------------------------------------
spark = SparkSession.builder.appName("Chapter2-GentleIntro").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
step("The SparkSession")
print(spark)

# --- DataFrames ------------------------------------------------------------------------
step('DataFrames: myRange = spark.range(1000).toDF("number")')
myRange = spark.range(1000).toDF("number")
myRange.show(5)

# --- Partitions -----------------------------------------------------------------------
step("Partitions")
print("Số partition của myRange:", myRange.rdd.getNumPartitions())

# --- Transformations (lazy) ------------------------------------------------------------
step('Transformations: divisBy2 = myRange.where("number % 2 = 0")  (narrow, lazy)')
divisBy2 = myRange.where("number % 2 = 0")
print("Chưa có job nào chạy - transformation chỉ được ghi lại trong kế hoạch (lazy evaluation).")

# --- Actions --------------------------------------------------------------------------
step("Actions: divisBy2.count()")
print(divisBy2.count())  # 500

# --- An End-to-End Example -------------------------------------------------------------
step("End-to-End: đọc flight-data/csv/2015-summary.csv")
flightData2015 = spark\
    .read\
    .option("inferSchema", "true")\
    .option("header", "true")\
    .csv(f"{data_dir}/flight-data/csv/2015-summary.csv")
flightData2015.printSchema()

step("flightData2015.take(3)")
for r in flightData2015.take(3):
    print(r)

step('flightData2015.sort("count").explain()  (wide transformation -> Exchange)')
flightData2015.sort("count").explain()

step('spark.conf.set("spark.sql.shuffle.partitions", "5"); sort("count").take(2)')
spark.conf.set("spark.sql.shuffle.partitions", "5")
print(flightData2015.sort("count").take(2))

# --- DataFrames and SQL ------------------------------------------------------------------
step("DataFrames and SQL: cùng một physical plan")
flightData2015.createOrReplaceTempView("flight_data_2015")

sqlWay = spark.sql("""
SELECT DEST_COUNTRY_NAME, count(1)
FROM flight_data_2015
GROUP BY DEST_COUNTRY_NAME
""")
dataFrameWay = flightData2015\
    .groupBy("DEST_COUNTRY_NAME")\
    .count()
print("# sqlWay.explain()")
sqlWay.explain()
print("# dataFrameWay.explain()")
dataFrameWay.explain()

step('spark.sql("SELECT max(count) from flight_data_2015").take(1)')
print(spark.sql("SELECT max(count) from flight_data_2015").take(1))

step('flightData2015.select(max("count")).take(1)')
print(flightData2015.select(max("count")).take(1))

step("Top 5 quốc gia đến (SQL)")
maxSql = spark.sql("""
SELECT DEST_COUNTRY_NAME, sum(count) as destination_total
FROM flight_data_2015
GROUP BY DEST_COUNTRY_NAME
ORDER BY sum(count) DESC
LIMIT 5
""")
maxSql.show()

step("Top 5 quốc gia đến (DataFrame API)")
flightData2015\
    .groupBy("DEST_COUNTRY_NAME")\
    .sum("count")\
    .withColumnRenamed("sum(count)", "destination_total")\
    .sort(desc("destination_total"))\
    .limit(5)\
    .show()

step("Kế hoạch thực thi của truy vấn Top 5 (.explain())")
flightData2015\
    .groupBy("DEST_COUNTRY_NAME")\
    .sum("count")\
    .withColumnRenamed("sum(count)", "destination_total")\
    .sort(desc("destination_total"))\
    .limit(5)\
    .explain()

spark.stop()
