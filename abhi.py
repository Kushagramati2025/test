
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, avg, count

# Create Spark session
spark = SparkSession.builder \
    .appName("Employee Example") \
    .getOrCreate()

# Sample data
data = [
    (1, "Alice", "HR", 40000),
    (2, "Bob", "IT", 60000),
    (3, "Charlie", "IT", 70000),
    (4, "David", "HR", 30000),
    (5, "Eve", "Finance", 90000)
    
]

columns = ["id", "name", "department", "salary"]

# Create DataFrame
df = spark.createDataFrame(data, columns)

print("=== Original Data ===")
df.show()

# 🔹 Filter employees with salary > 50000
high_salary_df = df.filter(col("salary") > 50000)

print("=== High Salary Employees ===")
high_salary_df.show()

# 🔹 Add new column: salary_category
df = df.withColumn(
    "salary_category",
    when(col("salary") >= 70000, "High")
    .when(col("salary") >= 50000, "Medium")
    .otherwise("Low")
)

print("=== With Salary Category ===")
df.show()

# 🔹 Group by department and calculate avg salary + count
agg_df = df.groupBy("department").agg(
    avg("salary").alias("avg_salary"),
    count("*").alias("employee_count")
)

print("=== Aggregated Data ===")
agg_df.show()