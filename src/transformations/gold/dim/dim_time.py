
from pyspark.sql import functions as F
from delta.tables import DeltaTable


def build_dim_time(spark, config):
    df = spark.read.format("delta").load(config["storage"]["silver"])
    
    dim_time = (df
        .select("event_time")
        .withColumn("event_time", F.col("event_time").cast("timestamp"))
        .withColumn("date", F.to_date("event_time"))
        .withColumn("hour", F.hour("event_time"))
        .withColumn("day_of_week", F.dayofweek("event_time"))
        .withColumn("day_name", F.date_format("event_time", "EEEE"))
        .withColumn("month", F.month("event_time"))
        .withColumn("month_name", F.date_format("event_time", "MMMM"))
        .withColumn("year", F.year("event_time"))
        .withColumn("quarter", F.quarter("event_time"))
        .withColumn("is_weekend", F.when(F.dayofweek("event_time").isin(1, 7), True).otherwise(False))
        .select("date", "hour", "day_of_week", "day_name", "month", "month_name", "year", "quarter", "is_weekend")
        .distinct()
        .withColumn("time_id", F.monotonically_increasing_id())
    )
    
    dim_path = f"{config['storage']['gold_dims']}/dim_time"
    
    if not DeltaTable.isDeltaTable(spark, dim_path):
        dim_time.write.format("delta").save(dim_path)
        print(f"Created dim_time with {dim_time.count()} records")
        return
    
    target = DeltaTable.forPath(spark, dim_path)
    target.alias("t").merge(
        dim_time.alias("s"),
        "t.date = s.date AND t.hour = s.hour"
    ).whenNotMatchedInsertAll().execute()
    
    print("dim_time updated")