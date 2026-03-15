# src/transformations/facts.py
from pyspark.sql import functions as F
from delta.tables import DeltaTable

def build_fact_flight_metrics(spark, config):
    # Read Silver
    df = spark.read.format("delta").load(config["storage"]["silver"])
    
    # Read dimensions
    dim_country = spark.read.format("delta").load(f"{config['storage']['gold_dims']}/dim_country")
    dim_time = spark.read.format("delta").load(f"{config['storage']['gold_dims']}/dim_time")
    dim_altitude = spark.read.format("delta").load(f"{config['storage']['gold_dims']}/dim_altitude_band")
    dim_velocity = spark.read.format("delta").load(f"{config['storage']['gold_dims']}/dim_velocity_band")
    
    # Prepare Silver for joins
    df = (df
        .withColumn("event_time", F.col("event_time").cast("timestamp"))
        .withColumn("date", F.to_date("event_time"))
        .withColumn("hour", F.hour("event_time"))
    )
    
    # Join country
    df = df.join(dim_country, on="origin_country", how="left")
    
    # Join time
    df = df.join(dim_time, on=["date", "hour"], how="left")
    
    # Join altitude band
    df = df.join(
        dim_altitude,
        (F.col("baro_altitude") >= F.col("min_altitude_m")) &
        (F.col("baro_altitude") <= F.col("max_altitude_m")),
        how="left"
    )
    
    # Join velocity band
    df = df.join(
        dim_velocity,
        (F.col("velocity") >= F.col("min_velocity_ms")) &
        (F.col("velocity") <= F.col("max_velocity_ms")),
        how="left"
    )
    
    # Build fact table — select only keys + measures
    fact = df.select(
        F.col("icao24"),
        F.col("country_id"),
        F.col("time_id"),
        F.col("altitude_band_id"),
        F.col("velocity_band_id"),
        F.col("latitude"),
        F.col("longitude"),
        F.col("baro_altitude"),
        F.col("velocity"),
        F.col("vertical_rate"),
        F.col("true_track"),
        F.col("on_ground"),
        F.col("event_time")
    )
    
    fact_path = f"{config['storage']['gold_fact']}/fact_flight_metrics"
    fact.write.format("delta").mode("overwrite").save(fact_path)
    
    print(f"Built fact_flight_metrics with {fact.count()} records")