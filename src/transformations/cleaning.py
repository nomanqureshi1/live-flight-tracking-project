from datetime import datetime
from pyspark.sql import functions as F
from delta.tables import DeltaTable

def clean_flights(spark,config):
    today = datetime.now().strftime("%Y-%m-%d")
    input_path = f"{config['storage']['bronze']}/ingestion_date={today}"
    df = spark.read.format("parquet").load(input_path)
    
    
    
        # Cast strings to proper types
    df = (df
        .withColumn("time_position", F.col("time_position").cast("long"))
        .withColumn("last_contact", F.col("last_contact").cast("long"))
        .withColumn("longitude", F.col("longitude").cast("double"))
        .withColumn("latitude", F.col("latitude").cast("double"))
        .withColumn("baro_altitude", F.col("baro_altitude").cast("double"))
        .withColumn("on_ground", F.col("on_ground").cast("boolean"))
        .withColumn("velocity", F.col("velocity").cast("double"))
        .withColumn("true_track", F.col("true_track").cast("double"))
        .withColumn("vertical_rate", F.col("vertical_rate").cast("double"))
        .withColumn("geo_altitude", F.col("geo_altitude").cast("double"))
        .withColumn("position_source", F.col("position_source").cast("long"))
        .withColumn("spi", F.col("spi").cast("boolean"))
    )
    
    
    
                                         
    df=df.dropna(subset=["icao24", "latitude", "longitude", "time_position"])
    df=df.withColumn("callsign", F.trim(F.col("callsign")))
    df = df.withColumn("event_time", F.from_unixtime(F.col("time_position")))
    df = df.withColumn("ingestion_date", F.lit(today))

    
    dedupe_keys = config['transformations']['dedup_keys']
    df= df.dropDuplicates(dedupe_keys)
    
    
    silver_path = config['storage']['silver']
    
    if not DeltaTable.isDeltaTable(spark, silver_path):
        df.write.format("delta").partitionBy("ingestion_date").save(silver_path)
        print(f"Data written to {silver_path} for the first time.")
        return
    
    target= DeltaTable.forPath(spark, silver_path)
    target.alias("t").merge(
        df.alias("s"),
        "t.icao24=s.icao24 AND t.time_position=s.time_position"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

    print(f"Merged {df.count()} records into Silver")