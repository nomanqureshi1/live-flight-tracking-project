# src/ingestion/writer.py
from datetime import datetime
from pyspark.sql.types import StructType, StructField, StringType

def write_to_bronze(spark, states, config):
    columns = [
        "icao24", "callsign", "origin_country", "time_position",
        "last_contact", "longitude", "latitude", "baro_altitude",
        "on_ground", "velocity", "true_track", "vertical_rate",
        "sensors", "geo_altitude", "squawk", "spi", "position_source"
    ]
    
    schema = StructType([StructField(col, StringType()) for col in columns])
    
    rows = [tuple(str(val) if val is not None else None for val in s) for s in states]
    
    df = spark.createDataFrame(rows, schema)
    
    today = datetime.now().strftime("%Y-%m-%d")
    output_path = f"{config['storage']['bronze']}/ingestion_date={today}"
    
    df.write.format("parquet").mode("append").save(output_path)
    print(f"Written {df.count()} records to {output_path}")