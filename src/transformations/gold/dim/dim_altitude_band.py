from pyspark.sql import functions as F
from delta.tables import DeltaTable


# Add to src/transformations/dimensions.py

def build_dim_altitude_band(spark, config):
    data = [
        (1, "Ground", 0, 0),
        (2, "Low", 1, 1000),
        (3, "Medium", 1001, 5000),
        (4, "High", 5001, 10000),
        (5, "Cruise", 10001, 15000),
        (6, "Upper Cruise", 15001, 99999),
    ]
    
    columns = ["altitude_band_id", "altitude_band", "min_altitude_m", "max_altitude_m"]
    dim_altitude = spark.createDataFrame(data, columns)
    
    dim_path = f"{config['storage']['gold_dims']}/dim_altitude_band"
    dim_altitude.write.format("delta").mode("overwrite").save(dim_path)
    
    print(f"Created dim_altitude_band with {dim_altitude.count()} bands")