from pyspark.sql import functions as F
from delta.tables import DeltaTable


# Add to src/transformations/dimensions.py

def build_dim_velocity_band(spark, config):
    data = [
        (1, "Stationary", 0, 0),
        (2, "Taxi", 1, 50),
        (3, "Slow", 51, 150),
        (4, "Medium", 151, 250),
        (5, "Fast", 251, 350),
        (6, "Very Fast", 351, 99999),
    ]
    
    columns = ["velocity_band_id", "velocity_band", "min_velocity_ms", "max_velocity_ms"]
    dim_velocity = spark.createDataFrame(data, columns)
    
    dim_path = f"{config['storage']['gold_dims']}/dim_velocity_band"
    dim_velocity.write.format("delta").mode("overwrite").save(dim_path)
    
    print(f"Created dim_velocity_band with {dim_velocity.count()} bands")