# runner.py
from src.utils.config_loader import load_config
from src.utils.spark_session import create_spark_session
from src.ingestion.opensky_client import pull_state
from src.ingestion.writer import write_to_bronze
from src.transformations.cleaning import clean_flights
from src.transformations.gold.dim.dim_country import build_dim_country
from src.transformations.gold.dim.dim_time import build_dim_time
from src.transformations.gold.dim.dim_altitude_band import build_dim_altitude_band
from src.transformations.gold.dim.dim_velocity_band import build_dim_velocity_band
from src.transformations.gold.fact.fact_flight_metrics import build_fact_flight_metrics
from src.quality.checks import run_all_checks

def main():
    config = load_config("configs/pipeline_flights.yaml")
    spark = create_spark_session(config)

    print("=== BRONZE: Ingesting from OpenSky API ===")
    states = pull_state(config)
    write_to_bronze(spark, states, config)

    print("=== SILVER: Cleaning and merging ===")
    clean_flights(spark, config)

    print("=== QUALITY: Running checks ===")
    passed = run_all_checks(spark, config)
    if not passed:
        print("Quality checks failed — stopping pipeline")
        return

    print("=== GOLD: Building dimensions ===")
    build_dim_country(spark, config)
    build_dim_time(spark, config)
    build_dim_altitude_band(spark, config)
    build_dim_velocity_band(spark, config)

    print("=== GOLD: Building fact table ===")
    build_fact_flight_metrics(spark, config)

    print("=== Pipeline complete ===")

if __name__ == "__main__":
    main()
