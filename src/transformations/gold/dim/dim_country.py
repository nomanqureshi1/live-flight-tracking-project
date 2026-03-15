# src/transformations/dimensions.py
from pyspark.sql import functions as F
from delta.tables import DeltaTable

def build_dim_country(spark, config):
    df = spark.read.format("delta").load(config["storage"]["silver"])
    
    dim_country = (df
        .select("origin_country")
        .distinct()
        .withColumn("country_id", F.monotonically_increasing_id())
        .withColumn("continent", F.when(F.col("origin_country").isin("United States", "Canada", "Mexico"), "North America")
            .when(F.col("origin_country").isin("Germany", "France", "United Kingdom", "Spain", "Italy", "Netherlands", "Sweden", "Norway", "Denmark", "Finland", "Poland", "Austria", "Switzerland", "Belgium", "Ireland", "Portugal", "Czech Republic", "Luxembourg"), "Europe")
            .when(F.col("origin_country").isin("China", "Japan", "South Korea", "India", "Thailand", "Singapore", "Malaysia", "Indonesia"), "Asia")
            .when(F.col("origin_country").isin("Brazil", "Argentina", "Colombia", "Chile", "Peru"), "South America")
            .when(F.col("origin_country").isin("Australia", "New Zealand"), "Oceania")
            .when(F.col("origin_country").isin("South Africa", "Nigeria", "Kenya", "Egypt", "Morocco"), "Africa")
            .otherwise("Other"))
        .withColumn("region", F.when(F.col("continent") == "Europe", "EMEA")
            .when(F.col("continent") == "Africa", "EMEA")
            .when(F.col("continent") == "North America", "Americas")
            .when(F.col("continent") == "South America", "Americas")
            .when(F.col("continent") == "Asia", "APAC")
            .when(F.col("continent") == "Oceania", "APAC")
            .otherwise("Other"))
    )
    
    dim_path = f"{config['storage']['gold_dims']}/dim_country"
    
    if not DeltaTable.isDeltaTable(spark, dim_path):
        dim_country.write.format("delta").save(dim_path)
        print(f"Created dim_country with {dim_country.count()} countries")
        return
    
    target = DeltaTable.forPath(spark, dim_path)
    target.alias("t").merge(
        dim_country.alias("s"),
        "t.origin_country = s.origin_country"
    ).whenNotMatchedInsertAll().execute()
    
    print("dim_country updated")