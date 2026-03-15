from pyspark.sql import SparkSession

def create_spark_session(config):
    spark=(
        SparkSession.builder
        .appName(config["spark"]["app_name"])
        .master(config["spark"]["master"])
    

        .config("spark.jars.packages",
            "io.delta:delta-spark_2.12:3.1.0,"
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262"
        )
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        
        # MinIO
        .config("spark.hadoop.fs.s3a.endpoint", config["minio"]["endpoint"])
        .config("spark.hadoop.fs.s3a.access.key", config["minio"]["access_key"])
        .config("spark.hadoop.fs.s3a.secret.key", config["minio"]["secret_key"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        
        .getOrCreate()
    )
    return spark