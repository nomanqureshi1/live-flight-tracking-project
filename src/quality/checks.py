# src/quality/checks.py
from pyspark.sql import functions as F
from datetime import datetime

def check_row_count(df, min_rows):
    count = df.count()
    passed = count >= min_rows
    return {"check": "row_count", "value": count, "threshold": min_rows, "passed": passed}

def check_nulls(df, columns):
    results = []
    total = df.count()
    for col in columns:
        null_count = df.filter(F.col(col).isNull()).count()
        null_pct = round(null_count / total * 100, 2) if total > 0 else 0
        results.append({
            "check": "null_check",
            "column": col,
            "null_count": null_count,
            "null_pct": null_pct,
            "passed": null_pct < 10  # less than 10% nulls
        })
    return results

def check_freshness(df, timestamp_col, max_age_hours=24):
    df = df.withColumn(timestamp_col, F.col(timestamp_col).cast("timestamp"))
    latest = df.agg(F.max(timestamp_col)).collect()[0][0]
    if latest is None:
        return {"check": "freshness", "passed": False, "reason": "no data"}
    
    age_hours = (datetime.now() - latest).total_seconds() / 3600
    return {
        "check": "freshness",
        "latest_record": str(latest),
        "age_hours": round(age_hours, 2),
        "threshold_hours": max_age_hours,
        "passed": age_hours <= max_age_hours
    }

def check_uniqueness(df, keys):
    total = df.count()
    distinct = df.select(keys).distinct().count()
    duplicates = total - distinct
    return {
        "check": "uniqueness",
        "total": total,
        "distinct": distinct,
        "duplicates": duplicates,
        "passed": duplicates == 0
    }

def run_all_checks(spark, config):
    df = spark.read.format("delta").load(config["storage"]["silver"])
    
    results = []
    
    # Row count
    results.append(check_row_count(df, config["quality"]["min_rows"]))
    
    # Null checks on critical columns
    results.extend(check_nulls(df, ["icao24", "latitude", "longitude", "velocity"]))
    
    # Freshness
    results.append(check_freshness(df, "event_time"))
    
    # Uniqueness
    results.append(check_uniqueness(df, config["transformations"]["dedup_keys"]))
    
    # Print results
    all_passed = True
    for r in results:
        status = "PASS" if r["passed"] else "FAIL"
        print(f"[{status}] {r['check']} — {r}")
        if not r["passed"]:
            all_passed = False
    
    if all_passed:
        print("\nAll quality checks passed")
    else:
        print("\nSome checks failed — review before using Gold")
    
    return all_passed