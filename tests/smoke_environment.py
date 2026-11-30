import tempfile

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def main():
    builder = (
        SparkSession.builder
        .appName("VelosipedEnvironmentTest")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        print(f"Spark version: {spark.version}")

        df = spark.range(10)

        assert df.count() == 10
        print("[OK] Spark processing")

        with tempfile.TemporaryDirectory() as tmp:
            path = f"{tmp}/delta_test"

            df.write.format("delta").mode("overwrite").save(path)

            result = spark.read.format("delta").load(path)

            assert result.count() == 10
            print("[OK] Delta Lake write and read")

        print("[OK] Velosiped environment ready")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
