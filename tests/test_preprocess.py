"""Test unitaire du nettoyage (lance dans le conteneur tools)."""
from pyspark.sql import SparkSession
from preprocess import clean

def test_clean():
    spark = SparkSession.builder.master("local[1]").appName("t").getOrCreate()
    rows = [("Visit http://x.com NOW!!! 123  You're GREAT",), (None,)]
    out = [r.clean_text for r in clean(spark.createDataFrame(rows, "t string"), "t").collect()]
    assert out == ["visit now you're great", ""], out
    print("test_preprocess : OK")
    spark.stop()

if __name__ == "__main__":
    test_clean()
