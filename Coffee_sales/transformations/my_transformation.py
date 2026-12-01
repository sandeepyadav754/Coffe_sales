from pyspark import pipelines as dp

source_path = "coffe_sales1.gold1.coffe_sales"
@dp.table(
    comment="raw data from source system"
)
def raw_data():
    return (
        spark.readStream.table(source_path)
    )
@dp.materialized_view()
def silver_data():
    return (
        spark.read.table("raw_data")
    )

@dp.materialized_view()
def gold_data():
    return (
        spark.read.table("silver_data")
    )