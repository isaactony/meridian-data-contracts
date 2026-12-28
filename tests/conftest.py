import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / d) for d in ("quality", "sources", "deploy", "report")]


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession
    builder = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", 1).config("spark.ui.enabled", False)
               .config("spark.databricks.delta.snapshotPartitions", 1)
               .config("spark.driver.host", "localhost").config("spark.driver.bindAddress", "127.0.0.1")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def contract(name):
    from contract import Contract
    return Contract((ROOT / "contracts" / f"{name}.yaml").read_text(encoding="utf-8"))


@pytest.fixture
def contracts():
    return {n: contract(n) for n in ("customers", "order_lines", "orders", "products", "stores")}
