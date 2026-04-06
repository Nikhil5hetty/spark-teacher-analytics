from pathlib import Path
import sys

import pytest

from teacher_analytics.pipeline import create_spark_session


ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))


@pytest.fixture(scope="session")
def spark_session():
    spark = create_spark_session("spark-teacher-analytics-tests")
    yield spark
    spark.stop()
