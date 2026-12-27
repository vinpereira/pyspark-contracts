import inspect

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from pyspark_contracts import Contract, ContractSchema, Field, ViolationReport, check

SCHEMA = StructType([StructField("vin", StringType()), StructField("n", LongType())])
ROWS = [("a", 1), ("a", 2), ("b", -1)]


class Readings(Contract):
    vin = Field(StringType(), nullable=False, unique=True)
    n = Field(LongType(), min_value=0)

    @check("n must not exceed the limit")
    def under_limit(self, df, limit: int):
        return F.col("n") > limit


def _shape(report: ViolationReport):
    return report.row_count, [
        (v.kind, v.column, v.check, v.failure_count) for v in report.violations
    ]


def test_validate_on_the_class_matches_an_instance(spark):
    df = spark.createDataFrame(ROWS, SCHEMA)
    on_class = Readings.validate(df, mode="soft", limit=1)
    on_instance = Readings().validate(df, mode="soft", limit=1)
    assert _shape(on_class) == _shape(on_instance)
    assert {v.kind for v in on_class.violations} == {
        "duplicate_value",
        "value_out_of_range",
        "check_failed",
    }


def test_split_on_the_class(spark):
    df = spark.createDataFrame(ROWS, SCHEMA)
    valid, rejected = Readings.split(df, limit=1)
    assert valid.count() == 0
    assert rejected.count() == 3


def test_hard_mode_on_the_class_still_raises(spark):
    from pyspark_contracts import ContractViolationError

    df = spark.createDataFrame(ROWS, SCHEMA)
    with pytest.raises(ContractViolationError):
        Readings.validate(df, limit=1)


def test_explicit_unbound_call_with_an_instance_still_works(spark):
    class Overriding(Readings):
        def validate(self, df, **kwargs):
            return Contract.validate(self, df, **kwargs)

    df = spark.createDataFrame(ROWS, SCHEMA)
    assert _shape(Overriding().validate(df, mode="soft", limit=1)) == _shape(
        Readings().validate(df, mode="soft", limit=1)
    )


def test_super_call_from_an_override_still_works(spark):
    class Overriding(Readings):
        def split(self, df, **kwargs):
            return super().split(df, **kwargs)

    df = spark.createDataFrame(ROWS, SCHEMA)
    assert Overriding().split(df, limit=1).rejected.count() == 3


def test_contract_schema_on_the_class_raises_a_clear_error(spark):
    df = spark.createDataFrame(ROWS, SCHEMA)
    with pytest.raises(TypeError, match=r"ContractSchema\.validate\(\) .*instance"):
        ContractSchema.validate(df)


def test_contract_schema_instance_still_works(spark):
    with pytest.warns(UserWarning, match="under_limit"):
        schema = ContractSchema.from_dict(Readings.to_dict())
    df = spark.createDataFrame(ROWS, SCHEMA)
    assert schema.validate(df, mode="soft")


def test_class_attribute_keeps_name_doc_and_signature():
    for name in ("validate", "split"):
        attr = getattr(Readings, name)
        assert attr.__name__ == name
        assert attr.__doc__ == getattr(Readings(), name).__doc__
        assert "df" in inspect.signature(attr).parameters
