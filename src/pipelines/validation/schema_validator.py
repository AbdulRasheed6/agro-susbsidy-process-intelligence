from typing import Dict, List
from collections import Counter
from pyspark.sql import DataFrame
from pyspark.sql.types import _parse_datatype_string


class SchemaValidationError(ValueError):
    """
    Raised when a DataFrame schema does not match the expected canonical schema
    """
    pass


class SchemaValidator:
    """
    Validates that a transformed DataFrame conforms strictly to a target schema.
    Validates column presence, duplicate names, unexpected extra columns, 
    exact column ordering, and data type compatibility.
    """

    def __init__(self, expected_schema: Dict[str, str]):
        self.expected_schema = expected_schema
        self.expected_columns = list(expected_schema.keys())

    def validate(self, df: DataFrame) -> None:
        self._validate_missing_columns(df)
        self._validate_duplicate_columns(df)
        self._validate_extra_columns(df)
        self._validate_column_order(df)
        self._validate_column_types(df)

    def _validate_missing_columns(self, df: DataFrame) -> None:
        actual_columns = set(df.columns)
        missing = [col for col in self.expected_columns if col not in actual_columns]

        if missing:
            raise SchemaValidationError(f"Missing required columns: {missing}")

    def _validate_duplicate_columns(self, df: DataFrame) -> None:
        counts = Counter(df.columns)
        duplicates = [col for col, count in counts.items() if count > 1]

        if duplicates:
            raise SchemaValidationError(f"Duplicate columns detected: {duplicates}")

    def _validate_extra_columns(self, df: DataFrame) -> None:
        expected = set(self.expected_columns)
        extra = [col for col in df.columns if col not in expected]

        if extra:
            raise SchemaValidationError(f"Unexpected extra columns detected: {extra}")

    def _validate_column_order(self, df: DataFrame) -> None:
        if df.columns != self.expected_columns:
            raise SchemaValidationError(
                "Column order mismatch.\n\n"
                f"Expected order:\n{self.expected_columns}\n\n"
                f"Received order:\n{df.columns}"
            )

    def _validate_column_types(self, df: DataFrame) -> None:
        actual_types = dict(df.dtypes)
        mismatches = []

        for column, expected_type_str in self.expected_schema.items():
            actual_type_str = actual_types.get(column)

            if not actual_type_str:
                continue  # Caught by _validate_missing_columns

            # Normalize and compare PySpark types safely using DataType parsing
            try:
                expected_dt = _parse_datatype_string(expected_type_str)
                actual_dt = _parse_datatype_string(actual_type_str)

                if expected_dt != actual_dt:
                    mismatches.append(
                        {
                            "column": column,
                            "expected": str(expected_dt),
                            "actual": str(actual_dt),
                        }
                    )
            except Exception:
                # Fallback to normalized lower-case string comparison if parsing fails
                if expected_type_str.lower().strip() != actual_type_str.lower().strip():
                    mismatches.append(
                        {
                            "column": column,
                            "expected": expected_type_str,
                            "actual": actual_type_str,
                        }
                    )

        # Correctly placed outside the inspection loop
        if mismatches:
            raise SchemaValidationError(f"Column datatype mismatches detected: {mismatches}")