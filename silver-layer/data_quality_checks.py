"""
Data quality framework for Silver layer.
Runs row-level and aggregate checks, publishes results to a DQ log Delta table,
and raises alerts via Azure Monitor / Teams webhook on critical failures.
"""

from __future__ import annotations
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, count, when, isnan, isnull, lit, current_timestamp
import requests
import logging

logger = logging.getLogger(__name__)

spark = SparkSession.builder.getOrCreate()

DQ_LOG_PATH = spark.conf.get("pipeline.dq_log_path", "/mnt/silver/_dq_log")


@dataclass
class DQCheck:
    name: str
    column: Optional[str]
    check_fn: Callable[[DataFrame], bool]
    severity: str = "error"   # "error" stops pipeline, "warning" logs and continues
    description: str = ""


@dataclass
class DQResult:
    check_name: str
    column: Optional[str]
    passed: bool
    severity: str
    row_count: int
    failed_count: int
    pass_rate: float
    table_name: str
    description: str = ""


class DataQualityRunner:
    def __init__(self, df: DataFrame, table_name: str):
        self.df = df
        self.table_name = table_name
        self.checks: List[DQCheck] = []
        self.results: List[DQResult] = []

    def add_not_null_check(self, column: str, severity: str = "error") -> "DataQualityRunner":
        def check(df: DataFrame) -> Dict:
            total = df.count()
            nulls = df.filter(col(column).isNull() | isnan(column)).count()
            return {"total": total, "failed": nulls}

        self.checks.append(DQCheck(
            name=f"not_null_{column}",
            column=column,
            check_fn=check,
            severity=severity,
            description=f"Column '{column}' must not contain nulls",
        ))
        return self

    def add_uniqueness_check(self, columns: List[str], severity: str = "error") -> "DataQualityRunner":
        col_names = ", ".join(columns)

        def check(df: DataFrame) -> Dict:
            total = df.count()
            distinct = df.dropDuplicates(columns).count()
            duplicates = total - distinct
            return {"total": total, "failed": duplicates}

        self.checks.append(DQCheck(
            name=f"unique_{col_names.replace(', ', '_')}",
            column=col_names,
            check_fn=check,
            severity=severity,
            description=f"Columns [{col_names}] must be unique",
        ))
        return self

    def add_accepted_values_check(
        self, column: str, accepted: List[str], severity: str = "warning"
    ) -> "DataQualityRunner":
        def check(df: DataFrame) -> Dict:
            total = df.count()
            invalid = df.filter(~col(column).isin(accepted)).count()
            return {"total": total, "failed": invalid}

        self.checks.append(DQCheck(
            name=f"accepted_values_{column}",
            column=column,
            check_fn=check,
            severity=severity,
            description=f"Column '{column}' must be one of {accepted}",
        ))
        return self

    def add_range_check(
        self, column: str, min_val=None, max_val=None, severity: str = "warning"
    ) -> "DataQualityRunner":
        def check(df: DataFrame) -> Dict:
            total = df.count()
            condition = lit(False)
            if min_val is not None:
                condition = condition | (col(column) < min_val)
            if max_val is not None:
                condition = condition | (col(column) > max_val)
            failed = df.filter(condition).count()
            return {"total": total, "failed": failed}

        self.checks.append(DQCheck(
            name=f"range_{column}",
            column=column,
            check_fn=check,
            severity=severity,
            description=f"Column '{column}' must be between {min_val} and {max_val}",
        ))
        return self

    def run(self) -> List[DQResult]:
        critical_failures = []

        for check in self.checks:
            metrics = check.check_fn(self.df)
            total = metrics["total"]
            failed = metrics["failed"]
            passed = failed == 0
            pass_rate = round((total - failed) / total * 100, 2) if total > 0 else 100.0

            result = DQResult(
                check_name=check.name,
                column=check.column,
                passed=passed,
                severity=check.severity,
                row_count=total,
                failed_count=failed,
                pass_rate=pass_rate,
                table_name=self.table_name,
                description=check.description,
            )
            self.results.append(result)

            status = "PASS" if passed else f"FAIL ({failed} rows)"
            logger.info("[DQ] %s — %s — pass_rate=%.2f%%", check.name, status, pass_rate)

            if not passed and check.severity == "error":
                critical_failures.append(check.name)

        self._persist_results()

        if critical_failures:
            raise ValueError(
                f"Critical DQ failures on {self.table_name}: {critical_failures}. Pipeline halted."
            )

        return self.results

    def _persist_results(self) -> None:
        rows = [
            {
                "check_name": r.check_name,
                "column_name": r.column,
                "table_name": r.table_name,
                "passed": r.passed,
                "severity": r.severity,
                "row_count": r.row_count,
                "failed_count": r.failed_count,
                "pass_rate": r.pass_rate,
                "description": r.description,
                "run_timestamp": None,
            }
            for r in self.results
        ]
        dq_df = spark.createDataFrame(rows).withColumn(
            "run_timestamp", current_timestamp()
        )
        dq_df.write.format("delta").mode("append").save(DQ_LOG_PATH)
