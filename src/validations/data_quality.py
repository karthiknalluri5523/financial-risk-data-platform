"""Data-quality framework — declarative rules + Spark execution.

Rule types:
  - not_null
  - unique
  - in_set
  - range
  - regex
  - row_count_min

Usage:
    from src.validations.data_quality import DataQualityRunner, Rule
    runner = DataQualityRunner([
        Rule.not_null("transaction_id"),
        Rule.unique("transaction_id"),
        Rule.range("amount", min_value=0, max_value=1e9),
    ])
    report = runner.run(df)
    if not report.passed:
        raise ValueError(report.summary())
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass
class Rule:
    name: str
    column: str
    kind: str
    params: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def not_null(cls, column: str) -> "Rule":
        return cls(name=f"not_null::{column}", column=column, kind="not_null")

    @classmethod
    def unique(cls, column: str) -> "Rule":
        return cls(name=f"unique::{column}", column=column, kind="unique")

    @classmethod
    def in_set(cls, column: str, values: list[Any]) -> "Rule":
        return cls(
            name=f"in_set::{column}",
            column=column,
            kind="in_set",
            params={"values": values},
        )

    @classmethod
    def range(cls, column: str, min_value: float, max_value: float) -> "Rule":
        return cls(
            name=f"range::{column}",
            column=column,
            kind="range",
            params={"min": min_value, "max": max_value},
        )

    @classmethod
    def regex(cls, column: str, pattern: str) -> "Rule":
        # validate at construction time
        re.compile(pattern)
        return cls(
            name=f"regex::{column}",
            column=column,
            kind="regex",
            params={"pattern": pattern},
        )


@dataclass
class RuleResult:
    rule: Rule
    passed: bool
    failed_count: int
    total_count: int

    @property
    def fail_rate(self) -> float:
        return 0.0 if self.total_count == 0 else self.failed_count / self.total_count


@dataclass
class DataQualityReport:
    results: list[RuleResult]

    @property
    def passed(self) -> bool:
        return all(r.passed for r in self.results)

    def summary(self) -> str:
        lines = ["Data Quality Report"]
        for r in self.results:
            mark = "PASS" if r.passed else "FAIL"
            lines.append(
                f"  [{mark}] {r.rule.name}  "
                f"failed={r.failed_count}/{r.total_count} "
                f"({r.fail_rate:.2%})"
            )
        return "\n".join(lines)


class DataQualityRunner:
    def __init__(self, rules: list[Rule]):
        self.rules = rules

    def run(self, df: DataFrame) -> DataQualityReport:
        total = df.count()
        results: list[RuleResult] = []
        for rule in self.rules:
            failed = self._evaluate(df, rule)
            results.append(
                RuleResult(rule=rule, passed=failed == 0, failed_count=failed, total_count=total)
            )
        return DataQualityReport(results=results)

    def _evaluate(self, df: DataFrame, rule: Rule) -> int:
        col = F.col(rule.column)
        if rule.kind == "not_null":
            return df.filter(col.isNull()).count()
        if rule.kind == "unique":
            dupes = df.groupBy(rule.column).count().filter(F.col("count") > 1)
            return dupes.count()
        if rule.kind == "in_set":
            return df.filter(~col.isin(rule.params["values"])).count()
        if rule.kind == "range":
            lo, hi = rule.params["min"], rule.params["max"]
            return df.filter((col < lo) | (col > hi)).count()
        if rule.kind == "regex":
            return df.filter(~col.rlike(rule.params["pattern"])).count()
        raise ValueError(f"Unknown rule kind: {rule.kind}")
