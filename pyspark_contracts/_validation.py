import logging
import os
from collections.abc import Sequence

from pyspark.sql import DataFrame

from pyspark_contracts._class_call import callable_on_class
from pyspark_contracts._depth import ValidationDepth
from pyspark_contracts._logging import get_logger
from pyspark_contracts._report import (
    ContractViolationError,
    Severity,
    Violation,
    ViolationKind,
    ViolationReport,
)


def _has_errors(violations: list[Violation]) -> bool:
    return any(v.severity is Severity.ERROR for v in violations)


class _ValidationMixin:
    min_rows: int | None = None
    max_rows: int | None = None
    strict: bool = False
    # Declared as lists in a contract (key = ["vin"]); the metaclass normalizes them to tuples
    key: Sequence[str] = ()
    unique_together: Sequence[Sequence[str]] = ()

    def _report_name(self) -> str:
        return type(self).__name__

    @callable_on_class
    def validate(
        self,
        df: DataFrame,
        *,
        mode: str = "hard",
        lazy: bool | None = None,
        depth: ValidationDepth = ValidationDepth.SCHEMA_AND_DATA,
        logger: logging.Logger | None = None,
        **kwargs,
    ) -> ViolationReport:
        """Validates ``df`` against this contract's declared fields and checks.

        Runs, in order: structural checks (column presence/type), the dataset-level
        ``min_rows``/``max_rows`` check, per-field data constraints, and ``@check``
        methods — each stage gated by ``depth`` and, in fail-fast mode, by whether an
        earlier stage already found a violation.

        The row count, every per-field constraint except ``unique``, and every ``@check``
        that returns a condition are computed in a single Spark action. Each ``unique``
        field, ``unique_together`` group, and DataFrame-returning ``@check`` adds one more.
        Samples of the violations found come from one more query (a rule failing on over
        10,000 rows gets its own lookup instead).

        Args:
            df: The DataFrame to validate.
            mode: ``"hard"`` (default) logs at ``ERROR`` and raises
                ``ContractViolationError`` when any violation has ``ERROR``
                severity; if every violation is a warning it logs at ``WARNING`` and
                returns the report. ``"soft"`` logs at ``WARNING`` and returns the
                ``ViolationReport`` regardless of severity.
            lazy: Whether to collect every violation (``True``) or stop at the first
                error (``False``), across every stage — warnings found before it are
                kept. Defaults to ``None``,
                which resolves to fail-fast for ``mode="hard"`` and collect-all for
                ``mode="soft"``; pass explicitly to override either default.
            depth: Which stage(s) to run — see :class:`.ValidationDepth`. Defaults to
                ``ValidationDepth.SCHEMA_AND_DATA`` (everything).
            logger: A ``logging.Logger`` to emit the structured JSON log entry to.
                Defaults to this library's built-in logger (JSON to stdout).
            **kwargs: Forwarded to this contract's ``@check`` methods, routed by
                parameter name — a kwarg matching no ``@check``'s signature raises
                ``TypeError`` whenever the data stage runs, even on an empty DataFrame.

        Returns:
            The :class:`.ViolationReport`. In ``mode="hard"``, only returned when
            there were no violations — otherwise ``ContractViolationError`` is
            raised instead.

        Raises:
            ContractViolationError: In ``mode="hard"``, if any violation was found.
            ValueError: If ``mode`` isn't ``"hard"`` or ``"soft"``.
            TypeError: If ``depth`` isn't a :class:`.ValidationDepth`, or if a
                ``**kwargs`` entry doesn't match any ``@check``'s parameters.
        """
        if mode not in ("hard", "soft"):
            raise ValueError(f"validate() mode must be 'hard' or 'soft', got {mode!r}")
        if not isinstance(depth, ValidationDepth):
            raise TypeError(f"validate() depth must be a ValidationDepth, got {depth!r}")

        if os.environ.get("PYSPARK_CONTRACTS_ENABLED", "true").lower() == "false":
            return ViolationReport(self._report_name(), [], None, mode=mode, depth=depth)

        if lazy is None:
            lazy = mode != "hard"

        _logger = logger or get_logger()
        violations: list[Violation] = []
        row_count: int | None = None
        blocks_cross_column = False

        if depth in (ValidationDepth.SCHEMA_ONLY, ValidationDepth.SCHEMA_AND_DATA):
            violations = self._check_schema(df, lazy=lazy)
            blocks_cross_column = any(
                v.kind in (ViolationKind.MISSING_COLUMN, ViolationKind.TYPE_MISMATCH)
                for v in violations
            )

        # Fail-fast stops at the first *error*: stopping at a warning could hide a later
        # error and let mode="hard" pass a DataFrame it should reject.
        if depth in (ValidationDepth.DATA_ONLY, ValidationDepth.SCHEMA_AND_DATA) and (
            lazy or not _has_errors(violations)
        ):
            routed = self._route_check_kwargs(kwargs, "validate()")
            # Checks may reference any column, so a missing/mistyped one skips them all
            checks = [] if blocks_cross_column else self._resolve_checks(df, routed)
            condition_rules = [c.rule for c in checks if c.rule is not None]
            rules = self._row_rules(
                skip_columns={v.column for v in violations},
                blocks_cross_column=blocks_cross_column,
            )
            # One Spark action for the row count, every row-level constraint, and every
            # condition check at once
            row_count, fail_counts = self._count_rows_and_failures(df, rules + condition_rules)
            condition_counts = {
                rule.check: count for rule, count in zip(condition_rules, fail_counts[len(rules) :])
            }
            fail_counts = fail_counts[: len(rules)]
            violations += self._check_dataset(row_count, lazy=lazy)
            # Samples of the predicate-based violations are fetched together at the end
            pending: list = []
            if row_count > 0 and (lazy or not _has_errors(violations)):
                violations += self._check_quality(
                    df, row_count, rules, fail_counts, pending, lazy=lazy
                )
            if row_count > 0 and not blocks_cross_column and (lazy or not _has_errors(violations)):
                violations += self._check_custom(
                    df, row_count, checks, condition_counts, pending, lazy=lazy
                )
            self._fill_samples(df, pending)

        report = ViolationReport(self._report_name(), violations, row_count, mode=mode, depth=depth)

        if violations:
            log_data = {
                "contract": report.contract_name,
                "mode": mode,
                "depth": depth.value,
                "violations": report.to_dict()["violations"],
                "row_count": row_count,
            }
            if mode == "hard" and report.errors:
                _logger.error(
                    f"contract violation — job aborted: {report.summary()}", extra=log_data
                )
                raise ContractViolationError(report)
            else:
                _logger.warning(
                    f"contract violation — continuing: {report.summary()}", extra=log_data
                )

        return report
