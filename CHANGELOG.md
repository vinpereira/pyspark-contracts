# Changelog

All notable changes to this project are documented in this file.

## [0.13.2] - 2026-12-27

### Fixed
- **`validate()` and `split()` can be called on the class.** `MyContract.validate(df)` raised
  `TypeError: _ValidationMixin.validate() missing 1 required positional argument: 'df'`, while
  `to_dict()`, `describe()` and `empty_df()` already worked on the class. A `Contract` holds no
  state, so a class call now runs on a fresh instance and is the same as
  `MyContract().validate(df)`. Instance calls, `super().validate(df)` and explicit
  `Contract.validate(self, df)` calls behave as before. `ContractSchema`, which needs arguments
  to build, raises a `TypeError` that says to call the method on an instance.

## [0.13.1] - 2026-11-14

Hardening before v1.0.0, plus a fix for window functions in conditions.

### Fixed
- **A window function in a condition no longer fails validation.** A `@check` returning a
  condition like `F.count(F.lit(1)).over(Window.partitionBy("vin")) > 1`, or a
  `Field(condition=...)` with one, made `validate()` raise `AnalysisException` ("not allowed to
  use a window function inside an aggregate function"), since 0.10.0 for `Field(condition=...)`.
  Predicates are now projected as columns before they're counted and filtered; for plain
  predicates Spark's optimizer folds that back into the same plan, so cost is unchanged
  (checked with an interleaved benchmark against 0.13.0). `split()` was not affected.
- **`key` and `unique_together` type-check when written as the docs show.** They were annotated
  as tuples, so `key = ["vin"]` failed mypy/pyright in a typed project (the package ships
  `py.typed`). Now `Sequence[str]` and `Sequence[Sequence[str]]`. CI type-checks a contract
  written the documented way.

### Changed
- **Breaking: `Violation` takes keyword arguments only.** `Violation(kind=..., column=...)` works
  as before; positional construction (`Violation("null_violation", ...)`) now raises
  `TypeError`. This is what lets future fields be added without breaking anyone — positional
  construction already broke when `severity` (0.11.0) and `sample_keys` (0.12.0) were added.

### Docs
- New README section, **Compatibility and versioning**: supported Python and PySpark versions,
  what counts as public API under semantic versioning from 1.0.0 (exports, `ViolationKind` and
  `Severity` values, structured log fields, `to_dict()` keys, `split()`'s errors column), and what
  doesn't (underscore names, message wording, sample selection, number of Spark actions).
- How a DataFrame-returning `@check` counts failures: `failure_count` is the number of rows it
  returns, so return input rows, not aggregates — or use a window condition for rules about
  groups. The README example now does both.

## [0.13.0] - 2026-11-14

Cheaper checks, and the last changes before v1.0.0. Existing contracts keep working; read
**Changed** if you store `split()`'s `_violations` column or call Spark actions inside a
`@check`.

### Added
- **`@check` methods can return a condition.** A check may return a `Column` selecting the
  failing rows (what it would pass to `df.filter(...)`) instead of a DataFrame. It's evaluated in
  the same single scan as the field constraints, so a passing check costs no extra Spark action,
  and `split()` can reject rows with it. Checks that return a DataFrame (joins, windows,
  aggregations) work as before. Anything else raises `TypeError`. The benchmark contract goes
  from 6 Spark jobs to 4 on a passing validation.
- **`split()` evaluates condition checks.** Error-severity condition checks reject rows like
  field rules; DataFrame checks are still skipped, and the warning now names only those.
  `split()` takes the checks' parameters as `**kwargs`, routed like `validate()`'s.
- **`@check(..., max_failure_pct=...)`**, the same tolerance `Field` has, for both kinds of
  check. Shown by `describe()`.
- **`Violation` is exported** from `pyspark_contracts`.
- CI tests Python 3.13 with PySpark 4.1, the AWS Glue 6.0 runtime.

### Changed
- **Sample values come from one query.** When several rules fail, their `sample_values` and
  `sample_keys` are fetched together instead of one Spark action per rule; a rule failing on
  more than 10,000 rows keeps its own lookup, which stops as soon as it has five rows. The
  benchmark's failing case (5 rules on 4 rows of 1M) goes from 21 Spark jobs to 6, 0.62s to
  0.44s. Samples are still "up to five, in any order", but may differ from before.
- **`split()`'s `_violations` column gains a `check` field:** it's now
  `array<struct<kind, column, check, constraint>>`. **A table storing it with a fixed schema
  must accept the new nested field** (e.g. Iceberg with `mergeSchema`).
- `@check` methods are called once per validation that reaches the data stage, before the
  aggregation. A check that runs a Spark action inside its method now runs it even when fail-fast
  would stop before reporting that check.
- An unknown keyword argument to `validate()` raises `TypeError` whenever the data stage runs —
  including on an empty DataFrame or after an earlier fail-fast error, where a typo used to go
  unnoticed.

## [0.12.0] - 2026-11-04

Row-level outcomes: what a job needs to act on bad rows, not just detect them. Everything is
additive and off by default — a contract that uses none of it behaves exactly as in 0.11.1.

### Added
- **`split(df)`** returns `valid, rejected` (a `SplitResult`), so a job can quarantine bad rows
  and carry on with the rest. `rejected` has the original columns plus `_violations`, an
  `array<struct<kind, column, constraint>>` of every rule the row broke (`errors_column=`
  renames it). It's lazy — no Spark action, no logging — and uses the same predicates as
  `validate()`, so per-rule counts match. Only `error`-severity rules reject rows; `severity=
  "warn"` rules never do, and `max_failure_pct` is ignored (it needs a count of the whole
  DataFrame). `@check` methods aren't evaluated (a `UserWarning` names them) and
  `min_rows`/`max_rows` are ignored. A structural problem (missing, mistyped, or unexpected
  columns) raises `ContractViolationError`. With `PYSPARK_CONTRACTS_ENABLED=false` every row is
  valid. Also on `ContractSchema`.
- **`key = [...]`** on a contract names the columns that identify a row. Violations of row-level
  constraints then carry `Violation.sample_keys`, one `{column: value}` dict per entry of
  `sample_values`, so you can tell *which record* failed. Not set for `unique`,
  `unique_together`, `@check`, structural, or row-count violations, and never part of the log
  message or `summary()`.
- **`unique_together = [("a", "b")]`** asserts a composite key is unique. Like `unique`, a
  combination containing a null is never a duplicate. Reported as `duplicate_value` with
  `column` unset, `constraint="unique_together=(a, b)"`, and one dict per duplicated combination
  in `sample_values`. Always an error, evaluated after the field constraints, one extra Spark
  action per group.
- **`Field(column=...)`** gives an attribute the real DataFrame column it stands for, so a name
  that isn't a valid Python identifier (e.g. `accumulatedData.duration`) can be a class
  attribute. Reports, `to_dict()`, and `describe()` use the real name.
- **`Field(blank_is_null=True)`** makes `nullable=False` also reject empty and whitespace-only
  strings (tabs, newlines, and non-breaking spaces included), reported as a `null_violation`.
  Requires `nullable=False` and a `StringType`.
- `key`, `unique_together`, and `blank_is_null` round-trip through `to_dict()` and
  `ContractSchema`, and show in `describe()`. A `key` or `unique_together` that names an
  undeclared field is rejected when the class is created (`TypeError`; `ValueError` from
  `ContractSchema.from_dict`).

### Changed
- `Violation` has a new trailing `sample_keys` field; code constructing a `Violation` with
  positional arguments past `sample_values` must switch to keywords.
- The README's section on dotted column names uses `Field(column=...)` instead of building the
  contract with `type(...)`.

## [0.11.1] - 2026-10-24

### Fixed
- Column names containing dots (e.g. the flat `accumulatedData.duration` columns Glue's
  `relationalize` produces) no longer make validation fail with an `AnalysisException`.
  Spark read the dot as a nested field; the library now quotes every column it references.
  A `Field(condition=...)` lambda still receives the name as declared, so quote it in
  `F.col` if it has dots: ``F.col(f"`{f}`")``. Since a class attribute can't contain a dot,
  declare such a contract with `type("MyContract", (Contract,), {"a.b": Field(...)})` or
  reload it with `ContractSchema.from_dict` (see the README).
- `unique=True` on a column literally named `count` no longer fails with
  `AMBIGUOUS_REFERENCE`; the duplicate-count helper column has a name that can't collide.

### Changed
- The log message now ends with a summary of the violations, so a logger whose formatter
  prints only the message (the structured fields travel as `extra`, which many formatters
  drop) still shows what failed: `contract violation — job aborted: 2 violation(s) —
  null_violation vin (nullable): 3 rows; value_out_of_range odometerEnd (min_value=0): 42
  rows`. It lists the first 10 violations and never includes sample values. The structured
  fields are unchanged. **A query that matches the message exactly** (e.g. CloudWatch Logs
  Insights `filter message = "contract violation — job aborted"`) **must switch to `like`.**

### Added
- `ViolationReport.summary()`, the one-line text used in the log message.

## [0.11.0] - 2026-10-17

Last feature release before v1.0.0. With default settings, existing contracts behave as
before except for the two **Changed** items, and every violation in `to_dict()`/the JSON
log gains a `"severity"` key.

### Added
- **Severity and tolerance.** `Field(severity="warn")` and `@check(..., severity="warn")`
  make a rule's violations warnings: reported and logged, but `mode="hard"` doesn't raise
  for them (with only warnings it logs `WARNING` and returns the report).
  `Field(max_failure_pct=...)` turns a constraint failing on at most that percentage of
  rows into a warning instead of an error. Structural and `row_count_out_of_range`
  violations are always errors. New `Severity` enum, `Violation.severity`, and
  `ViolationReport.errors`/`.warnings`. Both settings round-trip through
  `to_dict()`/`ContractSchema` and show in `describe()`.
- **Strict contracts.** `strict = True` on a contract reports every DataFrame column it
  doesn't declare as a new `unexpected_column` violation. Schema-only (no Spark action),
  inherited by subclasses, round-trips through `to_dict()`/`ContractSchema`.
- `Contract.to_struct_type()` returns the `StructType` a contract declares (field
  `description` becomes the column `comment`), to use as a read schema;
  `Contract.empty_df(spark)` returns an empty DataFrame with it, for tests. Both are also
  on `ContractSchema`.

### Changed
- Type checks ignore the metadata of fields nested inside a `StructType` (including in
  arrays and maps). A struct read from a table with column comments no longer fails as a
  `type_mismatch` against a contract declaring the same fields. The `constraint` text for
  a `type_mismatch` whose type strings are identical is now
  `"nested nullability differs"`.
- In fail-fast mode (`lazy=False`, the default in `mode="hard"`), validation stops at the
  first error rather than the first violation, keeping any warnings found before it. With
  no warning-level rules this is the same as before.
- `Violation` has a new `severity` field right after `kind`; code constructing a
  `Violation` with positional arguments past `kind` must switch to keywords.
- `ContractViolationError`'s message reads `"<Contract> — N error(s), M warning(s) — job
  aborted"` when warnings are present (unchanged otherwise).

### Fixed
- In-page links in the README (e.g. to a section) resolve on the documentation site too.

## [0.10.0] - 2026-10-14

### Changed
- `validate()` checks the row count and every column constraint (`nullable`, ranges,
  lengths, `regex`, `allowed_values`, `condition`) in a single Spark action, instead of
  a `df.count()` plus one `filter().count()` per constraint. A passing validation's cost
  no longer grows with the number of column constraints: the benchmark contract goes
  from 16 actions to 3 (30 Spark jobs to 6), and from 0.73s to 0.29s on a cached
  1M-row DataFrame. `unique` (needs a `groupBy`) and each `@check` are still one action
  each, and a violation still costs one more to fetch its `sample_values`. Reports are
  unchanged: same violations, order, counts, and samples.
- In fail-fast mode, a `unique` field's `groupBy` no longer runs when an earlier
  constraint already failed.

### Added
- `benchmarks/benchmark_validate.py` reports the Spark jobs each scenario launches.

## [0.9.0] - 2026-10-12

Last breaking changes before the v1.0.0 API stability guarantee. If you query the
JSON log output (e.g. in CloudWatch Logs Insights) or match on `regex`, read the
**Changed** section before upgrading.

### Changed
- **Breaking:** `regex` must now match the entire value. It used to be passed
  to `rlike` as-is, which matches anywhere in the value, so `regex="[0-9]+"`
  accepted `"abc123def"` — despite the docs promising a full match. Patterns
  already written as `^...$` behave as before.
- **Breaking:** `expected_type`/`actual_type` on `missing_column`/`type_mismatch`
  violations are now Spark type strings (`"decimal(26,12)"`, `"array<string>"`,
  `"float"`) instead of class names (`"DecimalType"`, `"ArrayType"`,
  `"FloatType"`), so a mismatch in precision or element type is visible. When the
  two strings still come out identical (the types differ only in nested
  nullability or field metadata), `constraint` says so.
- **Breaking:** `check_failed` violations carry the `@check` method name in a new
  `check` field; `column` is now `None` for them. Log queries filtering
  `violations.column` to find a check should use `violations.check`.
- `Violation.kind` is now a `ViolationKind` (exported from `pyspark_contracts`), a
  `str` enum: comparing to the plain string (`v.kind == "null_violation"`) still
  works, and `to_dict()`/the JSON log emit the same strings as before.
  Constructing a `Violation` with an unknown `kind` now raises `ValueError`.

### Added
- `py.typed` marker, so mypy/pyright use the library's type hints.
- Package classifiers for Python 3.10–3.14.
- CI runs the test suite across PySpark 3.3–4.x and Python 3.10–3.14, plus a
  Spark Connect job.

### Fixed
- The test suite pins Spark's Python workers to the interpreter running pytest,
  so a different `python3` first on `PATH` no longer fails every Spark action
  with `PYTHON_VERSION_MISMATCH`.

## [0.8.2] - 2026-09-30

### Fixed
- `check_output()`/`check_input()` now reject an invalid `mode` with `ValueError` at
  decoration time, instead of only failing once the decorated function is first
  called.
- `ContractSchema.from_dict()` now raises a clear `ValueError` naming the offending
  field when an entry is missing `type_json` (e.g. a dict exported by a
  pre-0.7.0 `Contract.to_dict()`), instead of a raw `KeyError`.

## [0.8.1] - 2026-09-14

### Fixed
- `validate()` now rejects an invalid `mode` with `ValueError` instead of silently
  treating anything other than the literal string `"hard"` as soft mode — a typo
  (e.g. `mode="Hard"`) previously disabled the raise-on-violation behavior without
  any warning.
- `validate()` now rejects a `depth` that isn't a `ValidationDepth` with `TypeError`
  instead of silently skipping both the schema and data check stages, which
  previously produced an always-passing report without validating anything.

### Changed
- `Field.min_value`/`max_value` now have proper type hints (previously the only two
  untyped parameters on `Field`).
- `Field.has_quality_constraints()` is now private (`_has_quality_constraints()`) —
  it was never meant for external use, only for the library's own per-field
  constraint dispatch. Done now, ahead of the v1.0.0 API stability guarantee, while
  it's still a free (SemVer 0.x) change.

## [0.8.0] - 2026-09-07

### Added
- `unique` constraint on `Field` — fails when a column has duplicate non-null values.
  `sample_values` on the resulting `duplicate_value` violation are the duplicated values
  themselves (not full rows); `failure_count` counts every row belonging to a duplicate
  group. Costlier than other constraints (`groupBy`, not a plain `filter().count()`).
- `min_rows` / `max_rows` — dataset-level checks declared as plain class attributes on
  `Contract`, asserting something about the DataFrame as a whole rather than a single
  column. Checked right after the row count is known, so they apply under `DATA_ONLY` and
  `SCHEMA_AND_DATA` depth. Being plain data (not code), they round-trip through
  `to_dict()`/`ContractSchema` with no warning, unlike `@check`/`condition`.
- Both `unique` and `min_rows`/`max_rows` are reflected in `to_dict()` and `describe()`.

### Changed
- `Violation.column` is now `str | None` (was required `str`) to represent dataset-level
  violations that don't belong to any single column.

## [0.7.1] - 2026-09-06

### Fixed
- `Contract` subclasses now inherit fields and `@check` methods from their base `Contract`
  class. Previously, `ContractMeta` only scanned the class being defined, so
  `class Sub(Base): ...` silently dropped every `Field`/`@check` declared on `Base` — a
  subclass could only see its own directly-declared fields/checks. `Sub` can still override
  a base field or check by redeclaring it under the same name.

## [0.7.0] - 2026-09-06

### Added
- `ContractSchema.from_dict()` / `from_json()` — reload an exported schema and validate a
  DataFrame with it, without importing the original `Contract` subclass. Reconstructs types,
  nullability, and every quality constraint; warns (not silently) about `@check`/`condition`
  rules the original contract had that can't be re-run, since their logic was never part of
  the export.
- `to_dict()` field entries gain `"type_json"` alongside the existing human-readable `"type"`
  string, giving `ContractSchema` a PySpark-native, officially supported way to reconstruct
  the exact type (via `StructType.jsonValue()`/`fromJson()`, wrapping the single field so
  nested/composite types round-trip too — plain `DataType` has no generic `fromJson()`).

### Changed
- Internal refactor: `validate()` moved from `Contract` onto a shared `_ValidationMixin`, so
  `ContractSchema` reuses the identical validation pipeline instead of a second
  implementation. No observable behavior change for `Contract`.

## [0.6.0] - 2026-09-06

### Added
- `description` and `metadata` on `Field` — pure documentation, never affect validation.
- `Contract.to_dict()` / `Contract.to_json()` — export the full contract (types, nullability,
  every quality constraint, descriptions/metadata, and `@check` names/descriptions) as plain
  data. `condition` and `@check` logic itself is never serialized, only its description text.
- `Contract.describe()` — a human-readable, printable summary of a contract's fields and
  checks.

## [0.5.0] - 2026-09-05

### Added
- `ValidationDepth` enum and a `depth` parameter on `validate()`: `SCHEMA_ONLY` (column names
  and types only, zero Spark actions), `DATA_ONLY` (skip structural checks, run only data
  constraints), and `SCHEMA_AND_DATA` (default — today's behavior).
- `depth` is now included in `ViolationReport.to_dict()` and the structured log output,
  alongside `mode`.

### Changed
- The nullable check moved from the schema stage to the quality stage internally (no
  observable behavior change for the default `SCHEMA_AND_DATA` depth) — this is what lets
  `SCHEMA_ONLY` trigger zero Spark actions and `DATA_ONLY` still catch null violations.

## [0.4.0] - 2026-09-04

### Added
- `@check_output` decorator — validates a function's return value against a `Contract`
  after the function runs, then returns the value unchanged.
- `@check_input` decorator — validates a named parameter against a `Contract` before the
  function runs, using signature binding so the parameter is found whether the caller
  passed it positionally or by keyword. Stack multiple `@check_input` calls to validate
  more than one parameter.
- Both decorators fail fast with `TypeError` at decoration time — `check_input` if the
  named parameter doesn't exist on the function, either decorator if `contract_cls` isn't
  a `Contract` subclass — instead of failing on first call.

## [0.3.0] - 2026-09-03

### Added
- `@check` method decorator for arbitrary cross-column validation logic. The method
  receives the full DataFrame and returns the failing rows; extra parameters are supplied
  via `validate(df, **kwargs)` and routed to the checks that declare them.
- `condition` / `condition_description` on `Field` for simple two-column comparisons
  anchored to one field (e.g. `start_dt` must precede `end_dt`).
- Two new violation kinds: `check_failed` and `condition_failed`.

### Changed
- `@check` and `condition` are skipped entirely when the DataFrame has a `missing_column`
  or `type_mismatch` violation, since both can reference arbitrary columns and would
  otherwise risk crashing on a column that doesn't exist.

## [0.2.1] - 2026-09-01

### Fixed
- `validate()` now reports `row_count=None` (instead of `0`) when
  `PYSPARK_CONTRACTS_ENABLED=false` skips validation, so a skipped run is no
  longer indistinguishable from a genuinely empty DataFrame.

## [0.2.0] - 2026-08-31

### Added
- `lazy` parameter on `validate()` to control whether every violation is
  collected or validation stops at the first one found. Defaults to
  fail-fast in hard mode and collect-all in soft mode; either can be
  overridden explicitly.
- `failure_count` and `sample_values` (up to 5 offending values) on each
  `Violation`, alongside `column` and `constraint` — including
  `constraint="nullable"` on null violations.
- `PYSPARK_CONTRACTS_ENABLED=false` global toggle to skip all validation
  with no code changes, for environments where the schema is already
  trusted (e.g. a read right after a validated write).

## [0.1.0] - 2026-08-23

### Added
- `Contract` base class and `Field` descriptor.
- Type validation (`StringType`, `IntegerType`, `DoubleType`, `DecimalType`,
  `TimestampType`, etc.).
- Column-level constraints: `nullable`, `min_value`, `max_value`,
  `min_length`, `max_length`, `regex`, `allowed_values`.
- Hard mode (raises `ContractViolationError`) and soft mode (returns
  `ViolationReport`).
- Structured JSON logging compatible with CloudWatch Logs Insights,
  Datadog, and similar aggregators.
- No runtime dependencies beyond PySpark.
