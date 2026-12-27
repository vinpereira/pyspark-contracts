# Roadmap

What's planned for pyspark-contracts, and what's deliberately out of scope. Plans can change;
once something ships it moves from here to the [CHANGELOG](https://github.com/vinpereira/pyspark-contracts/blob/main/CHANGELOG.md).

## Now: 0.x

The library stays on 0.x until it has run in production pipelines for a while. Until then a
release may still break things, and the CHANGELOG calls out every break, so pin the version you
tested (for example `pyspark-contracts==0.13.2`) and read the CHANGELOG before upgrading.
Feature work continues on 0.x.

## Later: v1.0.0 — Stable API

v1.0.0 will commit to the public API — `Contract`, `Field`, `@check`, `@check_input`,
`@check_output`, `ValidationDepth`, `ContractSchema`, `ViolationReport`, `Violation`,
`SplitResult`, `ViolationKind`, `Severity`, `ContractViolationError`, and the JSON log format:
no breaking changes without a major version bump. What exactly is covered is in the README's
[Compatibility and versioning](https://github.com/vinpereira/pyspark-contracts/blob/main/README.md#compatibility-and-versioning)
section. There's no date for it: it ships once the library has run in production long enough
that freezing the API is a safe promise.

## Non-goals

- **Multi-backend support** (pandas, polars, Dask). pyspark-contracts is PySpark-only by design;
  [Pandera](https://pandera.readthedocs.io/) already covers several backends.
- **Statistical checks** (mean, standard deviation, distribution tests). These belong in data
  quality frameworks, not schema contracts.
- **Replacing AWS Glue Data Quality.** Glue DQ provides CloudWatch metrics, row-level outcomes,
  and Glue console integration that this library deliberately doesn't replicate. The two are
  complementary.
- **Schema inference from data.** Contracts are declarations, not inferences.
