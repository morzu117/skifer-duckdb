# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Fixed
- Plan 51.9: `DuckDBCertificationStore.get_certification()` returns the promoted run's `run_id`, so the engine reads that run's checks (period completeness); without it every period was reported incomplete.

### Added
- Plan 51.15: `DuckDBConnector.engine_version()` returns the DuckDB version bound into an Atlas certificate.

### Changed
- Support DuckDB `>=1.5.6,<3` and exercise 1.5.6 and 2.0.1 across the CI Python matrix.
- Treat `op:round` as conditional: executed parity is retained for DECIMAL, while the two frozen
  DOUBLE cases pin DuckDB 2's binary-value result (`2.67`) against Spark's `2.68`.
- Plan 47.14: adopt the shared pipeline orchestration and connector conformance suite; DuckDB row fetching is bounded, releases consumed relations, accepts statements without results, statement IDs are no longer fabricated, and direct publication enforces the connector-only scope.
- The minimal connector now depends on `skifer-core[dialects]`; the governed semantic layer moves to the `semantic` extra and is imported only when requested.

### Fixed
- Consume every internal `execute()` result for DuckDB 2's connection API, and use
  `INSERT ... BY NAME` so append accepts a SELECT ending in a semicolon and trailing comment.
- Connector contract v1: `fetch_rows` now refuses duplicate result column names instead of silently dropping values.
- Connector conformance now rejects square-bracket quoted relation names as required by contract v1.
- Plan 46.4 review: pin DuckDB output types/column order and engine versions; describe numeric quantization and row-order limits; exercise certification with the core SQLite store.
- Plan 46.4 review: single-SELECT publications, exact append schemas by name, case-insensitive catalog with explicit missing-relation errors, caller-owned transactions and borrowed connections.

### Added
- Plan 49.11: optional DuckDB certified publication with atomic target and registry promotion, concurrent writer arbitration, crash recovery and quarantine snapshots.
- Plan 46.4: semantic_engine delegates to the core DuckDB semantic runtime; 23 two-way parity cases replay a frozen Spark DataFrame reference without Spark, plus portable example 26.
- Reference regeneration script, fixture provenance, installation/usage documentation and temporary source-based core installation in CI pending release 4.2.
- Plan 46.4: DuckDBConnector implements the core execution, catalog and publication contracts; native relations, transactional writes and core-owned compilation/capabilities.
- Repository skeleton: MIT license, package layout, CI, CODEOWNERS.
