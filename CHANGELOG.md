# Changelog

All notable changes to **LakeLogic** are documented here.

Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---
## [2.21.0] — 2026-12-28

### Added

- **lint**: Recommend soft delete when a full snapshot would remove missing records for good (DEL-002)

### Documentation

- Update changelog for v2.20.0

### Fixed

- **spark**: The spark install includes the Excel and XML readers, as the polars and duckdb installs do
## [2.20.0] — 2026-12-28

### Added

- **contracts**: Business goals on a domain and metric ids (Open Lakehouse Contract 0.44)

### Documentation

- **examples**: LakeRide notebooks and contracts for marketplace, payments, operations, marketing and mesh products
- Update changelog for v2.19.0

### Fixed

- **json**: A JSON column is typed from the whole file, so a value or column that first appears late is no longer refused, rounded or dropped
- **merge**: Soft delete columns keep the contract's types on every engine, are not reported as missing, and full snapshots without a source block now remove records
- **ontology**: A ratio, average or distinct count is no longer exported as a metric that adds up
## [2.19.0] — 2026-12-26

### Added

- **contracts**: A setting that would be ignored stops the run and names the fix; an unknown key gives one warning, kept in the run log (LAKELOGIC_ON_CONTRACT_MISTAKE = fail, warn or strict)

### Documentation

- Update changelog for v2.18.0

### Fixed

- **cli**: Lakelogic-driver, lakelogic assert and run_pipeline.py exit with an error when a run fails or nothing ran
- **duckdb**: A failing derive stops the run, and SQLite, PostgreSQL and MySQL sources have a fallback when an extension is blocked
- **incremental**: One rule for what is new on every engine, so repeat, late and reprocessed loads neither lose nor double rows
- **masking**: An unknown masking value, or encrypt with no key, stops the run instead of writing plain text
- **rules**: A dataset rule that returns false now fails, a number with no limit fails, and row count limits include their ends
- **slo**: Row count service levels are measured, so new breaches can appear, and durations can be written in words
- **spark**: Split takes its delimiter literally
## [2.18.0] — 2026-12-24

### Added

- **catalogue**: A data catalogue generated from the contracts

### Documentation

- Update changelog for v2.17.1

### Fixed

- **bronze**: Raw Bronze keeps every value as text, nested values as JSON, and a value of the wrong type
- **reprocess**: Spark re-reads the whole window, tables follow other domains, and BigQuery and Snowflake carry requests out

### Styling

- Format with ruff
## [2.17.1] — 2026-12-23

### Documentation

- Update changelog for v2.17.0

### Fixed

- **reprocess**: No record loss on Spark; late members and counts read through Spark
## [2.17.0] — 2026-12-23

### Added

- **reprocess**: Reprocess request files, targeted reprocess and late dimension members

### Documentation

- Update changelog for v2.16.0
## [2.16.0] — 2026-12-21

### Added

- **engines**: Allow DuckDB 2; Spark list positions, DATEDIFF units and MONTHS_BETWEEN give Spark's answer

### Documentation

- Update changelog for v2.15.0
## [2.15.0] — 2026-12-21

### Added

- **engines**: Run on Polars 2.2 and DuckDB 2; fix SCD2 keys, merges and parallel document reading

### Documentation

- Update changelog for v2.14.5
## [2.14.5] — 2026-12-17

### Documentation

- Update changelog for v2.14.4

### Fixed

- Local blueprint runs (JSON Lines read as JSON, unknown dates and decimals left empty, empty first load creates its table, wider local columns accepted, logs and checkpoints kept local)
## [2.14.4] — 2026-12-17

### Documentation

- Update changelog for v2.14.3

### Fixed

- **generator**: Temperature and percent columns get plausible ranges
## [2.14.3] — 2026-12-16

### Documentation

- Update changelog for v2.14.2

### Fixed

- **local**: Service levels and quarantine work in a local blueprint run
## [2.14.2] — 2026-12-16

### Documentation

- Update changelog for v2.14.1

### Fixed

- **quality**: Bronze keeps every update, so its primary key implies no uniqueness check
## [2.14.1] — 2026-12-16

### Documentation

- Update changelog for v2.14.0

### Fixed

- **incremental**: A file time of 0 is not a watermark
- **local**: A whole blueprint runs on polars locally
## [2.14.0] — 2026-12-15

### Added

- **slo**: The source system is checked against its own retention period on a full raw load

### Documentation

- Update changelog for v2.13.0

### Fixed

- **sources**: A database table named with its schema is read
## [2.13.0] — 2026-12-15

### Added

- **sources**: PostgreSQL and SQL Server sources, with Azure SQL and a pasted server certificate

### Documentation

- Update changelog for v2.12.0

### Fixed

- **extraction**: Every date read from a document follows the contract's date order, line items included
## [2.12.0] — 2026-12-13

### Added

- Record matching, shared definitions, quality standards, Denodo and Cloud SQL sources, and document extraction checks

### Documentation

- Update changelog for v2.11.3
- Update changelog for v2.11.3
## [2.11.3] — 2026-12-11

### Documentation

- Update changelog for v2.11.2

### Fixed

- **bigquery**: Rename and cast run before the schema as on polars; RADIANS, DEGREES and sorted collect_set translate
- **processor**: A local file stream checkpoint needs no fsspec
- **run_log**: Read the incremental watermark back from a Snowflake run log
## [2.11.2] — 2026-12-10

### Documentation

- Update changelog for v2.11.1

### Fixed

- **bigquery**: A derive of an existing column replaces it; TIMESTAMP_TRUNC casts text; lateral view drops the repeated alias
- **core**: Re-runs do not reload files (file stream checkpoint, table targets); Spark SCD2 null change date; dedup guard on partitioned and first merges
- **duckdb,polars**: Spark SQL in rules, derives and filters translates; table links register; cast step parses Spark booleans and datetimes
- **snowflake**: SCD2 written in place; DATE_TRUNC on text, lateral column paths, MAX/MIN and CONCAT_WS over arrays translate
- **types**: Decimal precision and scale kept through schema alignment
## [2.11.1] — 2026-12-10

### Added

- **snowflake**: Translate contract SQL from Spark to Snowflake; a derive of an existing column replaces it

### Documentation

- Update changelog for v2.11.0

### Fixed

- **duckdb**: UNIX_TIMESTAMP of a timestamp column returns whole epoch seconds instead of a binder error
- **processor**: Jsonl landing files read as ndjson, not CSV; partition folders listed once per run
## [2.11.0] — 2026-12-10

### Added

- **bigquery**: Translate rule and transform SQL to BigQuery; SLO checks and validate read the system run log

### Documentation

- Update changelog for v2.10.2

### Fixed

- **engines**: A SQL step's computed column wins over a same-named input column on every engine
- **spark**: Fixed-width files record their path with _metadata.file_path

### Performance

- **generator**: Load contracts with libyaml's C loader; accept OLC metrics as a known contract key

### Testing

- **spark**: One shared Delta + Iceberg session so Spark tests pass in any order
## [2.10.2] — 2026-12-08

### Documentation

- Update changelog for v2.10.1

### Fixed

- **registry**: Manifests accept every key OLC's registry allows (quality_coverage, active_gates, relationships, story)
## [2.10.1] — 2026-12-08

### Documentation

- Update changelog for v2.10.0

### Fixed

- **processor**: Partitioned scans strip every trailing glob, match format extensions (.jsonl, .txt, images), and warn when landed files match no pattern
## [2.10.0] — 2026-12-07

### Added

- **telemetry**: Replay missing run telemetry by run id; cloud env names and stream fixes

### Documentation

- Update changelog for v2.9.4
## [2.9.4] — 2026-12-05

### Documentation

- Update changelog for v2.9.3
## [2.9.3] — 2026-12-04

### Documentation

- Update changelog for v2.9.2

### Fixed

- **spark**: An SCD2 re-run keeps one unknown member, under its '-1' key
## [2.9.2] — 2026-12-03

### Documentation

- Update changelog for v2.9.1

### Fixed

- **duckdb**: Spark SQL a contract runs on Databricks also runs on DuckDB
- **polars**: CAST(x AS DATE) reads the date of a timestamp-like value
## [2.9.1] — 2026-12-01

### Fixed

- Reset_layers clears a stream's default checkpoint, not only an explicit options.checkpoint
- A full load of a partitioned landing source reads every partition instead of the last 30 days
## [2.9.0] — 2026-11-30

### Added

- Write contract table and column descriptions onto Delta tables on every create and write path

### Documentation

- Update changelog for v2.8.2
## [2.8.2] — 2026-11-29

### Documentation

- Update changelog for v2.8.1

### Fixed

- Lenient Spark date parsing on DuckDB/Polars, OCR-readable fallback font for image documents, typed Spark run-log rows
## [2.8.1] — 2026-11-29

### Documentation

- Update changelog for v2.8.0

### Fixed

- **spark**: Iceberg on Dataproc and Glue: deterministic merge dedup, append on first write, typed NULL lineage, SLO log follows the run-log format
## [2.8.0] — 2026-11-28

### Added

- **dedup**: Superseded: keep writes the rows deduplication drops to superseded_{table}, with rank, winner and time

### Build

- Open-lakehouse-contract 0.37 (superseded); lock refresh and ruff format

### Documentation

- Update changelog for v2.7.0

### Fixed

- **merge**: Cache the merge source instead of localCheckpoint - Fabric dynamic allocation lost checkpoint blocks
- **pipeline**: Fail runs that quarantine all or most rows; reset clears the stream checkpoints it makes stale
## [2.7.0] — 2026-11-27

### Added

- **metrics**: Read structured OLC metrics and validate them with column types, key and references
- **streaming**: Parallel stream sinks per topic (source.options.workers, one checkpoint per worker)
- Conditional SQL rules in generated test data; source_system block on system manifests

### Build

- **iceberg**: Lakelogic[iceberg] install extra; error messages name it and merge/SCD2 need pandas
- Open-lakehouse-contract 0.36.1 (kafka workers declared)
- Open-lakehouse-contract 0.36 (structured metrics, source_system, downstream feeds)

### Documentation

- Update changelog for v2.6.3
## [2.6.3] — 2026-11-25

### CI/CD

- **notebooks**: Pin Java 17 for Spark; 08h reads Delta history as a list

### Documentation

- Update changelog for v2.6.2

### Fixed

- **ci**: Ruff clean; local targets check disk not fsspec; migrate declares ruamel.yaml; CI installs the extras the suite tests
- **core**: Non-Spark scd1 merge keeps surrogate key and unknown member; spark_type_name works without pyspark

### Styling

- **core**: Lint fixes; reword comment the PII scanner read as a card number
## [2.6.2] — 2026-11-24

### Added

- **agents**: Standing rules tell AI agents when to use LakeLogic

### Documentation

- Update changelog for v2.6.1

### Fixed

- **generator**: Broken rows break two-column rules too
## [2.6.1] — 2026-11-22

### Build

- **deps**: Refresh uv.lock

### Documentation

- Update changelog for v2.6.0

### Fixed

- **deps**: Pytz is a core dependency, as DuckDB is
- **deps**: Engines extra requires pytz too
- **deps**: Duckdb and all extras require pytz
- **synthetic-documents**: Generated values match each field's pattern
## [2.6.0] — 2026-11-20

### Added

- ODCS customProperties as the spec's list, one database connection per thread

### Documentation

- Update changelog for v2.5.1
## [2.5.1] — 2026-11-19

### CI/CD

- Create a GitHub Release after each PyPI publish

### Documentation

- Update changelog for v2.5.0

### Fixed

- Write-safety fixes from type-matrix and adversarial testing
## [2.5.0] — 2026-11-19

### Added

- Open-lakehouse-contract 0.35; business map, ontology and schema API updates
- Format: database - native writer for Postgres, MySQL, SQL Server, DuckDB, SQLite
- Merge inside the warehouse on Snowflake and BigQuery

### Build

- Lock open-lakehouse-contract 0.35.0

### Documentation

- **agent-guide**: Snowflake and BigQuery write in place, including merge
- Update changelog for v2.4.0

### Fixed

- Run_source(df), batch flag carry-over, run-log status, write_run_log return, final run summary, plainer reasons
## [2.4.0] — 2026-11-18

### Added

- On_dataset_failure: quarantine sets a failed batch aside and carries on

### Documentation

- Update changelog for v2.3.2
## [2.3.2] — 2026-11-18

### Build

- Require Python >=3.11.5 so the lock resolves a patched soupsieve

### Documentation

- Update changelog for v2.3.1
## [2.3.1] — 2026-11-18

### Documentation

- Update changelog for v2.3.0

### Fixed

- SCD2 typed intervals and version order; registry docs; one-line dataset-rule failure
## [2.3.0] — 2026-11-18

### Added

- Lakelogic agent-guide; quarantine + run log to a database; masked quarantine

### Documentation

- Update changelog for v2.2.0
## [2.2.0] — 2026-11-18

### Documentation

- Update changelog for v2.1.0

### Deps

- Open-lakehouse-contract >=0.32.0,<0.33.0 (typed dlt REST options)
## [2.1.0] — 2026-11-16

### Added

- **ontology**: Shared-key concepts, calendar exclusion, ontology CLI (SVG + Turtle), registry accepts concepts and storage_mode
- **quarantine**: Write _lakelogic_error_text, the rejection reasons as plain text

### Documentation

- Update changelog for v2.0.0
## [2.0.0] — 2026-11-05

### Build

- Require Python 3.11 (**BREAKING**)

### Documentation

- Update changelog for v1.90.0

### Fixed

- **deps**: Pillow 13 for the document extras on Python 3.11+; dnspython 2.9.2 in the lock
## [1.90.0] — 2026-11-05

### Added

- **extraction**: Azure OpenAI, Gemini and Bedrock read documents on every engine; unknown model cost is null, not 0

### Documentation

- **examples**: Streaming benchmark notebook update
- **examples**: Describe every function in the streaming benchmark notebook
- **examples**: Streaming benchmark notebook (Kafka to Delta on Polars, DuckDB and Spark) in Learn by Doing
- Update changelog for v1.89.0
## [1.89.0] — 2026-11-02

### Added

- **streaming**: Kafka consumer on confluent-kafka (librdkafka), kafka-python fallback

### Documentation

- Update changelog for v1.88.4

### Fixed

- **streaming**: A failed quarantine write stops the batch; path quarantine beside Iceberg is Delta
## [1.88.4] — 2026-11-02

### Documentation

- Update changelog for v1.88.3

### Fixed

- Quarantined rows write to CSV; regex repeats draw every character
## [1.88.3] — 2026-11-02

### Documentation

- Update changelog for v1.88.2

### Fixed

- **snowflake**: Incremental table sources read only new rows; merges skip unchanged rows
## [1.88.2] — 2026-11-02

### Documentation

- Update changelog for v1.88.1

### Performance

- **snowflake**: Fewer statements per contract
## [1.88.1] — 2026-11-02

### Documentation

- Update changelog for v1.88.0

### Fixed

- **snowflake**: Read backtick-quoted table names in links and sources
- **snowflake**: Run a contract whose source is a frame

### Performance

- **snowflake**: Widen log tables once per process; write results in place by strategy
## [1.88.0] — 2026-11-01

### Added

- **documents**: OCR with rapidocr 3 on ONNX Runtime
- **markers**: Carry the _synthetic marker through every layer

### Build

- Project URLs and a smaller sdist

### Documentation

- Update changelog for v1.87.0

### Fixed

- **pipeline**: Report the Java cause of a Spark failure
- **profile**: Snowflake sampling uses SAMPLE BERNOULLI (p) without PERCENT
- **scd2**: Create SCD2 tables with the surrogate key, version and change-reason columns
- **streaming**: Write Spark checkpoints to OneLake, not Fabric's /lakehouse/default mount
## [1.87.0] — 2026-10-31

### Added

- **core**: Read and profile sample files; safe unzip; document numbers
- **landing**: Archive landing files per table and outcome; on_error moves unreadable files

### Build

- **deps**: Open-lakehouse-contract 0.31 (post_ingestion.on_error)
- **dev**: Lock pyiceberg 0.11.1 for the Iceberg tests

### CI/CD

- **publish**: Use PyPI Trusted Publishing instead of a stored token

### Documentation

- Update changelog for v1.86.0
## [1.86.0] — 2026-10-29

### Added

- Profile --contract on Spark, Fabric and Snowflake; business map; FK-aware test data

### Documentation

- Update changelog for v1.85.1
## [1.85.1] — 2026-10-28

### Documentation

- Update changelog for v1.85.0

### Fixed

- **docs**: README links and diagram work on PyPI; no author email in package metadata
## [1.85.0] — 2026-10-28

### Added

- **stream**: File, Kinesis and Pub/Sub stream sources

### Documentation

- Link to the OLC and MCP docs sites, not their repos
- Serve on docs.lakelogic.io; links point at the new docs addresses
- Lowercase host in site_url so sitemap matches the Search Console property
- Google Search Console verification file
- Update changelog for v1.84.0
## [1.84.0] — 2026-10-24

### Added

- DuckLake scd2 keeps history and merge applies deletes; lakelogic[local] extra; OLC 0.28 accepted; new PyPI description

### Documentation

- Links and contact addresses point at lakelogic.io
- Desktop text 18px (one point above the original 17px)
- Text 5% above default (was 10%)
- DuckLake, profiling page, field constraints, CLI table, extras fixes, 10% larger text
- Update changelog for v1.83.0
## [1.83.0] — 2026-10-24

### Added

- **materialization**: Delete detection for full-snapshot sources, and SFTP fixes

### Documentation

- Light and dark README banners
- Document provider guide and a profile-then-test Colab notebook
- Update changelog for v1.82.0

### Fixed

- **engines**: Run field-level accepted_values, min/max and max_length
## [1.82.0] — 2026-10-23

### Added

- **documents**: Offline `document` provider reads any document into typed fields

### Documentation

- Update changelog for v1.81.0

### Fixed

- **documents**: Tolerate OCR label misreads and cut captures back to their line
## [1.81.0] — 2026-10-23

### Added

- **documents**: Read text from PDFs, scans, images, Word, PowerPoint and Excel

### Build

- **deps**: Documents extra, DuckDB below 2, OLC 0.27, patched unstructured

### Documentation

- Update changelog for v1.80.3

### Fixed

- **ingest**: Append to cloud files and accept batch sizes written as text
- **scd2**: Write effective dates as timestamps, including the open-ended 9999-12-31

### Testing

- **code-review**: Simulate a missing instructor package instead of relying on it being absent
## [1.80.3] — 2026-10-21

### Documentation

- Update changelog for v1.80.2

### Fixed

- **tests**: Refactor plan function for clarity in version checks
## [1.80.2] — 2026-10-21

### Documentation

- Update changelog for v1.80.1

### Fixed

- **polars**: Normalize SQL in row rules to handle CURRENT_DATE and CURRENT_TIMESTAMP
## [1.80.1] — 2026-10-21

### Documentation

- Update changelog for v1.80.0

### Fixed

- **generator**: Valid rows honour allowed values over foreign-key pools; quoted column names in rules
- **profiling**: A number stored as text is a measurement, not an allowed-values list; key detection
## [1.80.0] — 2026-10-20

### Added

- **bigquery**: Run log and SLO checks on BigQuery; engine fixes from a live GCP run
- Lakelogic check (#570), per-rule results, local table root, retention by contract

### Documentation

- Update changelog for v1.79.8
## [1.79.8] — 2026-10-19

### Documentation

- Update changelog for v1.79.7

### Fixed

- **examples**: RideFlow Colab notebooks run standalone
## [1.79.7] — 2026-10-18

### Documentation

- Update changelog for v1.79.6

### Fixed

- **run_log**: Bind Snowflake run-log inserts in the connection's paramstyle
## [1.79.6] — 2026-10-18

### Documentation

- Update changelog for v1.79.5

### Fixed

- **snowflake**: Replace {dataset}/{source} in dataset rules
## [1.79.5] — 2026-10-18

### Documentation

- Update changelog for v1.79.4

### Fixed

- **snowflake**: Carry the engine's _lakelogic_* columns through the schema step
## [1.79.4] — 2026-10-18

### Documentation

- Update changelog for v1.79.3

### Fixed

- **snowflake**: Fold plain lowercase identifiers to Snowflake's UPPER case
## [1.79.3] — 2026-10-18

### Documentation

- AI assistants (MCP) page for lakelogic-mcp
- Update changelog for v1.79.2

### Fixed

- **spark**: Extract PDFs/images from remote paths (abfss://, s3://) via Spark binaryFile
## [1.79.2] — 2026-10-14

### Added

- **profile**: Key discovery in profiling findings

### Documentation

- Update changelog for v1.79.1

### Fixed

- **release**: 1.79.1 shipped unfinished profiling work; stage only what ruff changed
## [1.79.1] — 2026-10-14

### Documentation

- Update changelog for v1.79.0

### Fixed

- **materialization**: SCD2 engine-managed columns are never retyped; strict refuses every automatic schema change
- **release**: Rebase only when origin/main is ahead, so an up-to-date main releases with other work in progress in the tree
- **release**: No false pass on an interrupted test run, no force-push, batch files always CRLF
## [1.79.0] — 2026-10-14

### Added

- **materialization**: The table follows its contract - declared columns are added before a MERGE, widening types change in place, other type changes stop with SchemaChangeNeedsMigration and lakelogic migrate rewrites the table
- **profile**: Findings, sampling and path selection in Core - assess_table, assess_files and assess_tables return confirmed issues, potential issues and control gaps; samples are rows or a percentage, newest first or at random; paths select every table under a folder or catalog.schema; lakelogic profile --findings / --sample-rows / --sample-percent
## [1.78.0] — 2026-10-14

### Added

- **materialization**: Iceberg is a catalog format; a write never overwrites data it could not merge or append
- Lint rule catalogue, one YAML 1.2 contract loader (on: is a key, not true), Spark row counts retry instead of passing silently

### Documentation

- Update changelog for v1.77.1

### Testing

- Iceberg needs a catalog, cloud targets ask the storage, a refused format change leaves the table intact
## [1.77.1] — 2026-10-14

### Documentation

- Update changelog for v1.77.0

### Fixed

- **deps**: Unstructured>=0.24.0 on Python 3.11+ (SSRF in URL-based partitioning)
- **materialization**: Merges stay native on Databricks; a format change cannot overwrite a table

### Testing

- Cloud-path existence and the table-format guard
## [1.77.0] — 2026-10-14

### Added

- One answer on Polars, DuckDB and Spark for every OLC conformance case

### Build

- **release**: Run OLC conformance in the release; Spark is opt-in with --with-spark

### Documentation

- Update changelog for v1.76.0

### Testing

- Run the Windows Spark and DuckDB pipeline tests that were always skipped; cover the cross-engine fixes
## [1.76.0] — 2026-10-13

### Added

- **registry**: Add table_root function for layer-specific table paths; update runner and tests
## [1.75.0] — 2026-10-13

### Added

- Deprecate natural_key in favor of primary_key; update related documentation and tests
## [1.74.0] — 2026-10-10

### Added

- **profile**: Lakelogic profile, data-quality profiling with SQL pushdown, file metadata and sampled landing files; token-based PII column names shared with the inferrer
## [1.73.0] — 2026-10-09

### Added

- Add dlt_sink for writing data to various destinations
## [1.72.0] — 2026-10-08

### Added

- **migrate-options**: Implement migration of contracts to OLC 0.21 typed source options
## [1.70.0] — 2026-10-04

### Added

- Record failed dataset rules in results instead of just logging errors
## [1.69.0] — 2026-10-04

### Documentation

- Update changelog for v1.68.0

### Fixed

- Improve formatting of warning message and HTML style for better readability
## [1.68.0] — 2026-10-03

### Added

- **generator**: Enhance licence number realism and add vehicle class handling; introduce future and issue date logic

### Fixed

- **dedup**: Never collapse blank keys; quarantine them by default (blank_keys)
## [1.67.0] — 2026-10-01

### Added

- Add support for declared temporal types in SCD2 dimensions and enhance DAG visualization

### Documentation

- Update changelog for v1.66.3
## [1.66.3] — 2026-09-28

### Documentation

- Update changelog for v1.66.2

### Fixed

- Update open-lakehouse-contract dependency version to ensure compatibility
## [1.66.2] — 2026-09-21

### Documentation

- Update changelog for v1.66.1

### Fixed

- **dependencies**: Adjust open-lakehouse-contract version constraint to maintain compatibility with lakelogic-saas

### Testing

- **spark**: Share one Delta-enabled session on loopback; stop tearing it down
## [1.66.1] — 2026-09-21

### Documentation

- Update changelog for v1.66.0

### Fixed

- **materialization**: Keep the scd1 unknown member's key so it is injected once
## [1.66.0] — 2026-09-19

### Added

- Update version to 1.65.1.dev2 and enhance DataGenerator with monetary column handling and frame empty checks
## [1.65.0] — 2026-09-15

### Added

- Enhance ODCS support with data product handling and validation
## [1.64.0] — 2026-09-14

### Added

- Add SQL rule constraints tests for generated rows validation
## [1.63.0] — 2026-09-14

### Added

- Implement privacy-action execution evidence and update GDPR reporting mechanism
- Enhance city data handling and document generation
## [1.62.0] — 2026-09-12

### Added

- Add country_for_city function to map city codes to ISO country codes and enhance test coverage

### Changed

- Simplify list comprehensions and improve code readability in processor and test files
## [1.61.0] — 2026-09-11

### Added

- Enhance row count anomaly detection with new baseline methods and critical ratio handling
## [1.60.0] — 2026-09-11

### Added

- Normalize timestamp columns to prevent type mixing in SCD2 merges
## [1.59.0] — 2026-09-11

### Added

- Enhance error handling for rule failures and implement deferred column evaluation in SCD2 materializer
## [1.58.0] — 2026-09-10

### Added

- Update deletion vector handling and improve compatibility with deltalake and polars
## [1.57.0] — 2026-09-10

### Added

- **Snowflake**: Implement Snowflake backend for run log and SLO checks with connection handling and table management
## [1.56.0] — 2026-09-08

### Added

- **DataProcessor**: Enhance JSON parsing to determine multiLine property from contract and add majority quarantine status
## [1.55.0] — 2026-09-08

### Added

- Update version to 1.54.0 and enhance run log reporting for quality and schedule metrics
## [1.53.0] — 2026-09-08

### Added

- **DataProcessor**: Add contract_path to handle source path translation
## [1.52.1] — 2026-09-07

### Changed

- **SLOValidator**: Remove redundant storage variable assignments
## [1.52.0] — 2026-09-06

### Added

- **run-log**: Enhance payload structure for backward compatibility and clarity in contract identification
## [1.51.0] — 2026-09-06

### Added

- **anomaly-detection**: Implement row count anomaly detection and configuration
- **run-log**: Record a traceback and version with every failure
- **telemetry**: Send the traceback and version to the platform

### Changed

- **logs**: Halve the run-complete line so it fits one row
- **registry**: Storage_mode names the addressing scheme, not a vendor

### Documentation

- Update changelog for v1.50.0

### Fixed

- **float-precision**: Unify float type across engines to 32-bit for consistency
- **models**: Stop warning about the ownership block the loader injects
- **runner**: Page the contract's own owner, not just the domain's
## [1.50.0] — 2026-09-05

### Added

- **logs**: Name the dataset in the "Run complete" line

### Documentation

- Update changelog for v1.49.0

### Fixed

- **ci**: Run the example notebooks against this checkout, not PyPI
- **logs**: Prefer the table name over a prose title in the run log
- **materialization**: Accept OLC SecondaryTarget models, not just dicts
## [1.49.0] — 2026-09-04

### Added

- **observatory**: Send rule attribution by default; never send source rows

### Documentation

- Update changelog for v1.48.0

### Fixed

- **ci**: Green Core Tests — version-aware Delta probe + bigquery extra
- **observatory**: Send attribution in metadata, not quarantined_rows
- **run_log**: Improve readability of dataset rules extraction in write_run_log function
- **yaml**: Contain the contract loader's resolver edit to the loader
## [1.48.0] — 2026-09-02

### Added

- Implement split_sql_statements function to handle semicolons in DDL scripts correctly

### Documentation

- Update changelog for v1.47.0

### Fixed

- **deps**: Declare SQLAlchemy, which every database source already required
## [1.47.0] — 2026-09-02

### Added

- **ingestion**: Native CDC, declarative SFTP, and SQL transformations
- **sftp**: Deliver to an SFTP target from the contract
- **warehouse**: Keep Snowflake/BigQuery results in the warehouse

### CI/CD

- **notebooks**: Execute every example notebook on a clean Linux runner

### Documentation

- Governed data product blueprint catalogue — plan and first example
- Update changelog for v1.46.0

### Fixed

- **delta**: Route Delta reads around polars' broken bridge
- **engines**: Honour json_extract, nested types and rename on every engine
- **examples**: Repair the notebook gallery and guard it against API drift
- **release**: Pin release.bat to its own repo
- **sftp**: Declare asyncssh, and implement the incremental extraction it claimed

### Testing

- Enhance Delta read tests and improve FakeSelectableDataFrame to support dtypes
## [1.46.0] — 2026-08-29

### Added

- **processor**: Emit partition-presence telemetry

### CI/CD

- Fix PR gate — ruff E501 wraps, pandas in dev deps, changelog push rebase

### Fixed

- _safe_partition_value must replace both / and \ on every OS
## [1.45.0] — 2026-08-23

### Added

- Enhance SLOFreshnessConfig and deduplication logic

### Documentation

- Update changelog for v1.44.0

### Fixed

- **docs**: Update banner image reference in README and index files
- **styles**: Add bottom margin to flex container for improved spacing
## [1.43.0] — 2026-08-13

### Added

- **scaffold**: Dbt target — Snowflake-first dbt project compiled from contracts
- **scaffold**: Platform target flavors — fabric/databricks notebooks + asset bundle
- **scaffold**: Lakelogic scaffold — contracts in, a runnable medallion project out
## [1.42.0] — 2026-08-11

### Added

- **generator**: Reproducible timestamps + opt-in per-entity seeding in generate_related

### Fixed

- **slo**: Treat naive timestamps as UTC in freshness/retention, never host-localize
## [1.41.0] — 2026-08-03

### Added

- **ducklake**: Write Parquet to cloud object storage (S3 / GCS / Azure ADLS)
- **ducklake**: Read table: links from the DuckLake catalog on the duckdb engine
- **ducklake**: Materialize contracts to DuckLake (local + MotherDuck)
- **iceberg**: Non-Spark engines write catalog-registered Iceberg (Glue)
- Add JSON schema for system manifests and implement schema generation
- Update hero banner styling and increment CSS version for improved layout
- Add banner image to README for enhanced visual appeal
- Implement external logic framework and enrich trips example

### Build

- **release**: Exit cleanly when there is nothing to bump

### Documentation

- Enhance index.md with LakeLogic vs. LakeLogic Platform comparison

### Fixed

- **ci**: Green the branch — ruff lint + stale spark counts test
- **duckdb**: Don't ERROR on dataset rules referencing not-yet-injected columns
- **duckdb-engine**: Rewrite Spark to_date() to DuckDB-native SQL
- **release-script**: Update tagging process to use annotated tags for proper push
- **spark/iceberg**: Stop Catalyst plan explosion on merge; honor Iceberg for quarantine + run-log
## [1.41.1] — 2026-08-08

### Added

- Add Streaming API documentation and navigation entry

### Fixed

- **bigquery**: Make the BigQuery engine run live (7 dialect/runtime fixes)
- **snowflake**: TRY_CAST via TO_VARCHAR + shared-connection for Notebook use
## [1.40.6] — 2026-07-30

### Fixed

- Export streaming API via __all__ (resolves F401 on package init)
## [1.40.4] — 2026-07-23

### Documentation

- Update cloud integration and comparison documentation for clarity
- Update cloud integration and comparison documentation for clarity
## [1.40.3] — 2026-07-21

### Documentation

- Add 1.40.3 changelog entry for all-null extraction column fix

### Fixed

- Handle all-null columns in Spark DataFrame creation and add regression test
## [1.40.2] — 2026-07-20

### Fixed

- Ensure effective_from is set correctly for initial loads and inject unknown member
- Update SARIF upload condition and version in review workflow
## [1.40.1] — 2026-07-19

### Fixed

- Improve logging for DeletionVectors configuration in Spark session
## [1.40.0] — 2026-07-17

### Added

- **database**: Add Spark JDBC ingestion with fetchsize batching and partitioned reads
- **sensitive**: Introduce handling for confidential non-personal fields
- Add option method to FakeWriter for test transparency in spark_save_as_table
- Disable deletion vectors in _spark_save_as_table to support delta-rs compatibility
- Enhance _spark_scd2_dataframe to retain current rows with unchanged keys during processing
- Enhance error handling in PipelineRunSummary with failure detection and detailed reporting
- Update logo colors and enhance documentation clarity with open core details
- Add observatory spool for telemetry pushes with bounded retry

### Changed

- **examples**: Make Colab notebooks engine-neutral and fix demo correctness

### Documentation

- Update index.md to enhance clarity and detail of data contract framework

### Fixed

- **duckdb**: Apply deduplicate transform in duckdb engine
- **generator,engine**: Robust ingest of string-typed numeric/temporal/boolean columns
- **processor**: Glob-expand non-partitioned cloud landing directories
- **registry**: Preserve 'on' join key when loading contract YAML
- Resolve pyarrow CVE GHSA-rgxp-2hwp-jwgg (IPC pre-buffering use-after-free)
- Update monkeypatch for dlt_adapter and warnings to match expected signatures

### Styling

- **tests**: Wrap multi-line lambda definitions to satisfy ruff
## [1.32.0] — 2026-05-21

### Added

- Knowledge scanner, DuckDB adapter tests, notebook hooks, registry/processor refactors

### Testing

- Add 15 tests for quarantine dlt + guards; fix unreachable dlt branch
- Add 20 tests for lineage.py uncovered branches; exclude Spark
- Add 24 tests for gdpr.py polars + dispatch branches; exclude Spark
- Add 19 tests for materialize_dataframe public entry point
- Add 24 tests for _write_frame dispatcher + fix UnboundLocalError bug
- Add 40 tests for materialization secondary-targets and Delta compaction
- Skip pandas-dependent duckdb test when pandas isn't installed

### Coverage

- Exclude Spark-only branches from processor.py coverage
- Exclude Spark-only functions from coverage measurement

### Security

- Bump sqlfluff to 4.2.1 to fix parser DoS CVEs
## [1.31.0] — 2026-05-14

### Added

- Add interactive PR comment handler for explain and ignore commands
## [1.30.0] — 2026-05-11

### Added

- Implement DataProcessor core class and ValidationResult for engine-agnostic data contract execution
- Add processor, registry, and run_log modules with comprehensive branch coverage testing
- Add local configuration, coverage reporting, and registry branch tests

### Testing

- Add targeted branch coverage tests for validation, runner, and processor components
## [1.29.0] — 2026-05-11

### Added

- Bump version to 1.28.0 and add integration tests for SparkAdapter schema casting

### Testing

- Add unit test suites for PolarsAdapter logic and code reviewer functionality
- Add unit tests for code reviewer orchestration and Polars adapter logic
## [1.28.0] — 2026-05-11

### Added

- Implement core registry, processing, and execution engines for LakeLogic pipeline system
## [1.27.0] — 2026-05-11

### Added

- Implement core registry management and metadata-driven pipeline framework

### CI/CD

- Remove -x from pytest to ensure codecov report is generated on failure

### Fixed

- **tests**: Skip test_spark_delta_logic if pyspark is not installed
## [1.26.0] — 2026-05-07

### Added

- Add GDPR erasure and data backfill notebooks, test helpers, and coverage tracking utility

### Fixed

- **engines/duckdb**: Add CATEGORY_COLUMN to errors array, and properly type empty _lakelogic_errors as VARCHAR[] to match Polars/Spark output schemas
- **tests**: Remove global sys.modules patch for PySpark and explicitly set PYSPARK_PYTHON
## [1.25.0] — 2026-05-07

### Added

- **gdpr**: Fallback to contract compliance property if compliance_event missing
- Add comprehensive suite of interactive Colab tutorial notebooks and remove obsolete compliance test file

### Fixed

- **engines**: Cross-engine compatibility fixes for test matrix

### Testing

- Fix data generator test formatting for new output formats
## [1.23.0] — 2026-05-06

### Added

- Enhance DuckDB and Polars integration with zero-copy Arrow registration
## [1.22.3] — 2026-05-06

### Fixed

- Resolve incorrect rendering of driver profile contract table name
## [1.22.2] — 2026-05-05

### Fixed

- Resolve E2E tests and dependency regression bugs
## [1.22.0] — 2026-05-01

### Added

- Add comprehensive Colab example suite for onboarding and integration workflows
- Add new marketplace domain configuration for rideflow example

### Documentation

- Revert back to Apache-2.0 per user request
- Standardize MIT license and finalize dlt observability patterns
- Pre-execute data quality tutorial notebook for github rendering

### Fixed

- Resolve Linux-specific psutil fallback test failure in CI
- Resolve test failures in CI due to missing optional dependencies and pandas 3.0 incompatibility

### Styling

- Resolve all ruff linting and formatting issues including line length violations
## [1.21.0] — 2026-04-27

### Added

- Add CI quality gate workflow and compliance governance tutorial notebook
- Add silver layer contract for rideflow trips and configure coverage exclusions

### Changed

- Update coverage exclusion patterns to remove deprecated cli path and simplify ai module comment

### Testing

- Commit all missing test files by fixing gitignore exclusion
## [1.20.0] — 2026-04-27

### Added

- Add core generation, processing, and SLO modules, bump version to 1.19.0, and include new executive and compliance dashboard examples.

### CI/CD

- Add GitHub Actions CI workflow and constrain dependency python version markers in uv.lock
## [1.19.0] — 2026-04-27

### Added

- Implement run logging and engine abstractions for LakeLogic core and CLI
- Implement core pipeline engine and expand rideflow domain examples with interactive notebooks and dashboards
## [1.18.0] — 2026-04-16

### Added

- Implement core data generation, processing, and bootstrapping modules with accompanying documentation and examples.

### Documentation

- Fix broken badge image rendering in README links
## [1.17.1] — 2026-04-15

### Changed

- Update README links to use HTML anchor tags for improved compatibility
## [1.17.0] — 2026-04-15

### Added

- Implement AI-powered edge-case generation for data contract stress-testing
- Add engine portability and dimensional modeling demonstration notebook
- Add example notebooks for engine portability, developer experience, AI data generation, and integrations

### Documentation

- Add comprehensive set of Colab example notebooks for LakeLogic features
## [1.16.0] — 2026-04-15

### Added

- Add engine portability demo notebook and implement core processor logic
- Add sync script and populate documentation examples directory with flagship notebooks
## [1.15.0] — 2026-04-15

### Added

- Add engine portability examples and implement SCD2 materialization support in core models and LLM engine
## [1.14.0] — 2026-04-15

### Added

- Implement core Pydantic data models and project documentation structure

### Documentation

- Sync fixed python 3.9 syntax and lint configs
- Add examples folder to version control and fix mkdocs links
## [1.13.0] — 2026-04-14

### Added

- Implement core LakeLogic framework with engine adapters, pipeline runner, and governance modules
- Implement core engine components, notification system, and comprehensive data contract documentation
- Implement core platform engine, notification system, and comprehensive data contract documentation with expanded examples

### Fixed

- **core**: Migrate legacy schema_evolution to allow correct quarantine dropping
## [1.12.0] — 2026-04-07

### Added

- Implement core processing logic, dlt adapter, and quickstart examples with updated dependency resolution markers
## [1.11.1] — 2026-04-07

### Fixed

- Resolve ruff lint errors (F821 undefined report, F841 unused vars, E501 long lines)
## [1.11.0] — 2026-04-06

### Added

- Implement core data contract engine with multi-engine support, CLI, and documentation
- Implement incremental processing boundary resolution and tracking logic
- Implement core Lakelogic framework including registry management, pipeline execution, multi-engine support, and documentation styling.
- Add quickstart example with YAML contract and hello world notebook
- Add quickstart notebook examples for basic data processing and dbt-based quality workflows
- Implement pipeline runner and add medallion architecture quickstart examples

### Documentation

- Add project landing page and contract configuration documentation

### Fixed

- **docs**: Force overwrite of downloaded files in colab setup
- **docs**: Resolve colab spark lazy execution and fix github raw urls
- **tests**: Skip deprecated DuckDB tests, fix merge soft_delete scope, fix unknown_member test
- **tests**: Correct quarantine path assertion and mkdir ordering
- **tests**: Resolve collection failures, obsolete execution engines, and windows path limits
## [1.10.0] — 2026-03-30

### Added

- Implement core pipeline framework including materialization, incremental processing, masking, and run logging with documentation.
## [1.9.0] — 2026-03-27

### Added

- Add LakehousePipeline engine for declarative data mesh execution.
## [1.8.0] — 2026-03-27

### Added

- Add `lakelogic/core/constants.py` and pin `anyio` to `3.7.1` and `google-genai` to `1.4.0` in `uv.lock`.

### Build

- Update project configuration and dependencies.
## [1.7.0] — 2026-03-27

### Added

- Add Polars, Snowflake, and DuckDB execution engines, and core pipeline components.
## [1.6.1] — 2026-03-27

### Added

- Introduce core data processing, materialization, and AI-driven contract generation features with comprehensive tests.

### Clean

- Delete stale test output and artifact files.
## [1.6.0] — 2026-03-26

### Added

- Implement materialization core logic and bootstrap tests, updating dependencies for anthropic, boto3, botocore, and streamlining cryptography.
- Implement core data processing, materialization, and governance framework including a pipeline runner, CLI, and AI contract enrichment.
- Add new quickstart example notebooks for basic data governance and data pipelines.
## [1.5.0] — 2026-03-24

### Added

- Add GitHub Actions CI quality gate for Python linting and tests.
- Add GitHub Actions CI quality gate for backend linting and core tests with coverage checks.
- Add quickstart and pipeline examples including notebooks and associated data contracts for bronze, silver, and gold layers.
## [1.4.0] — 2026-03-24

### Added

- Implement core data contract inference, generation, and pipeline execution framework with multi-engine support, removing temporary development files.
- Enhance data contract specification with schema policies, reference data, and soft deletes, and add new documentation and a quickstart example.
- Introduce core LakeLogic data processing, validation, and materialization features with extensive documentation and architecture diagrams.
- Implement initial declarative data mesh pipeline engine with core processing, AI data generation, and GDPR compliance modules.

### Documentation

- Update README to detail LakeLogic's alignment with Data Mesh pillars.
- Add initial project documentation and enhance the README contract example with clarifications and new service level objectives.
- Remove "The Problem" section and "The Solution" header from README.
## [1.3.0] — 2026-03-18

### Added

- Add comprehensive project documentation, custom styling, and core observer and schema API modules.
- Add Polars execution engine adapter with SQL transformations, link registration, and schema application.
- Introduce core data processing logic with engine adapters and dbt integration.
- Add documentation for engine capabilities, lakehouse catalog table name resolution, and a contract template.
- Add documentation for engine capabilities, lakehouse catalog table name resolution, and a contract template.
- Add LLM extraction engine and model registry for unstructured data processing
## [1.2.0] — 2026-03-08

### Added

- Enhance schema validation and add GenericSQL adapter

### Changed

- Clean up import statements and exception handling in GenericSQLAdapter
## [1.1.0] — 2026-03-07

### Added

- Add core materialization utilities for data persistence, including Spark table management, path resolution, and dataframe output.
## [0.14.0] — 2026-03-04

### Added

- Add Spark engine adapter for data contract execution and transformation.
- Add Spark engine row-level validation and engine-agnostic row counts, implement automated changelog and release workflows, and fix Spark `.isFalse()` bug and CHANGELOG structure.
- Implement core processor for remote data ingestion, add quickstart examples, and set up automated changelog generation.
## [0.13.0] — 2026-03-04

### Added

- Introduce Spark execution engine for data contract validation and transformation.
## [0.12.0] — 2026-03-03

### Added

- Add "Hello World" example notebook for remote data ingestion and quality validation, and update the changelog.
## [0.11.0] — 2026-03-03

### Added

- Add PII masking hook with direct and NLP-based replacement modes, and refine changelog documentation.
- Add tutorials for HIPAA, GDPR compliance, and PII masking.
- Add tutorials demonstrating HIPAA/GDPR compliance and PII masking.
## [0.10.0] — 2026-03-01

### Added

- Introduce the foundational LakeLogic data processing framework, including core modules, engine integrations, AI, and CLI.
- Add script to synchronize flagship examples to the documentation directory.
## [0.9.0] — 2026-03-01

### Added

- Add a script to synchronize flagship examples to the documentation and update MkDocs navigation to feature new interactive examples.
- Add new core materialization module, comprehensive examples, and initial documentation, while updating the main README.
- Add 01_hello_world.ipynb quickstart example for remote data ingestion.
- Add quickstart examples for remote data ingestion, database governance, and dbt PII quality, supported by new core materialization and models.

### Documentation

- Add documentation index page
## [0.8.0] — 2026-02-28

### Added

- Add BigQuery and Snowflake engine adapters along with a dependency management utility for optional packages.
## [0.7.0] — 2026-02-28

### Added

- Add Polars engine, new examples for HIPAA/GDPR compliance and AI contract enrichment, and installation documentation.
## [0.6.0] — 2026-02-28

### Added

- Add CI quality gate and PyPI publish workflows, and update documentation examples via a new sync script.
## [0.5.0] — 2026-02-28

### Added

- Add extensive examples for quickstart, core patterns, advanced workflows, and compliance, alongside new documentation and a schema API.
## [0.4.0] — 2026-02-28

### Added

- Add AI-powered contract enrichment functionality with LLM provider abstraction.
## [0.3.0] — 2026-02-28

### Added

- Implement the initial command-line interface for contract execution, output management, and environment setup.
## [0.2.0] — 2026-02-27

### Added

- Implement a universal notification system using Apprise with new Jinja2 templates and a base adapter.
- Add quickstart examples for data ingestion across various file formats using contracts and notebooks.
- Add new documentation for notifications & secrets, playbooks, and a main index, and update mkdocs navigation.
- Add extensive documentation including comparison, installation, and architecture guides, update project branding, and introduce core processor logic.

### Documentation

- Add initial documentation index page.
- Add `docs/index.md` and correct capitalization of 'LakeLogic' in `mkdocs.yml` URLs and repository names.
## [0.2.0b0] — 2026-02-26

### Added

- Introduce new examples covering advanced workflows and compliance/governance scenarios, including data, contracts, and notebooks.
- Implement initial LakeLogic framework with contract inference, multi-engine support, and Databricks deployment configuration.
- Establish core data contract models and initial data processing infrastructure with engine support.
- Implement contract inference from data files, add dbt adapter, schema API, and advanced workflow examples.
## [0.1.0] — 2026-02-22

### Added

- Add extensive examples for data sources, core patterns, and advanced workflows, along with new core engine and CLI components.
- Add extensive examples for data sources, core patterns, and advanced workflows, along with new data engines and core utilities.
- Introduce new quickstart examples for remote data ingestion and database governance, add notebook cleaning utilities, and expand installation documentation.
## [0.1.0b2] — 2026-02-14

### Added

- Implement comprehensive documentation site with custom styling and introduce a base engine adapter for data quality rule processing with updated quickstart examples.
- Add final_cleanup.py script to remove specific example files and directories.
- Introduce core data processing logic with engine auto-discovery, `ValidationResult`, and new DuckDB engine, alongside comprehensive examples for data sources and compliance.
- Add contract templating tool and a comprehensive advanced workflow example for shared governance at scale.
- Add comprehensive examples for quickstarts, core patterns, data sources, cloud platforms, orchestration, advanced workflows, and production scenarios.
- Introduce core data materialization logic and initial streaming components.
- Introduce comprehensive examples and tutorials for databases, streaming, APIs, and cloud platforms, along with new streaming implementation documentation.
- Introduce extensive new features, examples, and documentation for data integration, streaming, and cataloging, including detailed logging configuration.
- Add a comprehensive contract template reference documentation page and update mkdocs navigation.
- Implement initial Azure infrastructure with Terraform modules for dev, test, and prod environments, including CI/CD workflows and documentation.

### CI/CD

- Add GitHub Actions workflow for backend Python quality checks including linting and formatting.

### Documentation

- Add comprehensive documentation for DataProcessor return values and update mkdocs navigation.
- Add architecture diagram documentation and ignore the `.product_vision` directory.
## [0.1.0b1] — 2026-02-08

### Added

- Establish initial project structure with core logic, CLI, multiple engines, comprehensive documentation, examples, and a test suite.
- Introduce comprehensive documentation, examples, and support for multiple data engines, core logic, and CLI functionalities.
- Add PyPI publishing workflow and comprehensive MkDocs documentation site
- Add GitHub Actions workflow for publishing to PyPI.
- Add basic validation contract for the `silver_crm_customers` dataset example.
- Introduce core Lakeguard framework with multiple data engines, comprehensive examples, and extensive documentation.
- Add comprehensive examples, tutorials, documentation, and new engine implementations for various data platforms.

### CI/CD

- Add GitHub Actions workflow to build and publish Python packages to PyPI.
---

<!-- Link definitions -->
[2.21.0]: https://github.com/lakelogic/LakeLogic/compare/v2.20.0...v2.21.0
[2.20.0]: https://github.com/lakelogic/LakeLogic/compare/v2.19.0...v2.20.0
[2.19.0]: https://github.com/lakelogic/LakeLogic/compare/v2.18.0...v2.19.0
[2.18.0]: https://github.com/lakelogic/LakeLogic/compare/v2.17.1...v2.18.0
[2.17.1]: https://github.com/lakelogic/LakeLogic/compare/v2.17.0...v2.17.1
[2.17.0]: https://github.com/lakelogic/LakeLogic/compare/v2.16.0...v2.17.0
[2.16.0]: https://github.com/lakelogic/LakeLogic/compare/v2.15.0...v2.16.0
[2.15.0]: https://github.com/lakelogic/LakeLogic/compare/v2.14.5...v2.15.0
[2.14.5]: https://github.com/lakelogic/LakeLogic/compare/v2.14.4...v2.14.5
[2.14.4]: https://github.com/lakelogic/LakeLogic/compare/v2.14.3...v2.14.4
[2.14.3]: https://github.com/lakelogic/LakeLogic/compare/v2.14.2...v2.14.3
[2.14.2]: https://github.com/lakelogic/LakeLogic/compare/v2.14.1...v2.14.2
[2.14.1]: https://github.com/lakelogic/LakeLogic/compare/v2.14.0...v2.14.1
[2.14.0]: https://github.com/lakelogic/LakeLogic/compare/v2.13.0...v2.14.0
[2.13.0]: https://github.com/lakelogic/LakeLogic/compare/v2.12.0...v2.13.0
[2.12.0]: https://github.com/lakelogic/LakeLogic/compare/v2.11.3...v2.12.0
[2.11.3]: https://github.com/lakelogic/LakeLogic/compare/v2.11.2...v2.11.3
[2.11.2]: https://github.com/lakelogic/LakeLogic/compare/v2.11.1...v2.11.2
[2.11.1]: https://github.com/lakelogic/LakeLogic/compare/v2.11.0...v2.11.1
[2.11.0]: https://github.com/lakelogic/LakeLogic/compare/v2.10.2...v2.11.0
[2.10.2]: https://github.com/lakelogic/LakeLogic/compare/v2.10.1...v2.10.2
[2.10.1]: https://github.com/lakelogic/LakeLogic/compare/v2.10.0...v2.10.1
[2.10.0]: https://github.com/lakelogic/LakeLogic/compare/v2.9.4...v2.10.0
[2.9.4]: https://github.com/lakelogic/LakeLogic/compare/v2.9.3...v2.9.4
[2.9.3]: https://github.com/lakelogic/LakeLogic/compare/v2.9.2...v2.9.3
[2.9.2]: https://github.com/lakelogic/LakeLogic/compare/v2.9.1...v2.9.2
[2.9.1]: https://github.com/lakelogic/LakeLogic/compare/v2.9.0...v2.9.1
[2.9.0]: https://github.com/lakelogic/LakeLogic/compare/v2.8.2...v2.9.0
[2.8.2]: https://github.com/lakelogic/LakeLogic/compare/v2.8.1...v2.8.2
[2.8.1]: https://github.com/lakelogic/LakeLogic/compare/v2.8.0...v2.8.1
[2.8.0]: https://github.com/lakelogic/LakeLogic/compare/v2.7.0...v2.8.0
[2.7.0]: https://github.com/lakelogic/LakeLogic/compare/v2.6.3...v2.7.0
[2.6.3]: https://github.com/lakelogic/LakeLogic/compare/v2.6.2...v2.6.3
[2.6.2]: https://github.com/lakelogic/LakeLogic/compare/v2.6.1...v2.6.2
[2.6.1]: https://github.com/lakelogic/LakeLogic/compare/v2.6.0...v2.6.1
[2.6.0]: https://github.com/lakelogic/LakeLogic/compare/v2.5.1...v2.6.0
[2.5.1]: https://github.com/lakelogic/LakeLogic/compare/v2.5.0...v2.5.1
[2.5.0]: https://github.com/lakelogic/LakeLogic/compare/v2.4.0...v2.5.0
[2.4.0]: https://github.com/lakelogic/LakeLogic/compare/v2.3.2...v2.4.0
[2.3.2]: https://github.com/lakelogic/LakeLogic/compare/v2.3.1...v2.3.2
[2.3.1]: https://github.com/lakelogic/LakeLogic/compare/v2.3.0...v2.3.1
[2.3.0]: https://github.com/lakelogic/LakeLogic/compare/v2.2.0...v2.3.0
[2.2.0]: https://github.com/lakelogic/LakeLogic/compare/v2.1.0...v2.2.0
[2.1.0]: https://github.com/lakelogic/LakeLogic/compare/v2.0.0...v2.1.0
[2.0.0]: https://github.com/lakelogic/LakeLogic/compare/v1.90.0...v2.0.0
[1.90.0]: https://github.com/lakelogic/LakeLogic/compare/v1.89.0...v1.90.0
[1.89.0]: https://github.com/lakelogic/LakeLogic/compare/v1.88.4...v1.89.0
[1.88.4]: https://github.com/lakelogic/LakeLogic/compare/v1.88.3...v1.88.4
[1.88.3]: https://github.com/lakelogic/LakeLogic/compare/v1.88.2...v1.88.3
[1.88.2]: https://github.com/lakelogic/LakeLogic/compare/v1.88.1...v1.88.2
[1.88.1]: https://github.com/lakelogic/LakeLogic/compare/v1.88.0...v1.88.1
[1.88.0]: https://github.com/lakelogic/LakeLogic/compare/v1.87.0...v1.88.0
[1.87.0]: https://github.com/lakelogic/LakeLogic/compare/v1.86.0...v1.87.0
[1.86.0]: https://github.com/lakelogic/LakeLogic/compare/v1.85.1...v1.86.0
[1.85.1]: https://github.com/lakelogic/LakeLogic/compare/v1.85.0...v1.85.1
[1.85.0]: https://github.com/lakelogic/LakeLogic/compare/v1.84.0...v1.85.0
[1.84.0]: https://github.com/lakelogic/LakeLogic/compare/v1.83.0...v1.84.0
[1.83.0]: https://github.com/lakelogic/LakeLogic/compare/v1.82.0...v1.83.0
[1.82.0]: https://github.com/lakelogic/LakeLogic/compare/v1.81.0...v1.82.0
[1.81.0]: https://github.com/lakelogic/LakeLogic/compare/v1.80.3...v1.81.0
[1.80.3]: https://github.com/lakelogic/LakeLogic/compare/v1.80.2...v1.80.3
[1.80.2]: https://github.com/lakelogic/LakeLogic/compare/v1.80.1...v1.80.2
[1.80.1]: https://github.com/lakelogic/LakeLogic/compare/v1.80.0...v1.80.1
[1.80.0]: https://github.com/lakelogic/LakeLogic/compare/v1.79.8...v1.80.0
[1.79.8]: https://github.com/lakelogic/LakeLogic/compare/v1.79.7...v1.79.8
[1.79.7]: https://github.com/lakelogic/LakeLogic/compare/v1.79.6...v1.79.7
[1.79.6]: https://github.com/lakelogic/LakeLogic/compare/v1.79.5...v1.79.6
[1.79.5]: https://github.com/lakelogic/LakeLogic/compare/v1.79.4...v1.79.5
[1.79.4]: https://github.com/lakelogic/LakeLogic/compare/v1.79.3...v1.79.4
[1.79.3]: https://github.com/lakelogic/LakeLogic/compare/v1.79.2...v1.79.3
[1.79.2]: https://github.com/lakelogic/LakeLogic/compare/v1.79.1...v1.79.2
[1.79.1]: https://github.com/lakelogic/LakeLogic/compare/v1.79.0...v1.79.1
[1.79.0]: https://github.com/lakelogic/LakeLogic/compare/v1.78.0...v1.79.0
[1.78.0]: https://github.com/lakelogic/LakeLogic/compare/v1.77.1...v1.78.0
[1.77.1]: https://github.com/lakelogic/LakeLogic/compare/v1.77.0...v1.77.1
[1.77.0]: https://github.com/lakelogic/LakeLogic/compare/v1.76.0...v1.77.0
[1.76.0]: https://github.com/lakelogic/LakeLogic/compare/v1.75.0...v1.76.0
[1.75.0]: https://github.com/lakelogic/LakeLogic/compare/v1.74.0...v1.75.0
[1.74.0]: https://github.com/lakelogic/LakeLogic/compare/v1.73.0...v1.74.0
[1.73.0]: https://github.com/lakelogic/LakeLogic/compare/v1.72.0...v1.73.0
[1.72.0]: https://github.com/lakelogic/LakeLogic/compare/v1.71.0...v1.72.0
[1.70.0]: https://github.com/lakelogic/LakeLogic/compare/v1.69.0...v1.70.0
[1.69.0]: https://github.com/lakelogic/LakeLogic/compare/v1.68.0...v1.69.0
[1.68.0]: https://github.com/lakelogic/LakeLogic/compare/v1.67.0...v1.68.0
[1.67.0]: https://github.com/lakelogic/LakeLogic/compare/v1.66.3...v1.67.0
[1.66.3]: https://github.com/lakelogic/LakeLogic/compare/v1.66.2...v1.66.3
[1.66.2]: https://github.com/lakelogic/LakeLogic/compare/v1.66.1...v1.66.2
[1.66.1]: https://github.com/lakelogic/LakeLogic/compare/v1.66.0...v1.66.1
[1.66.0]: https://github.com/lakelogic/LakeLogic/compare/v1.65.0...v1.66.0
[1.65.0]: https://github.com/lakelogic/LakeLogic/compare/v1.64.0...v1.65.0
[1.64.0]: https://github.com/lakelogic/LakeLogic/compare/v1.63.0...v1.64.0
[1.63.0]: https://github.com/lakelogic/LakeLogic/compare/v1.62.0...v1.63.0
[1.62.0]: https://github.com/lakelogic/LakeLogic/compare/v1.61.0...v1.62.0
[1.61.0]: https://github.com/lakelogic/LakeLogic/compare/v1.60.0...v1.61.0
[1.60.0]: https://github.com/lakelogic/LakeLogic/compare/v1.59.0...v1.60.0
[1.59.0]: https://github.com/lakelogic/LakeLogic/compare/v1.58.0...v1.59.0
[1.58.0]: https://github.com/lakelogic/LakeLogic/compare/v1.57.0...v1.58.0
[1.57.0]: https://github.com/lakelogic/LakeLogic/compare/v1.56.0...v1.57.0
[1.56.0]: https://github.com/lakelogic/LakeLogic/compare/v1.55.0...v1.56.0
[1.55.0]: https://github.com/lakelogic/LakeLogic/compare/v1.53.0...v1.55.0
[1.53.0]: https://github.com/lakelogic/LakeLogic/compare/v1.52.1...v1.53.0
[1.52.1]: https://github.com/lakelogic/LakeLogic/compare/v1.52.0...v1.52.1
[1.52.0]: https://github.com/lakelogic/LakeLogic/compare/v1.51.0...v1.52.0
[1.51.0]: https://github.com/lakelogic/LakeLogic/compare/v1.50.0...v1.51.0
[1.50.0]: https://github.com/lakelogic/LakeLogic/compare/v1.49.0...v1.50.0
[1.49.0]: https://github.com/lakelogic/LakeLogic/compare/v1.48.0...v1.49.0
[1.48.0]: https://github.com/lakelogic/LakeLogic/compare/v1.47.0...v1.48.0
[1.47.0]: https://github.com/lakelogic/LakeLogic/compare/v1.46.0...v1.47.0
[1.46.0]: https://github.com/lakelogic/LakeLogic/compare/v1.45.0...v1.46.0
[1.45.0]: https://github.com/lakelogic/LakeLogic/compare/v1.44.0...v1.45.0
[1.43.0]: https://github.com/lakelogic/LakeLogic/compare/v1.42.0...v1.43.0
[1.42.0]: https://github.com/lakelogic/LakeLogic/compare/v1.41.0...v1.42.0
[1.41.0]: https://github.com/lakelogic/LakeLogic/compare/v1.41.1...v1.41.0
[1.41.1]: https://github.com/lakelogic/LakeLogic/compare/v1.40.6...v1.41.1
[1.40.6]: https://github.com/lakelogic/LakeLogic/compare/v1.40.5...v1.40.6
[1.40.4]: https://github.com/lakelogic/LakeLogic/compare/v1.40.3...v1.40.4
[1.40.3]: https://github.com/lakelogic/LakeLogic/compare/v1.40.2...v1.40.3
[1.40.2]: https://github.com/lakelogic/LakeLogic/compare/v1.40.1...v1.40.2
[1.40.1]: https://github.com/lakelogic/LakeLogic/compare/v1.39.0...v1.40.1
[1.40.0]: https://github.com/lakelogic/LakeLogic/compare/v1.32.0...v1.40.0
[1.32.0]: https://github.com/lakelogic/LakeLogic/compare/v1.31.0...v1.32.0
[1.31.0]: https://github.com/lakelogic/LakeLogic/compare/v1.30.0...v1.31.0
[1.30.0]: https://github.com/lakelogic/LakeLogic/compare/v1.29.0...v1.30.0
[1.29.0]: https://github.com/lakelogic/LakeLogic/compare/v1.28.0...v1.29.0
[1.28.0]: https://github.com/lakelogic/LakeLogic/compare/v1.27.0...v1.28.0
[1.27.0]: https://github.com/lakelogic/LakeLogic/compare/v1.26.0...v1.27.0
[1.26.0]: https://github.com/lakelogic/LakeLogic/compare/v1.25.0...v1.26.0
[1.25.0]: https://github.com/lakelogic/LakeLogic/compare/v1.24.0...v1.25.0
[1.23.0]: https://github.com/lakelogic/LakeLogic/compare/v1.22.3...v1.23.0
[1.22.3]: https://github.com/lakelogic/LakeLogic/compare/v1.22.2...v1.22.3
[1.22.2]: https://github.com/lakelogic/LakeLogic/compare/v1.22.0...v1.22.2
[1.22.0]: https://github.com/lakelogic/LakeLogic/compare/v1.21.0...v1.22.0
[1.21.0]: https://github.com/lakelogic/LakeLogic/compare/v1.20.0...v1.21.0
[1.20.0]: https://github.com/lakelogic/LakeLogic/compare/v1.19.0...v1.20.0
[1.19.0]: https://github.com/lakelogic/LakeLogic/compare/v1.18.0...v1.19.0
[1.18.0]: https://github.com/lakelogic/LakeLogic/compare/v1.17.1...v1.18.0
[1.17.1]: https://github.com/lakelogic/LakeLogic/compare/v1.17.0...v1.17.1
[1.17.0]: https://github.com/lakelogic/LakeLogic/compare/v1.16.0...v1.17.0
[1.16.0]: https://github.com/lakelogic/LakeLogic/compare/v1.15.0...v1.16.0
[1.15.0]: https://github.com/lakelogic/LakeLogic/compare/v1.14.0...v1.15.0
[1.14.0]: https://github.com/lakelogic/LakeLogic/compare/v1.13.0...v1.14.0
[1.13.0]: https://github.com/lakelogic/LakeLogic/compare/v1.12.0...v1.13.0
[1.12.0]: https://github.com/lakelogic/LakeLogic/compare/v1.11.1...v1.12.0
[1.11.1]: https://github.com/lakelogic/LakeLogic/compare/v1.11.0...v1.11.1
[1.11.0]: https://github.com/lakelogic/LakeLogic/compare/v1.10.0...v1.11.0
[1.10.0]: https://github.com/lakelogic/LakeLogic/compare/v1.9.0...v1.10.0
[1.9.0]: https://github.com/lakelogic/LakeLogic/compare/v1.8.0...v1.9.0
[1.8.0]: https://github.com/lakelogic/LakeLogic/compare/v1.7.0...v1.8.0
[1.7.0]: https://github.com/lakelogic/LakeLogic/compare/v1.6.1...v1.7.0
[1.6.1]: https://github.com/lakelogic/LakeLogic/compare/v1.6.0...v1.6.1
[1.6.0]: https://github.com/lakelogic/LakeLogic/compare/v1.5.0...v1.6.0
[1.5.0]: https://github.com/lakelogic/LakeLogic/compare/v1.4.0...v1.5.0
[1.4.0]: https://github.com/lakelogic/LakeLogic/compare/v1.3.0...v1.4.0
[1.3.0]: https://github.com/lakelogic/LakeLogic/compare/v1.2.0...v1.3.0
[1.2.0]: https://github.com/lakelogic/LakeLogic/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/lakelogic/LakeLogic/compare/v1.0.0...v1.1.0
[0.14.0]: https://github.com/lakelogic/LakeLogic/compare/v0.13.0...v0.14.0
[0.13.0]: https://github.com/lakelogic/LakeLogic/compare/v0.12.0...v0.13.0
[0.12.0]: https://github.com/lakelogic/LakeLogic/compare/v0.11.0...v0.12.0
[0.11.0]: https://github.com/lakelogic/LakeLogic/compare/v0.10.0...v0.11.0
[0.10.0]: https://github.com/lakelogic/LakeLogic/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/lakelogic/LakeLogic/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/lakelogic/LakeLogic/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/lakelogic/LakeLogic/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/lakelogic/LakeLogic/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/lakelogic/LakeLogic/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/lakelogic/LakeLogic/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/lakelogic/LakeLogic/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/lakelogic/LakeLogic/compare/v0.2.0b0...v0.2.0
[0.2.0b0]: https://github.com/lakelogic/LakeLogic/compare/v0.1.0...v0.2.0b0
[0.1.0]: https://github.com/lakelogic/LakeLogic/compare/v0.1.0b2...v0.1.0
[0.1.0b2]: https://github.com/lakelogic/LakeLogic/compare/v0.1.0b1...v0.1.0b2
[0.1.0b1]: https://github.com/lakelogic/LakeLogic/releases/tag/v0.1.0b1

