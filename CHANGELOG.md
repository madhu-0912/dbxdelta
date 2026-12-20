# Changelog

Notable changes to dbxdelta are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.1] - 2026-12-19

Documentation and packaging only; the library is unchanged.

### Added

- `examples/` with scripts for cron, Dropbox to S3, and an Airflow DAG.
- README sections on when to use dbxdelta and how it compares with the
  official SDK and rclone.

## [0.1.0] - 2026-12-19

First release.

### Added

- `pull`: cursor-based incremental copy of a Dropbox folder to a local
  directory or, through fsspec, an object store such as `s3://bucket/prefix`.
  The cursor and manifests are kept alongside the data.
- Verification of every download against Dropbox's content hash, computed as
  the file streams.
- Parallel transfers (`--workers`) and retries with backoff for damaged
  downloads and network or server faults (`--retries`).
- Resume after a failed run without repeating finished files.
- A lock on local state directories, so two runs cannot interleave.
- A JSON manifest for each run.
- `--delete`, `--dry-run`, `--state-dir` and `--json` options.
- `hash` command, and `content_hash` functions and `ContentHasher`.
- `auth` command for obtaining a refresh token.
- `Store`, `LocalStore` and `FsspecStore` for passing a configured destination
  to `pull`.

[Unreleased]: https://github.com/madhu-0912/dbxdelta/compare/v0.1.1...HEAD
[0.1.1]: https://github.com/madhu-0912/dbxdelta/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/madhu-0912/dbxdelta/releases/tag/v0.1.0
