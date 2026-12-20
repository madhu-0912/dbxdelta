# Changelog

Notable changes to dbxdelta are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Object-store destinations: `pull` accepts an fsspec URL such as
  `s3://bucket/prefix` or `gs://bucket/prefix`, with the cursor and manifests
  kept alongside the data. Install the backend with an extra, for example
  `pip install "dbxdelta[s3]"`.
- `Store`, `LocalStore` and `FsspecStore` for passing a configured destination
  to `pull`.

## [0.1.0] - 2026-12-19

### Added

- `pull`: cursor-based incremental copy of a Dropbox folder to local disk.
- Verification of every download against Dropbox's content hash.
- A JSON manifest for each run.
- `--delete`, `--dry-run`, `--state-dir` and `--json` options.
- `hash` command and `content_hash` functions.
- `auth` command for obtaining a refresh token.

[Unreleased]: https://github.com/madhu-0912/dbxdelta/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/madhu-0912/dbxdelta/releases/tag/v0.1.0
