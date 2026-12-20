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
- Parallel transfers, set with `workers` / `--workers` (default 4).
- Retries with backoff for damaged downloads and network or server faults, set
  with `retries` / `--retries` (default 3).
- A lock on local state directories, so two runs cannot interleave.
- `downloaded_files` and `downloaded_bytes` in the result and manifest.
- `ContentHasher`, for hashing data as it arrives.

### Changed

- Downloads are hashed while streaming instead of being read back from disk.
- A failed run now saves the files it finished, so they are not repeated.
- The state file is written compactly and flushed to disk before it replaces
  the previous one. It gains a `kept` field; older state files still load.
- The client passed to `pull` must provide `files_download` (as
  `dropbox.Dropbox` does) instead of `files_download_to_file`.

### Fixed

- A name that changed from a file to a folder, or the reverse, could stop a
  run with a filesystem error.
- A file deleted from Dropbox between being listed and being downloaded
  stopped the run, and every later run, at the same point. It is now skipped
  and its deletion is picked up normally.
- Deleting many files no longer rescans the whole index for each one.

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
