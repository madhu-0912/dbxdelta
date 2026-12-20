# dbxdelta

Incremental, verified ingestion of Dropbox folders for data pipelines.

`dbxdelta` copies a Dropbox folder to local disk or an object store such as
S3, and on every later run fetches only what changed since the last one. Each
download is checked against Dropbox's content hash before it replaces the
stored copy, and each run writes a JSON manifest of what was added, modified
and deleted.

It is a Python library with a small command-line tool on top, meant to be called
from a cron job, an Airflow task or a notebook. It is not a two-way sync client:
it never writes to Dropbox.

> **Status: alpha.** The test suite runs against an in-memory fake of the
> Dropbox API, and the tool has had only light manual testing against a live
> Dropbox account. Object-store destinations are tested against fsspec's
> in-memory and local filesystems, not yet against a real S3 or GCS bucket.
> Developed and tested on macOS and Linux; Windows is untested.

## Install

Requires Python 3.11 or newer.

```bash
pip install dbxdelta
```

Until the first release is published, install from a checkout:

```bash
git clone https://github.com/madhu-0912/dbxdelta
cd dbxdelta
pip install .
```

To write to an object store, add the extra for it: `s3`, `gcs` or `azure`.

```bash
pip install "dbxdelta[s3]"
```

## Credentials

1. Create an app at <https://www.dropbox.com/developers/apps> with *Scoped
   access*.
2. On the app's **Permissions** tab, enable `files.metadata.read` and
   `files.content.read`.
3. Give `dbxdelta` a token in one of two ways:

   - **To try it out:** generate an access token on the app's **Settings** tab
     and set `DROPBOX_ACCESS_TOKEN`. These tokens expire after a few hours.
   - **For unattended runs:** get a refresh token, which does not expire:

     ```bash
     dbxdelta auth --app-key YOUR_APP_KEY
     ```

     Then set `DROPBOX_APP_KEY` and `DROPBOX_REFRESH_TOKEN` as it tells you.
     Set `DROPBOX_APP_SECRET` too if your app uses one.

Treat the refresh token like a password: keep it out of source control.

## Command line

```bash
dbxdelta pull /Reports ./data
```

```text
added     /Reports/2026/q1.csv
modified  /Reports/summary.csv
deleted   /Reports/old.csv
1 added, 1 modified, 1 deleted, 0 unchanged, 0 skipped
manifest: /home/me/data/.dbxdelta/manifests/run-20261219T101500.123456Z.json
```

| Option | Effect |
|---|---|
| `--delete` | Remove stored files whose Dropbox original was deleted. Without it, deletions are reported and the stored copy is kept. |
| `--dry-run` | Report what would change. Nothing is downloaded, deleted or saved. |
| `--workers N` | Transfer `N` files at once. Default 4. |
| `--retries N` | Try a file up to `N` more times after a damaged download or a network or server fault. Default 3. |
| `--state-dir DIR` | Keep the cursor and manifests in the local directory `DIR` instead of `DESTINATION/.dbxdelta`. |
| `--json` | Print the run manifest as JSON instead of text. |

Use `/` as the remote to pull the whole account.

`dbxdelta hash FILE...` prints the Dropbox content hash of local files.

## Object stores

The destination can be any URL that
[fsspec](https://filesystem-spec.readthedocs.io) understands:

```bash
dbxdelta pull /Reports s3://my-bucket/landing/reports
```

Each file is downloaded to a local temporary file, verified, and then uploaded.
The cursor and manifests are stored under `.dbxdelta/` at the destination, so a
job on a machine with no disk of its own, such as an Airflow worker or a CI
runner, still picks up where the last run stopped.

Credentials for the object store come from that backend's usual sources, for
example the AWS environment variables or an instance role for `s3://`. To pass
options in code, build the store yourself:

```python
from dbxdelta import FsspecStore, client_from_env, pull

store = FsspecStore("s3://my-bucket/landing/reports", profile="analytics")
result = pull(client_from_env(), "/Reports", store)
```

Two differences from a local destination:

- A file counts as unchanged when the saved record says it was written with
  the same content hash and the object still exists. The object is not
  downloaded again to re-hash it.
- Only one run should write to a destination at a time; there is no locking.

## Library

```python
from dbxdelta import client_from_env, pull

result = pull(client_from_env(), "/Reports", "./data")

for entry in result.entries:
    if entry.action in ("added", "modified"):
        load_into_warehouse(f"./data/{entry.local_path}")

print(result.counts)
```

`pull` accepts any `dropbox.Dropbox` client, so you can build one yourself
instead of using `client_from_env`. It takes the same `delete`, `dry_run`,
`workers`, `retries` and `state_dir` options as the command line.

Each entry has an `action` (`added`, `modified`, `deleted`, `unchanged` or
`skipped`), the Dropbox `path`, and the `local_path` relative to the
destination. Files that were downloaded also carry `size`, `rev`,
`content_hash` and `server_modified`.

## The manifest

Every run that is not a dry run writes one file under
`<state dir>/manifests/`:

```json
{
  "version": 1,
  "root": "/Reports",
  "destination": "/home/me/data",
  "started_at": "2026-12-19T10:15:00+00:00",
  "finished_at": "2026-12-19T10:15:02+00:00",
  "full_listing": false,
  "dry_run": false,
  "downloaded_files": 1,
  "downloaded_bytes": 48213,
  "counts": {"added": 1, "modified": 0, "deleted": 0, "unchanged": 0, "skipped": 0},
  "entries": [
    {
      "action": "added",
      "path": "/Reports/2026/q1.csv",
      "local_path": "2026/q1.csv",
      "size": 48213,
      "rev": "0161a2b3c4d5e6f7",
      "content_hash": "…64 hex characters…",
      "server_modified": "2026-12-19T09:58:11+00:00"
    }
  ]
}
```

## How it works

- **Changes only.** The first run lists the folder recursively and saves the
  cursor Dropbox returns. Later runs pass that cursor back and receive only the
  entries that changed.
- **Verified downloads.** A file is downloaded to a temporary name and hashed
  with Dropbox's block-based SHA-256 scheme as it streams, so it is read only
  once. It is moved into place only if the hash matches. A file that still
  fails after its retries raises `HashMismatchError` and leaves any existing
  copy untouched.
- **Parallel transfers.** Files within a page of changes are transferred by a
  pool of worker threads. Deletions, and several changes to the same path, are
  still applied in the order Dropbox reported them.
- **Retries.** A damaged download, a dropped connection, a timeout, a rate
  limit or a Dropbox server error is retried with a growing wait. Errors that
  will not improve, such as an expired token, stop the run at once.
- **Safe to rerun.** The cursor only ever points at a page of changes that was
  fully applied. If a run fails or is interrupted, the files it finished are
  remembered and the next run replays from the last complete page without
  downloading them again.
- **One run at a time.** A local state directory is locked for the length of a
  run; a second run on it fails straight away instead of interleaving.
- **Expired cursors.** If Dropbox rejects the saved cursor, the folder is listed
  again in full and compared with the saved index, so files deleted in the
  meantime are still reported.

## Limitations

- One destination per Dropbox folder. Pointing an existing destination at a
  different folder is refused; use another destination or `--state-dir`.
- Files Dropbox cannot serve as plain downloads, such as Google Docs, are
  reported as `skipped`.
- A file that still fails after its retries stops the run. Fix the cause and
  run again; finished files are not repeated.
- Without `--delete`, a copy of a deleted file is kept. The exception is a kept
  copy whose name Dropbox now uses for a folder, or whose folder's name Dropbox
  now uses for a file: it is removed, because both cannot exist on disk.
- A file or folder you created yourself in the destination is never removed.
  If it blocks a path Dropbox needs, the run stops and names it.
- The saved index is one JSON file holding every tracked file. It has been
  exercised with thousands of files, not millions.
- Team folders and team-wide access are not handled specially.

## Development

```bash
uv sync
uv run pytest
uv run ruff check .
uv run mypy
```

The tests need no Dropbox account. Besides unit tests they include randomised
histories of uploads, renames, deletions, expired cursors and failed runs,
checked for convergence after every pull. Run more of them with
`DBXDELTA_MODEL_SEEDS=2000 uv run pytest tests/test_model.py`.

## Contributing

Contributions are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for how to
set up, test and submit a change, and the
[Code of Conduct](CODE_OF_CONDUCT.md) for how we treat each other. Report
security problems privately, as described in [SECURITY.md](SECURITY.md).
Changes are recorded in [CHANGELOG.md](CHANGELOG.md).

## License

MIT. See [LICENSE](LICENSE).

This project is not affiliated with or endorsed by Dropbox, Inc.
