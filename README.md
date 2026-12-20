# dbxdelta

Incremental, verified ingestion of Dropbox folders for data pipelines.

`dbxdelta` copies a Dropbox folder to local disk and, on every later run,
fetches only what changed since the last one. Each download is checked against
Dropbox's content hash before it replaces the file on disk, and each run writes
a JSON manifest of what was added, modified and deleted.

It is a Python library with a small command-line tool on top, meant to be called
from a cron job, an Airflow task or a notebook. It is not a two-way sync client:
it never writes to Dropbox.

> **Status: alpha.** The test suite runs against an in-memory fake of the
> Dropbox API, and the tool has had only light manual testing against a live
> Dropbox account. Expect rough edges.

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
| `--delete` | Remove local files whose Dropbox original was deleted. Without it, deletions are reported and the local copy is kept. |
| `--dry-run` | Report what would change. Nothing is downloaded, deleted or saved. |
| `--state-dir DIR` | Keep the cursor and manifests in `DIR` instead of `DESTINATION/.dbxdelta`. |
| `--json` | Print the run manifest as JSON instead of text. |

Use `/` as the remote to pull the whole account.

`dbxdelta hash FILE...` prints the Dropbox content hash of local files.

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
instead of using `client_from_env`. It takes the same `delete`, `dry_run` and
`state_dir` options as the command line.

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
- **Verified downloads.** A file is downloaded to a temporary name, hashed with
  Dropbox's block-based SHA-256 scheme, and moved into place only if the hash
  matches. A mismatch raises `HashMismatchError` and leaves any existing copy
  untouched.
- **Safe to rerun.** The cursor is saved after each page of changes is fully
  applied. If a run fails, the next one picks up from the last saved point, and
  files already on disk with the right content are not downloaded again.
- **Expired cursors.** If Dropbox rejects the saved cursor, the folder is listed
  again in full and compared with the saved index, so files deleted in the
  meantime are still reported.

## Limitations

- One destination per Dropbox folder. Pointing an existing destination at a
  different folder is refused; use another destination or `--state-dir`.
- Files Dropbox cannot serve as plain downloads, such as Google Docs, are
  reported as `skipped`.
- A failed download stops the run; there is no per-file retry beyond the
  Dropbox SDK's own.
- Downloads run one at a time.
- Local disk is the only destination. Object stores such as S3 and GCS are
  planned.
- Team folders and team-wide access are not handled specially.

## Development

```bash
uv sync
uv run pytest
uv run ruff check .
```

## Contributing

Contributions are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for how to
set up, test and submit a change, and the
[Code of Conduct](CODE_OF_CONDUCT.md) for how we treat each other. Report
security problems privately, as described in [SECURITY.md](SECURITY.md).
Changes are recorded in [CHANGELOG.md](CHANGELOG.md).

## License

MIT. See [LICENSE](LICENSE).

This project is not affiliated with or endorsed by Dropbox, Inc.
