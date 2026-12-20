# Contributing to dbxdelta

Thanks for your interest in improving dbxdelta. Bug reports, fixes,
documentation and feature ideas are all welcome.

By taking part you agree to follow the [Code of Conduct](CODE_OF_CONDUCT.md).

## Reporting bugs and asking for features

- Search the [existing issues](https://github.com/madhu-0912/dbxdelta/issues)
  first.
- Open a new issue using the bug or feature template.
- For a bug, include the dbxdelta version, your Python version and operating
  system, the command or code you ran, and the full output.
- **Never paste a Dropbox token, app secret or private file name into an
  issue.** Redact them.
- Report security problems privately. See [SECURITY.md](SECURITY.md).

## Setting up

You need Python 3.11 or newer and [uv](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/madhu-0912/dbxdelta
cd dbxdelta
uv sync
```

## Making a change

1. For anything larger than a small fix, open an issue first so the approach
   can be agreed before you spend time on it.
2. Fork the repository and create a branch from `main`.
3. Make the change, with tests. The tests use the in-memory Dropbox fake in
   `tests/conftest.py`, so they need no account or network access.
4. Run the same checks CI runs:

   ```bash
   uv run ruff format .
   uv run ruff check .
   uv run mypy
   uv run pytest
   ```

5. Add a line to the "Unreleased" section of [CHANGELOG.md](CHANGELOG.md) if
   users would notice the change.
6. Open a pull request that explains what changed and why.

## Guidelines

- Keep pull requests focused on one change.
- dbxdelta only reads from Dropbox. Changes that write to, move or delete
  files in a user's Dropbox are out of scope.
- New runtime dependencies need a good reason; the only one today is the
  official `dropbox` SDK.
- Changes to the manifest or state file format must stay readable by existing
  users, or bump the format's `version` field.

## Licensing

dbxdelta is released under the [MIT License](LICENSE). By submitting a
contribution you agree that it is licensed under the same terms, and you
confirm that you have the right to submit it (for example, that it is not
your employer's proprietary code).
