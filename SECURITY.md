# Security Policy

## Supported versions

dbxdelta is in alpha. Security fixes are made to the latest release only.

## Reporting a vulnerability

Please do not report security problems in public issues, pull requests or
discussions.

Report them privately through GitHub:
<https://github.com/madhu-0912/dbxdelta/security/advisories/new>

Include what you found, how to reproduce it, and the version affected. You
should get a first response within seven days. Once a fix is released, the
advisory is published and you are credited unless you ask not to be.

## What counts

Examples of problems worth reporting:

- A way for file names or metadata from Dropbox to make dbxdelta write
  outside the destination directory.
- Tokens or app secrets being written to logs, manifests or state files.
- A downloaded file being accepted without matching Dropbox's content hash.

## Handling your own credentials

dbxdelta reads Dropbox tokens from environment variables and never stores
them. Keep them out of source control, issues and logs. If a token is exposed,
revoke it from your app's page at <https://www.dropbox.com/developers/apps> or
under "Connected apps" in your Dropbox account settings.
