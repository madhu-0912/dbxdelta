"""Pull a Dropbox folder on a schedule and handle only the files that changed.

Run it from cron, for example every morning at 06:00:

    0 6 * * *  cd /srv/reports && /srv/venv/bin/python cron_pull.py

Needs DROPBOX_APP_KEY and DROPBOX_REFRESH_TOKEN in the environment
(see "Credentials" in the README).
"""

from __future__ import annotations

import sys
from pathlib import Path

from dbxdelta import client_from_env, pull

DROPBOX_FOLDER = "/Reports"
DESTINATION = Path("data")


def process(path: Path) -> None:
    """Replace this with your own work: load to a database, parse, convert."""
    print(f"processing {path} ({path.stat().st_size:,} bytes)")


def main() -> int:
    result = pull(client_from_env(), DROPBOX_FOLDER, DESTINATION)

    for entry in result.entries:
        if entry.action in ("added", "modified"):
            process(DESTINATION / entry.local_path)
        elif entry.action == "deleted":
            print(f"deleted in Dropbox: {entry.path}")

    print(result.counts)
    return 0


if __name__ == "__main__":
    sys.exit(main())
