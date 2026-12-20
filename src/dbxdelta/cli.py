"""Command-line interface."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence

import requests
from dropbox.exceptions import DropboxException

from . import __version__
from .auth import CredentialsError, authorize_interactively, client_from_env
from .hashing import content_hash
from .pull import DEFAULT_RETRIES, DEFAULT_WORKERS, UNCHANGED, HashMismatchError, pull
from .state import StateError
from .stores import StoreError


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dbxdelta",
        description="Incremental, verified ingestion of Dropbox folders.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    commands = parser.add_subparsers(dest="command", required=True)

    pull_cmd = commands.add_parser(
        "pull", help="copy what changed in a Dropbox folder to a directory or object store"
    )
    pull_cmd.add_argument("remote", help='Dropbox folder, for example /Reports ("/" for all)')
    pull_cmd.add_argument(
        "destination", help="local directory or fsspec URL (for example s3://bucket/prefix)"
    )
    pull_cmd.add_argument(
        "--delete",
        action="store_true",
        help="remove stored files whose Dropbox original was deleted",
    )
    pull_cmd.add_argument(
        "--dry-run", action="store_true", help="report what would change; change nothing"
    )
    pull_cmd.add_argument(
        "--state-dir",
        help="local directory for the cursor and manifests (default: DESTINATION/.dbxdelta)",
    )
    pull_cmd.add_argument(
        "--workers",
        type=int,
        default=DEFAULT_WORKERS,
        help=f"files to transfer at once (default: {DEFAULT_WORKERS})",
    )
    pull_cmd.add_argument(
        "--retries",
        type=int,
        default=DEFAULT_RETRIES,
        help=f"extra attempts for a file after a transient failure (default: {DEFAULT_RETRIES})",
    )
    pull_cmd.add_argument(
        "--json", action="store_true", help="print the run manifest as JSON instead of text"
    )

    hash_cmd = commands.add_parser("hash", help="print the Dropbox content hash of local files")
    hash_cmd.add_argument("files", nargs="+")

    auth_cmd = commands.add_parser("auth", help="obtain a refresh token for unattended runs")
    auth_cmd.add_argument("--app-key", required=True, help="your Dropbox app's key")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "pull":
            return _pull(args)
        if args.command == "hash":
            return _hash(args)
        return _auth(args)
    except CredentialsError as exc:
        print(f"dbxdelta: {exc}", file=sys.stderr)
        return 2
    except (
        HashMismatchError,
        StateError,
        StoreError,
        DropboxException,
        requests.exceptions.RequestException,
        OSError,
        ValueError,
    ) as exc:
        print(f"dbxdelta: {exc}", file=sys.stderr)
        return 1


def _pull(args: argparse.Namespace) -> int:
    client = client_from_env()
    result = pull(
        client,
        args.remote,
        args.destination,
        state_dir=args.state_dir,
        delete=args.delete,
        dry_run=args.dry_run,
        workers=args.workers,
        retries=args.retries,
    )
    if args.json:
        print(json.dumps(result.to_dict(), indent=2))
        return 0
    for entry in result.entries:
        if entry.action == UNCHANGED:
            continue
        suffix = f"  ({entry.reason})" if entry.reason else ""
        print(f"{entry.action:<9} {entry.path}{suffix}")
    counts = result.counts
    summary = ", ".join(f"{count} {action}" for action, count in counts.items())
    prefix = "dry run: " if result.dry_run else ""
    print(f"{prefix}{summary}")
    if result.downloaded_files:
        print(f"downloaded {result.downloaded_files} files, {result.downloaded_bytes:,} bytes")
    if result.manifest_path:
        print(f"manifest: {result.manifest_path}")
    return 0


def _hash(args: argparse.Namespace) -> int:
    for name in args.files:
        print(f"{content_hash(name)}  {name}")
    return 0


def _auth(args: argparse.Namespace) -> int:
    token = authorize_interactively(args.app_key)
    print("\nSet these before running `dbxdelta pull`:")
    print(f"  export DROPBOX_APP_KEY={args.app_key}")
    print(f"  export DROPBOX_REFRESH_TOKEN={token}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
