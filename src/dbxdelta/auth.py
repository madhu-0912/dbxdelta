"""Building a Dropbox client from credentials."""

from __future__ import annotations

import os
from collections.abc import Mapping

import dropbox

SCOPES = ["files.metadata.read", "files.content.read"]


class CredentialsError(Exception):
    """No usable Dropbox credentials were found."""


def client_from_env(env: Mapping[str, str] | None = None) -> dropbox.Dropbox:
    """Build a client from environment variables.

    Uses ``DROPBOX_REFRESH_TOKEN`` with ``DROPBOX_APP_KEY`` (and
    ``DROPBOX_APP_SECRET`` if the app has one) when present, which suits
    unattended runs because the SDK renews access tokens itself. Otherwise
    falls back to a short-lived ``DROPBOX_ACCESS_TOKEN``.
    """
    env = os.environ if env is None else env
    refresh = env.get("DROPBOX_REFRESH_TOKEN")
    app_key = env.get("DROPBOX_APP_KEY")
    if refresh and app_key:
        return dropbox.Dropbox(
            oauth2_refresh_token=refresh,
            app_key=app_key,
            app_secret=env.get("DROPBOX_APP_SECRET") or None,
        )
    access = env.get("DROPBOX_ACCESS_TOKEN")
    if access:
        return dropbox.Dropbox(oauth2_access_token=access)
    raise CredentialsError(
        "no Dropbox credentials found: set DROPBOX_REFRESH_TOKEN and DROPBOX_APP_KEY, "
        "or DROPBOX_ACCESS_TOKEN"
    )


def authorize_interactively(app_key: str) -> str:
    """Run Dropbox's copy-and-paste OAuth flow and return a refresh token."""
    flow = dropbox.DropboxOAuth2FlowNoRedirect(
        app_key, use_pkce=True, token_access_type="offline", scope=SCOPES
    )
    print("1. Open this URL and allow access:")
    print(f"   {flow.start()}")
    code = input("2. Paste the authorization code here: ").strip()
    return str(flow.finish(code).refresh_token)
