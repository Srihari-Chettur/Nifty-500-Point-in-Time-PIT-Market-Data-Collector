"""Environment and Kite Connect credential configuration."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from dotenv import load_dotenv
from kiteconnect import KiteConnect


@dataclass(frozen=True)
class KiteConfig:
    api_key: str
    api_secret: str
    access_token: str


def load_kite_config(root_dir: Path) -> KiteConfig:
    """Load Kite credentials from key.env and .env without hardcoding secrets."""
    for env_name in ("key.env", ".env"):
        env_path = root_dir / env_name
        if env_path.exists():
            load_dotenv(env_path, override=False)

    api_key = os.getenv("KITE_API_KEY", "").strip()
    api_secret = os.getenv("KITE_API_SECRET", "").strip()
    access_token = os.getenv("KITE_ACCESS_TOKEN", "").strip()
    return KiteConfig(
        api_key=api_key,
        api_secret=api_secret,
        access_token=access_token,
    )


def create_kite_client(cfg: KiteConfig, require_access_token: bool = True) -> KiteConnect:
    """Create and validate a KiteConnect client."""
    if not cfg.api_key:
        raise RuntimeError(
            "KITE_API_KEY is not set. Add KITE_API_KEY to key.env or .env."
        )
    kite = KiteConnect(api_key=cfg.api_key)
    if require_access_token:
        if not cfg.access_token:
            login_url = kite.login_url()
            raise RuntimeError(
                "KITE_ACCESS_TOKEN is missing in key.env/.env. "
                f"Authenticate at {login_url} and generate an access token via "
                "'python run_kite_downloader.py --generate-token <request_token>' "
                "(requires KITE_API_SECRET), or set KITE_ACCESS_TOKEN directly."
            )
        kite.set_access_token(cfg.access_token)
    return kite


def generate_access_token(
    root_dir: Path, request_token: str, save_to_env: bool = True
) -> str:
    """Exchange a Kite login request_token for a daily access_token."""
    cfg = load_kite_config(root_dir)
    if not cfg.api_key or not cfg.api_secret:
        raise RuntimeError(
            "Both KITE_API_KEY and KITE_API_SECRET must be set in key.env or .env "
            "to exchange a request_token for an access_token."
        )
    kite = KiteConnect(api_key=cfg.api_key)
    session = kite.generate_session(request_token.strip(), api_secret=cfg.api_secret)
    token: str = session["access_token"]

    if save_to_env:
        env_path = root_dir / "key.env"
        existing = env_path.read_text(encoding="utf-8") if env_path.exists() else ""
        lines = [
            ln
            for ln in existing.splitlines()
            if not ln.strip().startswith("KITE_ACCESS_TOKEN=")
        ]
        lines.append(f"KITE_ACCESS_TOKEN={token}")
        env_path.write_text("\n".join(lines).strip() + "\n", encoding="utf-8")
    return token
