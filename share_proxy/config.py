import os
from dataclasses import dataclass
from typing import Mapping

DEFAULT_UPSTREAM = "http://127.0.0.1:2283"
DEFAULT_PORT = 9000


class ConfigError(Exception):
    pass


def _get_bool(env: Mapping[str, str], name: str, default: bool) -> bool:
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _get_float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from exc


def _get_int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc


def _opt(env: Mapping[str, str], name: str) -> str | None:
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return None
    return raw.strip()


@dataclass(frozen=True)
class Config:
    immich_upstream: str
    rclone_remote: str
    rclone_folder: str
    rclone_bin: str
    rclone_expire: str | None
    rclone_timeout_s: float
    url_template: str | None
    share_webhook_url: str | None
    max_assets: int
    inject_description: bool
    proxy_host: str
    proxy_port: int
    s3_public_base: str = ""
    tls_cert: str | None = None
    tls_key: str | None = None


def load_config(env: Mapping[str, str] | None = None) -> Config:
    env = os.environ if env is None else env

    remote = _opt(env, "RCLONE_REMOTE")
    if remote is None:
        raise ConfigError(
            "RCLONE_REMOTE is required (the rclone remote name, e.g. 'gdrive')"
        )
    if not remote.endswith(":"):
        remote += ":"

    upstream = (_opt(env, "IMMICH_UPSTREAM") or DEFAULT_UPSTREAM).rstrip("/")

    max_assets = _get_int(env, "MAX_ASSETS", 20)
    if max_assets < 1:
        raise ConfigError("MAX_ASSETS must be >= 1")

    tls_cert = _opt(env, "TLS_CERT")
    tls_key = _opt(env, "TLS_KEY")
    if bool(tls_cert) != bool(tls_key):
        raise ConfigError("TLS_CERT and TLS_KEY must be set together")

    return Config(
        immich_upstream=upstream,
        rclone_remote=remote,
        rclone_folder=(_opt(env, "RCLONE_FOLDER") or "immich-shares").strip("/"),
        rclone_bin=_opt(env, "RCLONE_BIN") or "rclone",
        rclone_expire=_opt(env, "RCLONE_EXPIRE"),
        rclone_timeout_s=_get_float(env, "RCLONE_TIMEOUT_S", 120.0),
        url_template=_opt(env, "URL_TEMPLATE"),
        share_webhook_url=_opt(env, "SHARE_WEBHOOK_URL"),
        max_assets=max_assets,
        inject_description=_get_bool(env, "INJECT_DESCRIPTION", True),
        proxy_host=_opt(env, "PROXY_HOST") or "0.0.0.0",
        proxy_port=_get_int(env, "PROXY_PORT", DEFAULT_PORT),
        s3_public_base=(_opt(env, "S3_PUBLIC_BASE") or "").rstrip("/"),
        tls_cert=tls_cert,
        tls_key=tls_key,
    )
