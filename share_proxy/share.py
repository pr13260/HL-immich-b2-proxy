"""Share orchestration: fetch asset metadata, push via rclone, build URL."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Mapping
from urllib.parse import quote

import aiohttp

from . import rclone as rc
from .config import Config

log = logging.getLogger("share_proxy.share")

# Headers forwarded from the incoming Immich request when calling Immich
# back (asset/album lookups) so the user's session/auth is preserved.
AUTH_HEADER_NAMES = ("Authorization", "Cookie", "X-Api-Key")


class ShareError(Exception):
    """Fatal share failure - the share request must not be forwarded."""


class ValidationError(ShareError):
    """Bad request from the client (maps to HTTP 400)."""


@dataclass(frozen=True)
class ShareResult:
    asset_id: str
    remote_path: str
    url: str
    object_key: str


def auth_headers(request_headers: Mapping[str, str]) -> dict[str, str]:
    """Pick the auth-related headers out of an incoming request."""
    lowered = {name.lower(): name for name in request_headers}
    out: dict[str, str] = {}
    for name in AUTH_HEADER_NAMES:
        source = lowered.get(name.lower())
        if source is not None:
            out[name] = request_headers[source]
    return out


def merge_description(existing: str | None, urls: list[str]) -> str:
    """Append share URLs to an existing description (never overwrite)."""
    existing = existing or ""
    if len(urls) == 1:
        block = f"Share URL: {urls[0]}"
    else:
        block = "Share URLs:\n" + "\n".join(f"- {url}" for url in urls)
    if existing:
        return f"{existing}\n\n---\n{block}"
    return block


def derive_object_key(
    share_key: str, file_name: str, used: set[str], index: int
) -> str:
    """Object key keeping the asset's original file name.

    ``share/<shareKey>/<file>`` - the extension drives the remote's
    metadata (content type, download name). ``used`` collects the name
    segments already taken within this share; collisions get a numeric
    prefix.
    """
    base = rc.sanitize_file_name(file_name)
    name = base
    n = index + 1
    while name in used:
        name = f"{n}_{base}"
        n += 1
    used.add(name)
    return f"share/{share_key}/{name}"


def derive_share_key(share_key: str, object_key: str) -> str:
    """Rewrite the share response ``key`` to the uploaded object's path.

    ``{external}/share/{key}`` must resolve to ``share/<shareKey>/<file>``:
    Immich contributes the ``share/`` prefix, so the key is
    ``<shareKey>/<file>`` with the file name percent-encoded (Immich
    inserts the key into the URL raw).
    """
    name = object_key.rsplit("/", 1)[-1]
    return f"{share_key}/{quote(name, safe='')}"


def public_url(cfg: Config, object_key: str) -> str:
    """Deterministic anonymous-download URL for an object on an S3 base."""
    return f"{cfg.s3_public_base.rstrip('/')}/{quote(object_key, safe='/')}"


async def _fetch_json(
    session: aiohttp.ClientSession,
    cfg: Config,
    headers: Mapping[str, str],
    path: str,
) -> Any:
    url = f"{cfg.immich_upstream}{path}"
    # Plain JSON please - the session does not auto-decompress.
    fetch_headers = {**headers, "Accept-Encoding": "identity"}
    try:
        async with session.get(url, headers=fetch_headers) as resp:
            if resp.status != 200:
                raise ShareError(f"GET {path} -> HTTP {resp.status}")
            return await resp.json()
    except aiohttp.ClientError as exc:
        raise ShareError(f"GET {path} failed: {exc}") from exc


async def resolve_asset_ids(
    session: aiohttp.ClientSession,
    cfg: Config,
    headers: Mapping[str, str],
    body: Mapping[str, Any],
) -> list[str]:
    """Resolve the asset ids from a shared-link create payload.

    Supports ``assetIds`` directly, or an ``albumId`` whose album assets
    are looked up from the Immich API.
    """
    raw = body.get("assetIds")
    if isinstance(raw, list) and raw:
        asset_ids = [str(item) for item in raw]
    elif body.get("albumId"):
        album_id = quote(str(body["albumId"]), safe="")
        album = await _fetch_json(session, cfg, headers, f"/api/albums/{album_id}")
        asset_ids = [
            str(asset["id"])
            for asset in album.get("assets", [])
            if isinstance(asset, dict) and asset.get("id")
        ]
        if not asset_ids:
            raise ValidationError("album has no assets")
    else:
        asset_ids = []

    if len(asset_ids) > cfg.max_assets:
        raise ValidationError(
            f"too many assets: {len(asset_ids)} > MAX_ASSETS ({cfg.max_assets})"
        )
    return asset_ids


async def _fetch_asset(
    session: aiohttp.ClientSession,
    cfg: Config,
    headers: Mapping[str, str],
    asset_id: str,
) -> tuple[str, str]:
    """Return ``(original_path, file_name)`` for one asset."""
    asset = await _fetch_json(
        session, cfg, headers, f"/api/assets/{quote(str(asset_id), safe='')}"
    )
    if not isinstance(asset, dict):
        raise ShareError(f"asset {asset_id}: unexpected API response")

    original_path = asset.get("originalPath") or ""
    if not original_path:
        raise ShareError(f"asset {asset_id}: missing originalPath")
    file_name = asset.get("originalFileName") or "file"
    return original_path, file_name


async def _build_url(cfg: Config, dst: str, object_key: str) -> str:
    """Public URL for an uploaded object.

    With ``S3_PUBLIC_BASE`` the URL is deterministic (anonymous S3 GET, no
    rclone round-trip); otherwise fall back to ``rclone link`` and finally
    ``URL_TEMPLATE``.
    """
    if cfg.s3_public_base:
        return public_url(cfg, object_key)

    url = await rc.link(cfg, dst)
    if not url and cfg.url_template:
        url = rc.apply_url_template(
            cfg.url_template,
            remote=cfg.rclone_remote,
            path=dst,
            folder=cfg.rclone_folder,
        )
    if not url:
        raise ShareError(
            f"rclone link failed for {cfg.rclone_remote}{dst} "
            "and no URL_TEMPLATE is configured"
        )
    return url


async def push_share_assets(
    session: aiohttp.ClientSession,
    cfg: Config,
    headers: Mapping[str, str],
    asset_ids: list[str],
    share_key: str,
) -> list[ShareResult]:
    """Upload every asset of a share under ``share/<shareKey>/``.

    File names are preserved (``share/<shareKey>/<originalFileName>``) so
    the remote keeps proper metadata; duplicate names within one share
    get a numeric prefix. Raises ``ShareError`` if any asset fails
    (all-or-nothing - the caller rolls the share back so the user can
    retry cleanly).
    """
    results: list[ShareResult] = []
    errors: list[str] = []
    used: set[str] = set()
    for index, asset_id in enumerate(asset_ids):
        try:
            original_path, file_name = await _fetch_asset(
                session, cfg, headers, asset_id
            )
            object_key = derive_object_key(share_key, file_name, used, index)
            dst = rc.remote_path_for_key(cfg.rclone_folder, object_key)
            try:
                await rc.copyto(cfg, original_path, dst)
            except rc.RcloneError as exc:
                raise ShareError(str(exc)) from exc
            url = await _build_url(cfg, dst, object_key)
            results.append(
                ShareResult(
                    asset_id=str(asset_id),
                    remote_path=dst,
                    url=url,
                    object_key=object_key,
                )
            )
        except ShareError as exc:
            errors.append(str(exc))
    if errors:
        raise ShareError("; ".join(errors))
    return results


async def patch_share_description(
    session: aiohttp.ClientSession,
    cfg: Config,
    headers: Mapping[str, str],
    share_id: str,
    description: str,
    slug: str | None,
) -> None:
    """PATCH the share description back into Immich after the push.

    ``slug`` is re-sent explicitly: Immich's update maps an omitted slug to
    ``null``, which would wipe a custom slug.
    """
    url = f"{cfg.immich_upstream}/api/shared-links/{quote(share_id, safe='')}"
    fetch_headers = {**headers, "Accept-Encoding": "identity"}
    payload = {"description": description, "slug": slug}
    try:
        async with session.patch(
            url, headers=fetch_headers, json=payload
        ) as resp:
            if resp.status != 200:
                raise ShareError(
                    f"PATCH shared-links/{share_id} -> HTTP {resp.status}"
                )
    except aiohttp.ClientError as exc:
        raise ShareError(f"PATCH shared-links/{share_id} failed: {exc}") from exc


async def delete_share(
    session: aiohttp.ClientSession,
    cfg: Config,
    headers: Mapping[str, str],
    share_id: str,
) -> None:
    """Best-effort rollback of a share whose push failed."""
    url = f"{cfg.immich_upstream}/api/shared-links/{quote(share_id, safe='')}"
    fetch_headers = {**headers, "Accept-Encoding": "identity"}
    try:
        async with session.delete(url, headers=fetch_headers) as resp:
            if resp.status >= 400:
                log.warning(
                    "rollback DELETE shared-links/%s -> HTTP %s",
                    share_id,
                    resp.status,
                )
    except (aiohttp.ClientError, TimeoutError) as exc:
        log.warning("rollback DELETE shared-links/%s failed: %s", share_id, exc)
