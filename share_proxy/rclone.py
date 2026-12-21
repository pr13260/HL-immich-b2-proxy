"""rclone helpers: pure path/URL functions plus subprocess wrappers.

The proxy drives the ``rclone`` binary directly (``copyto`` / ``link``)
instead of talking to the rclone RC daemon, so no rclone service needs
to be running.
"""

from __future__ import annotations

import asyncio
import logging
import os
import re

from .config import Config

log = logging.getLogger("share_proxy.rclone")


class RcloneError(Exception):
    pass


# ---------------------------------------------------------------------------
# Pure helpers (ported from the former WASM plugin's rclone.ts)
# ---------------------------------------------------------------------------


def split_posix_path(path: str) -> tuple[str, str]:
    """Split an absolute posix path into (dir, base)."""
    normalized = path.rstrip("/")
    idx = normalized.rfind("/")
    if idx < 0:
        return "", normalized
    if idx == 0:
        return "/", normalized[1:]
    return normalized[:idx], normalized[idx + 1 :]


def sanitize_file_name(name: str) -> str:
    """Strip characters that are unsafe in remote paths; keep it non-empty."""
    cleaned: list[str] = []
    for ch in name:
        code = ord(ch)
        if code < 32 or ch in '<>:"|?*\\/':
            cleaned.append("_")
        else:
            cleaned.append(ch)
    result = re.sub(r"\s+", " ", "".join(cleaned)).strip()[:200]
    return result if result else "file"


def remote_path(folder: str | None, asset_id: str, file_name: str) -> str:
    """Deterministic destination path: <folder>/<assetId>/<fileName>."""
    segments: list[str] = []
    if folder:
        segments.extend(part for part in folder.split("/") if part)
    segments.append(asset_id)
    segments.append(sanitize_file_name(file_name))
    return "/".join(segments)


def remote_path_for_key(folder: str | None, object_key: str) -> str:
    """Join the remote folder with a slash-separated object key.

    ``object_key`` is already built from sanitized parts (e.g.
    ``share/<shareKey>`` or ``share/<shareKey>/2.jpg``).
    """
    segments: list[str] = []
    if folder:
        segments.extend(part for part in folder.split("/") if part)
    segments.extend(part for part in object_key.split("/") if part)
    return "/".join(segments)


def apply_url_template(
    template: str, *, remote: str, path: str, folder: str
) -> str:
    """Substitute {remote}, {path} and {folder} in a URL template."""
    values = {"remote": remote, "path": path, "folder": folder}
    return re.sub(
        r"\{(remote|path|folder)\}", lambda m: values[m.group(1)], template
    )


# ---------------------------------------------------------------------------
# Subprocess wrappers
# ---------------------------------------------------------------------------


async def run_rclone(
    cfg: Config, *args: str
) -> tuple[int, str, str]:
    """Run rclone with the given args; return (returncode, stdout, stderr)."""
    cmd = [cfg.rclone_bin, *args]
    log.debug("running: %s", " ".join(cmd))
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=os.environ.copy(),
        )
    except FileNotFoundError as exc:
        raise RcloneError(f"rclone binary not found: {cfg.rclone_bin}") from exc
    try:
        stdout, stderr = await asyncio.wait_for(
            proc.communicate(), timeout=cfg.rclone_timeout_s
        )
    except asyncio.TimeoutError as exc:
        proc.kill()
        try:
            await proc.communicate()
        except Exception:
            pass
        raise RcloneError(
            f"rclone {' '.join(args)} timed out after {cfg.rclone_timeout_s}s"
        ) from exc
    return (
        proc.returncode or 0,
        stdout.decode("utf-8", errors="replace"),
        stderr.decode("utf-8", errors="replace"),
    )


def _truncate(value: str, max_len: int = 300) -> str:
    value = value.strip()
    return value if len(value) <= max_len else value[:max_len] + "..."


async def copyto(cfg: Config, src_path: str, dst_path: str) -> None:
    """Copy a local file onto the rclone remote (``<remote>:<dst_path>``)."""
    target = f"{cfg.rclone_remote}{dst_path}"
    rc, _out, err = await run_rclone(cfg, "copyto", src_path, target)
    if rc != 0:
        raise RcloneError(
            f"copyto {src_path} -> {target} failed (rc={rc}): {_truncate(err)}"
        )


async def link(cfg: Config, dst_path: str) -> str | None:
    """Create/retrieve a public link; return None when unsupported."""
    target = f"{cfg.rclone_remote}{dst_path}"
    args = ["link", target]
    if cfg.rclone_expire:
        args.extend(["--expire", cfg.rclone_expire])
    rc, out, err = await run_rclone(cfg, *args)
    if rc != 0:
        log.info("rclone link not available for %s: %s", target, _truncate(err))
        return None
    lines = [line.strip() for line in out.splitlines() if line.strip()]
    if not lines:
        log.info("rclone link returned no URL for %s", target)
        return None
    return lines[-1]
