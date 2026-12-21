"""Render Wrangler's deployment config from the shared public-domain setting."""

import json
import os
from pathlib import Path
import re
import sys
from urllib.parse import urlsplit

# Keep this usable by npm with only Python's standard library installed.
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from spicy_regs.public_url import resolve_domain, resolve_r2_base_url  # noqa: E402


ALLOWED_PUBLIC_POINTER_ORIGINS = frozenset({"https://data.spicygov.ai"})


def _validate_https_json_pointer(name: str, raw: str, *, allowed_origins: frozenset[str] | None = None) -> str:
    value = raw.strip()
    if not value:
        return ""
    parsed = urlsplit(value)
    path_parts = parsed.path.split("/")
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or "@" in parsed.netloc
        or parsed.query
        or parsed.fragment
        or "%" in parsed.path
        or any(part in (".", "..") for part in path_parts)
        or not parsed.path.endswith(".json")
        or any(ch in value for ch in ("'", "\\", "\x00", "\n", "\r", " ", "\t"))
    ):
        raise ValueError(
            f"{name} must be a clean absolute HTTPS URL to a JSON pointer without credentials or path traversal"
        )
    if allowed_origins is not None:
        origin = f"{parsed.scheme.lower()}://{parsed.netloc.lower()}"
        if origin not in allowed_origins:
            allowed = ", ".join(sorted(allowed_origins))
            raise ValueError(f"{name} origin {origin!r} is not in the HTTPS allowlist ({allowed})")
    return value


def render_config() -> str:
    template = (ROOT / "deploy/cloudflare/wrangler.template.jsonc").read_text(encoding="utf-8")
    guide_url = os.environ.get("MCP_GUIDE_URL", "").strip()
    if guide_url:
        parsed = urlsplit(guide_url)
        if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
            raise ValueError("MCP_GUIDE_URL must be an absolute HTTPS URL without credentials")
    fec_insights_url = _validate_https_json_pointer(
        "SPICYGOV_FEC_INSIGHTS_URL",
        os.environ.get("SPICYGOV_FEC_INSIGHTS_URL", ""),
    )
    spicyentities_url = _validate_https_json_pointer(
        "SPICYENTITIES_PUBLICATION_URL",
        os.environ.get("SPICYENTITIES_PUBLICATION_URL", ""),
        allowed_origins=ALLOWED_PUBLIC_POINTER_ORIGINS,
    )
    publication_pin = os.environ.get("SPICYENTITIES_RESOLVER_PUBLICATION_SHA256", "").strip()
    seal_pin = os.environ.get("SPICYENTITIES_RESOLVER_SEAL_SHA256", "").strip()
    if (publication_pin or seal_pin) and not all(re.fullmatch(r"[0-9a-f]{64}", p) for p in (publication_pin, seal_pin)):
        raise ValueError("Supply both SpicyEntities resolver pins as lowercase SHA-256 digests or omit both")
    witness_profiles_url = _validate_https_json_pointer(
        "SPICYGOV_WITNESS_PROFILES_URL",
        os.environ.get("SPICYGOV_WITNESS_PROFILES_URL", ""),
        allowed_origins=ALLOWED_PUBLIC_POINTER_ORIGINS,
    )
    for token, value in {
        "SPICYREGS_DOMAIN": resolve_domain(),
        "R2_PUBLIC_URL": resolve_r2_base_url(),
        "MCP_GUIDE_URL": guide_url,
        "SPICYGOV_FEC_INSIGHTS_URL": fec_insights_url,
        "SPICYENTITIES_PUBLICATION_URL": spicyentities_url,
        "SPICYENTITIES_RESOLVER_PUBLICATION_SHA256": publication_pin,
        "SPICYENTITIES_RESOLVER_SEAL_SHA256": seal_pin,
        "SPICYGOV_WITNESS_PROFILES_URL": witness_profiles_url,
    }.items():
        template = template.replace("{{ " + token + " }}", json.dumps(value)[1:-1])
    return template


if __name__ == "__main__":
    target = ROOT / "deploy/cloudflare/wrangler.jsonc"
    target.write_text(render_config(), encoding="utf-8")
    print(f"Configured MCP at https://mcp.{resolve_domain()}")
