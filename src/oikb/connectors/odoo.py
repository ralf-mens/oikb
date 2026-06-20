"""Odoo connector — sync articles from the Odoo Knowledge app (Odoo v18).

Reads articles from the ``knowledge.article`` model through Odoo's external
JSON-RPC API and turns each article into a Markdown document.

Auth via ODOO_URL, ODOO_DB, ODOO_USERNAME and ODOO_API_KEY env vars.
ODOO_API_KEY can be a generated API key (Settings → Account Security →
Developer API Keys) or, less securely, the user's password.

Multi-company: restrict which company (or companies) to read articles from
with the ``company=`` source parameter or the ODOO_COMPANIES env var. Companies
may be given by name or by numeric id, comma-separated. When set, the connector
returns articles belonging to those companies plus company-shared articles
(articles with no company), which are visible within every company.
"""

from __future__ import annotations

import hashlib
import html
import itertools
import os
import re

import httpx

from oikb.connectors import BaseConnector, ManifestEntry

KNOWLEDGE_MODEL = "knowledge.article"


class OdooConnector(BaseConnector):
    """Sync articles from the Odoo Knowledge app via JSON-RPC.

    Args:
        companies: Optional list of company names or numeric ids to read
                   articles from. Falls back to the ODOO_COMPANIES env var.
                   When omitted, articles from all accessible companies are
                   synced.
        base_url:  Odoo base URL, or ODOO_URL env var.
        db:        Odoo database name, or ODOO_DB env var.
        username:  Odoo login, or ODOO_USERNAME env var.
        api_key:   Odoo API key or password, or ODOO_API_KEY env var.
    """

    def __init__(
        self,
        companies: list[str] | None = None,
        base_url: str | None = None,
        db: str | None = None,
        username: str | None = None,
        api_key: str | None = None,
    ):
        self._url = (base_url or os.environ.get("ODOO_URL", "")).rstrip("/")
        self._db = db or os.environ.get("ODOO_DB", "")
        self._username = username or os.environ.get("ODOO_USERNAME", "")
        self._api_key = api_key or os.environ.get(
            "ODOO_API_KEY", os.environ.get("ODOO_PASSWORD", "")
        )

        if not self._url:
            raise ValueError("Odoo URL required. Set ODOO_URL env var.")
        if not self._db or not self._username or not self._api_key:
            raise ValueError(
                "Odoo credentials required. Set ODOO_DB, ODOO_USERNAME and "
                "ODOO_API_KEY env vars."
            )

        env_companies = os.environ.get("ODOO_COMPANIES", "")
        if companies is None and env_companies:
            companies = [c.strip() for c in env_companies.split(",") if c.strip()]
        self._companies = companies or []

        self._http = httpx.Client(
            base_url=self._url,
            timeout=60.0,
            headers={"User-Agent": "oikb/odoo"},
        )
        self._uid: int | None = None
        self._company_ids: list[int] | None = None
        self._ids = itertools.count(1)

    # ── Connector interface ──────────────────────────────────────

    def build_manifest(self) -> list[ManifestEntry]:
        """List all Knowledge articles for the configured companies."""
        articles = self._execute(
            KNOWLEDGE_MODEL,
            "search_read",
            [self._article_domain()],
            {
                "fields": ["id", "name", "parent_id", "write_date"],
                "context": self._context(),
            },
        )

        by_id = {a["id"]: a for a in articles}
        entries: list[ManifestEntry] = []
        for article in articles:
            path = self._article_path(article, by_id)
            filename = f"{_slugify(article.get('name'))}-{article['id']}.md"
            checksum = hashlib.sha256(
                f"{article['id']}:{article.get('write_date', '')}".encode()
            ).hexdigest()[:16]
            entries.append(
                ManifestEntry(filename=filename, path=path, checksum=checksum, size=0)
            )
        entries.sort(key=lambda e: e.display_path)
        return entries

    def read_file(self, path: str, filename: str) -> bytes:
        """Fetch one article's body and render it as Markdown."""
        article_id = _id_from_filename(filename)
        records = self._execute(
            KNOWLEDGE_MODEL,
            "read",
            [[article_id], ["name", "body"]],
            {"context": self._context()},
        )
        if not records:
            raise ValueError(f"Odoo article {article_id} not found")
        record = records[0]
        title = record.get("name") or "Untitled"
        body = _html_to_text(record.get("body") or "")
        text = f"# {title}\n\n{body}".strip() + "\n"
        return text.encode("utf-8")

    def close(self) -> None:
        self._http.close()

    # ── Article helpers ──────────────────────────────────────────

    def _article_domain(self) -> list:
        company_ids = self._resolve_company_ids()
        if not company_ids:
            return []
        # Include company-shared articles (company_id == False): they belong to
        # every company and are visible within the selected ones.
        return ["|", ["company_id", "in", company_ids], ["company_id", "=", False]]

    def _article_path(self, article: dict, by_id: dict[int, dict]) -> str:
        """Build a folder path mirroring the article's ancestor hierarchy."""
        names: list[str] = []
        seen: set[int] = set()
        parent = article.get("parent_id")
        while parent and parent[0] in by_id and parent[0] not in seen:
            seen.add(parent[0])
            ancestor = by_id[parent[0]]
            names.append(_slugify(ancestor.get("name")))
            parent = ancestor.get("parent_id")
        return "/".join(reversed(names))

    def _context(self) -> dict:
        company_ids = self._resolve_company_ids()
        if company_ids:
            return {"allowed_company_ids": company_ids}
        return {}

    def _resolve_company_ids(self) -> list[int] | None:
        if self._company_ids is not None:
            return self._company_ids or None
        if not self._companies:
            self._company_ids = []
            return None

        ids: list[int] = []
        names: list[str] = []
        for company in self._companies:
            if company.isdigit():
                ids.append(int(company))
            else:
                names.append(company)

        if names:
            found = self._execute(
                "res.company",
                "search_read",
                [[["name", "in", names]]],
                {"fields": ["id", "name"]},
            )
            found_names = {rec["name"] for rec in found}
            missing = [name for name in names if name not in found_names]
            if missing:
                raise ValueError(
                    "Odoo company not found: " + ", ".join(missing)
                )
            ids.extend(rec["id"] for rec in found)

        self._company_ids = sorted(set(ids))
        return self._company_ids or None

    # ── JSON-RPC plumbing ────────────────────────────────────────

    def _authenticate(self) -> int:
        if self._uid is not None:
            return self._uid
        uid = self._rpc("common", "authenticate", [self._db, self._username, self._api_key, {}])
        if not uid:
            raise ValueError(
                "Odoo authentication failed. Check ODOO_DB, ODOO_USERNAME and "
                "ODOO_API_KEY."
            )
        self._uid = int(uid)
        return self._uid

    def _execute(self, model: str, method: str, args: list, kwargs: dict | None = None):
        uid = self._authenticate()
        return self._rpc(
            "object",
            "execute_kw",
            [self._db, uid, self._api_key, model, method, args, kwargs or {}],
        )

    def _rpc(self, service: str, method: str, args: list):
        payload = {
            "jsonrpc": "2.0",
            "method": "call",
            "params": {"service": service, "method": method, "args": args},
            "id": next(self._ids),
        }
        resp = self._http.post("/jsonrpc", json=payload)
        resp.raise_for_status()
        data = resp.json()
        if "error" in data:
            error = data["error"]
            message = error.get("data", {}).get("message") or error.get("message")
            raise ValueError(f"Odoo RPC error: {message}")
        return data.get("result")


def parse_odoo_source(source: str) -> dict[str, list[str] | None]:
    """Parse ``odoo:`` or ``odoo:?company=Acme,Subsidiary``."""
    raw = source.removeprefix("odoo:")
    companies: list[str] = []
    if "?" in raw:
        query = raw.split("?", 1)[1]
        for param in query.split("&"):
            if "=" not in param:
                continue
            key, value = param.split("=", 1)
            if key in {"company", "companies"} and value:
                companies.extend(c.strip() for c in value.split(",") if c.strip())
    return {"companies": companies or None}


def _slugify(name: str | None) -> str:
    text = (name or "Untitled").strip()
    text = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text[:80] or "Untitled"


def _id_from_filename(filename: str) -> int:
    match = re.search(r"-(\d+)\.md$", filename)
    if not match:
        raise ValueError(f"Cannot extract Odoo article id from {filename!r}")
    return int(match.group(1))


def _html_to_text(body: str) -> str:
    text = re.sub(r"(?i)<\s*br\s*/?>", "\n", body)
    text = re.sub(r"(?i)</\s*(p|div|li|h[1-6]|tr)\s*>", "\n", text)
    text = re.sub(r"<[^>]+>", "", text)
    text = html.unescape(text)
    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()
