"""
Shared base classes and utilities for all data sources.
Avoids circular imports between scraper_engine.py and global_sources.py
"""
import asyncio
import hashlib
import json
import os
import re
import time
import logging
from datetime import datetime
from typing import Dict, List, Any, Optional, Set
from urllib.parse import quote

import httpx

from memory_store import memory

logger = logging.getLogger(__name__)

FREE_EMAIL_DOMAINS = {
    "gmail.com", "yahoo.com", "hotmail.com", "outlook.com", "aol.com",
    "mail.com", "protonmail.com", "zoho.com", "yandex.com", "icloud.com",
    "live.com", "msn.com", "me.com", "hey.com", "tutanota.com", "gmx.com",
}
C_LEVEL_KW = ["ceo", "cto", "cmo", "cfo", "coo", "founder", "co-founder", "owner", "president", "chief", "partner"]
VP_KW = ["vp", "vice president", "director", "head of", "principal", "lead"]
MGR_KW = ["manager", "supervisor", "team lead"]


class SmartRateLimiter:
    def __init__(self):
        self.state: Dict[str, dict] = {}

    def hit(self, source: str, status: int = 429):
        if source not in self.state:
            self.state[source] = {"delay": 0.2, "consecutive_429": 0, "disabled": False}
        self.state[source]["consecutive_429"] += 1
        self.state[source]["delay"] = min(0.2 + self.state[source]["consecutive_429"] * 2.0, 30.0)
        memory.record_rate_limit(source)
        if self.state[source]["consecutive_429"] >= 5:
            self.state[source]["disabled"] = True

    def ok(self, source: str):
        if source not in self.state:
            self.state[source] = {"delay": 0.1, "consecutive_429": 0, "disabled": False}
        self.state[source]["consecutive_429"] = max(0, self.state[source]["consecutive_429"] - 1)
        self.state[source]["delay"] = max(0.05, self.state[source]["delay"] - 0.1)

    def is_disabled(self, source: str) -> bool:
        return self.state.get(source, {}).get("disabled", False)

    async def wait(self, source: str):
        d = self.state.get(source, {}).get("delay", 0.1)
        if d > 0:
            await asyncio.sleep(d)


rate_limiter = SmartRateLimiter()


async def safe_get(client: httpx.AsyncClient, url: str, source: str, headers: dict = None, timeout: int = 20) -> Optional[httpx.Response]:
    await rate_limiter.wait(source)
    try:
        hdrs = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
        if headers:
            hdrs.update(headers)
        r = await client.get(url, headers=hdrs, timeout=timeout, follow_redirects=True)
        if r.status_code == 200:
            rate_limiter.ok(source)
            return r
        elif r.status_code in (429, 403):
            rate_limiter.hit(source, r.status_code)
            if r.status_code == 403:
                logger.warning(f"[{source}] 403 forbidden — likely rate limited.")
            return None
        else:
            rate_limiter.ok(source)
            return None
    except Exception:
        return None


class Source:
    def __init__(self, name: str, enabled: bool = True):
        self.name = name
        self.enabled = enabled

    async def fetch(self, client: httpx.AsyncClient, query: str) -> List[dict]:
        raise NotImplementedError

    def parse(self, raw_data: Any) -> List[dict]:
        raise NotImplementedError


def detect_seniority(title: str) -> str:
    tl = title.lower()
    if any(k in tl for k in C_LEVEL_KW):
        return "c_level"
    if any(k in tl for k in VP_KW):
        return "vp"
    if any(k in tl for k in MGR_KW):
        return "manager"
    return "senior"


def score_lead(lead: dict) -> int:
    s = 0
    email = (lead.get("email") or "").strip().lower()
    if email and "@" in email:
        s += 15
        domain = email.split("@")[1]
        if domain not in FREE_EMAIL_DOMAINS:
            s += 15
    else:
        return 0

    name = (lead.get("name") or "").strip()
    if name and len(name) > 2:
        s += 5

    phone = (lead.get("phone") or "").strip()
    if phone:
        digits = re.sub(r"\D", "", phone)
        if 7 <= len(digits) <= 15:
            s += 10

    company = (lead.get("company") or "").strip()
    if company and len(company) > 2:
        s += 20
    else:
        return 0

    title = (lead.get("title") or "").strip()
    if title:
        if any(k in title.lower() for k in C_LEVEL_KW):
            s += 30
        elif any(k in title.lower() for k in VP_KW):
            s += 20
        elif any(k in title.lower() for k in MGR_KW):
            s += 15
        else:
            s += 5
    else:
        return 0

    location = (lead.get("location") or "").strip()
    if location and len(location) > 2:
        s += 10

    website = (lead.get("website") or "").strip()
    if website and website.startswith("http"):
        s += 10

    return min(s, 100)


def get_domain(email: str) -> str:
    if "@" in email:
        return email.split("@")[1].strip().lower()
    return ""


def extract_email_from_text(text: str) -> Optional[str]:
    found = re.findall(r"[\w\.\-+]+@[\w\.\-]+\.\w{2,}", str(text))
    for e in found:
        e = e.lower().strip()
        domain = e.split("@")[1]
        skip = {"example.com", "gmail.com", "yahoo.com", "hotmail.com", "outlook.com", "aol.com",
                "mail.com", "protonmail.com", "zoho.com", "yandex.com", "icloud.com",
                "google.com", "facebook.com", "twitter.com", "linkedin.com", "github.com",
                "youtube.com", "reddit.com", "medium.com", "wikipedia.org", "quora.com"}
        if domain not in skip and not e.endswith((".png", ".jpg", ".gif", ".css", ".js", ".svg")):
            return e
    return None


def normalize_lead(raw: dict, source: str, query: str = "") -> dict:
    name = raw.get("name") or raw.get("login") or raw.get("full_name") or raw.get("username") or ""
    email = raw.get("email") or ""
    if not email:
        email = extract_email_from_text(raw.get("bio", "") or raw.get("description", "") or "") or ""
    company = raw.get("company") or raw.get("organization") or ""
    location = raw.get("location") or ""
    title = raw.get("title") or raw.get("headline") or raw.get("bio", "")[:200] or ""
    website = raw.get("blog") or raw.get("website") or raw.get("html_url") or raw.get("url") or ""

    if isinstance(name, str):
        name = " ".join(name.split())[:200]
    if isinstance(company, str):
        company = company.strip().lstrip("@").strip()[:200]
    if isinstance(title, str):
        title = title.strip()[:300]
    if isinstance(email, str):
        email = email.strip().lower()
    if isinstance(location, str):
        location = location.strip()[:200]
    if isinstance(website, str):
        website = website.strip()[:500]

    return {
        "name": name,
        "email": email,
        "company": company,
        "title": title,
        "location": location,
        "website": website,
        "source": source,
        "query": query,
        "score": 0,
    }


def make_lead_id(lead: dict) -> str:
    raw = "|".join([
        (lead.get("email") or "").lower(),
        re.sub(r"\D", "", lead.get("phone") or ""),
        (lead.get("name") or "").lower(),
        (lead.get("company") or "").lower(),
    ])
    return hashlib.md5(raw.encode()).hexdigest()
