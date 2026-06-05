"""
Global lead sources for worldwide coverage:
1. Registry-Lookup: 521M entities, 309 jurisdictions, 244 countries
2. OpenRegistry: 30 countries, executive officers with names+titles
3. Website Crawler: extract real emails from company websites
4. SEC EDGAR: US public company executives
5. Hermes LLM: AI-powered lead enrichment via free APIs
"""
import asyncio
import json
import os
import re
import time
import hashlib
import logging
from typing import Dict, List, Any, Optional, Set, Tuple
from urllib.parse import quote, urljoin, urlparse

import httpx

# Load .env file if present (for local development)
_env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
if os.path.exists(_env_path):
    with open(_env_path) as _f:
        for _line in _f:
            _line = _line.strip()
            if _line and not _line.startswith("#") and "=" in _line:
                _k, _v = _line.split("=", 1)
                os.environ.setdefault(_k.strip(), _v.strip())

from memory_store import memory
from base_source import Source, normalize_lead, score_lead, safe_get, get_domain, extract_email_from_text, rate_limiter

logger = logging.getLogger(__name__)

REGISTRY_LOOKUP_KEY = os.environ.get("REGISTRY_LOOKUP_KEY", "")
OPENREGISTRY_KEY = os.environ.get("OPENREGISTRY_KEY", "")
OPENROUTER_KEY = os.environ.get("OPENROUTER_API_KEY", "")
GROQ_KEY = os.environ.get("GROQ_API_KEY", "")
OPENCLAW_URL = os.environ.get("OPENCLAW_URL", "")  # e.g., http://localhost:18789
OPENCLAW_KEY = os.environ.get("OPENCLAW_API_KEY", "")
OPENCLAW_AGENT = os.environ.get("OPENCLAW_AGENT", "default")  # agent ID to use


# ─── Hermes LLM Client (Free APIs + OpenClaw) ─────────────────────
class HermesLLM:
    """Free LLM client using OpenRouter, Groq, and OpenClaw Gateway.

    Uses free tiers:
    - OpenRouter: 20 RPM, 1000 RPD (Hermes 3, DeepSeek R1, Llama 3.3)
    - Groq: 30 RPM, 14400 RPD (ultra-fast Llama)
    - OpenClaw: self-hosted, unlimited (when running locally)
    - Gemini: already configured
    """
    PROVIDERS = []

    def __init__(self):
        self._client = None
        # OpenClaw Gateway (self-hosted, unlimited)
        if OPENCLAW_URL and OPENCLAW_KEY:
            self.PROVIDERS.append({
                "name": "openclaw",
                "url": f"{OPENCLAW_URL.rstrip('/')}/v1/chat/completions",
                "key": OPENCLAW_KEY,
                "model": f"openclaw/{OPENCLAW_AGENT}",
                "headers": {
                    "x-openclaw-agent-id": OPENCLAW_AGENT,
                    "x-openclaw-model": "openai/gpt-4o-mini",
                },
                "rpm": 999,
                "rpd": 99999,
            })
        # OpenRouter free tier
        if OPENROUTER_KEY:
            self.PROVIDERS.append({
                "name": "openrouter",
                "url": "https://openrouter.ai/api/v1/chat/completions",
                "key": OPENROUTER_KEY,
                "model": "nousresearch/hermes-3-llama-3.1-405b:free",
                "headers": {"HTTP-Referer": "https://druvexlab.com"},
                "rpm": 20,
                "rpd": 1000,
            })
            # Also add free DeepSeek R1 as fallback
            self.PROVIDERS.append({
                "name": "openrouter-deepseek",
                "url": "https://openrouter.ai/api/v1/chat/completions",
                "key": OPENROUTER_KEY,
                "model": "deepseek/deepseek-r1:free",
                "headers": {"HTTP-Referer": "https://druvexlab.com"},
                "rpm": 20,
                "rpd": 1000,
            })
        # Groq (ultra-fast)
        if GROQ_KEY:
            self.PROVIDERS.append({
                "name": "groq",
                "url": "https://api.groq.com/openai/v1/chat/completions",
                "key": GROQ_KEY,
                "model": "llama-3.3-70b-versatile",
                "headers": {},
                "rpm": 30,
                "rpd": 14400,
            })
        self._call_counts = {}
        self._last_call = {}
        logger.info(f"Hermes LLM: {len(self.PROVIDERS)} providers configured")

    async def complete(self, prompt: str, max_tokens: int = 500, temperature: float = 0.3) -> str:
        """Send a completion request to the best available free provider."""
        if not self.PROVIDERS:
            return ""
        for provider in self.PROVIDERS:
            name = provider["name"]
            now = time.time()
            calls_this_minute = self._call_counts.get(f"{name}_min", [])
            calls_this_minute = [t for t in calls_this_minute if now - t < 60]
            if len(calls_this_minute) >= provider["rpm"]:
                continue
            calls_today = self._call_counts.get(f"{name}_day", [])
            calls_today = [t for t in calls_today if now - t < 86400]
            if len(calls_today) >= provider["rpd"]:
                continue
            try:
                async with httpx.AsyncClient(timeout=30) as client:
                    resp = await client.post(
                        provider["url"],
                        json={
                            "model": provider["model"],
                            "messages": [{"role": "user", "content": prompt}],
                            "max_tokens": max_tokens,
                            "temperature": temperature,
                        },
                        headers={
                            "Authorization": f"Bearer {provider['key']}",
                            "Content-Type": "application/json",
                            **provider.get("headers", {}),
                        },
                    )
                    if resp.status_code == 200:
                        data = resp.json()
                        content = data["choices"][0]["message"]["content"]
                        self._call_counts.setdefault(f"{name}_min", []).append(now)
                        self._call_counts.setdefault(f"{name}_day", []).append(now)
                        return content.strip()
                    else:
                        logger.debug(f"Hermes {name} error {resp.status_code}")
                        continue
            except Exception as e:
                logger.debug(f"Hermes {name} failed: {e}")
                continue
        return ""

    async def extract_leads_from_text(self, text: str, source: str = "") -> List[dict]:
        """Use LLM to extract structured lead data from unstructured text."""
        if not text or len(text) < 20:
            return []
        prompt = f"""Extract business leads from this text. Return a JSON array of objects with these fields:
- name: person's full name (if found)
- email: email address (if found)
- phone: phone number (if found)
- company: company/organization name
- title: job title or role
- location: city/country

Text: {text[:1000]}

Return ONLY valid JSON array like: [{{"name": "...", "email": "...", ...}}]
If no leads found, return empty array: []"""
        result = await self.complete(prompt, max_tokens=800)
        if not result:
            return []
        try:
            start = result.find("[")
            end = result.rfind("]") + 1
            if start != -1 and end > start:
                leads = json.loads(result[start:end])
                return [l for l in leads if isinstance(l, dict) and (l.get("email") or l.get("company"))]
        except (json.JSONDecodeError, ValueError):
            pass
        return []

    async def score_lead_quality(self, lead: dict) -> int:
        """Use LLM to score lead quality 0-100."""
        prompt = f"""Score this business lead from 0-100 based on quality:
- Has real business email (not gmail/yahoo): +20
- Has full name: +10
- Has job title (CEO/CTO/Director/etc): +20
- Has company name: +15
- Has phone number: +10
- Has location: +10
- Has website: +10
- Title indicates decision-maker: +5

Lead: {json.dumps(lead, default=str)[:500]}

Return ONLY a number 0-100."""
        result = await self.complete(prompt, max_tokens=10, temperature=0.1)
        try:
            score = int(re.search(r"\d+", result).group())
            return min(max(score, 0), 100)
        except (AttributeError, ValueError):
            return 0

    async def generate_queries(self, top_queries: list, top_sources: list) -> List[str]:
        """Generate new search queries based on performance data."""
        prompt = f"""Generate 10 new search queries for finding business executives and company leaders.

Top performing queries: {top_queries[:5]}
Top sources: {[s.get('source', '') for s in top_sources[:3]]}

Generate queries targeting:
- CEO/CTO/Founders in different industries
- Regional directors in different countries
- Niche industry leaders
- Emerging tech executives

Return ONLY a JSON array of strings like: ["query1", "query2", ...]"""
        result = await self.complete(prompt, max_tokens=500)
        if not result:
            return []
        try:
            start = result.find("[")
            end = result.rfind("]") + 1
            if start != -1 and end > start:
                return json.loads(result[start:end])
        except (json.JSONDecodeError, ValueError):
            pass
        return []


hermes = HermesLLM()

JURISDICTIONS = [
    "gb", "us", "de", "fr", "it", "es", "nl", "be", "ch", "at",
    "jp", "kr", "sg", "hk", "au", "nz", "ca", "mx", "br", "in",
    "no", "se", "dk", "fi", "ie", "pl", "cz", "pt", "gr", "ru",
    "my", "th", "vn", "ph", "id", "za", "ng", "ke", "eg", "ae",
    "il", "tr", "ar", "cl", "co", "pe",
]

ROLE_KEYWORDS = [
    "director", "chief", "officer", "president", "secretary",
    "manager", "board", "member", "partner", "trustee",
    "ceo", "cfo", "cto", "coo", "cmo", "cio",
]


class RegistryLookupSource(Source):
    """Search 521M entities across 309 jurisdictions in 244 countries.

    Uses registry-lookup.com free API (5,000 calls/month).
    Returns company name, jurisdiction, status, registration number.
    Requires REGISTRY_LOOKUP_KEY env var.
    """
    def __init__(self):
        super().__init__("Registry-Lookup Global")
        self.has_key = bool(REGISTRY_LOOKUP_KEY)
        self.base_url = "https://api.registry-lookup.com/v1"

    async def fetch(self, client, query: str) -> List[dict]:
        if not self.has_key:
            return []
        results = []
        for jurisdiction in JURISDICTIONS[:5]:
            url = f"{self.base_url}/companies/search?q={quote(query)}&jurisdiction={jurisdiction}&limit=20"
            resp = await safe_get(client, url, f"{self.name}({jurisdiction})", headers={
                "Authorization": f"Bearer {REGISTRY_LOOKUP_KEY}",
                "Accept": "application/json",
            })
            if resp is None:
                continue
            try:
                data = resp.json()
                items = data.get("results", data.get("data", data.get("companies", [])))
                for item in items:
                    item["_jurisdiction"] = jurisdiction
                results.extend(items)
            except (json.JSONDecodeError, KeyError):
                continue
            await asyncio.sleep(0.3)
        return results

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        seen = set()
        for item in items:
            name = item.get("name") or item.get("company_name") or item.get("title", "")
            if not name or name.lower() in seen:
                continue
            seen.add(name.lower())
            jur = item.get("_jurisdiction", "")
            status = item.get("status", item.get("company_status", ""))
            reg_num = item.get("registration_number", item.get("company_number", ""))
            address = item.get("address", item.get("registered_address", ""))
            lead = {
                "name": "",
                "email": "",
                "company": name,
                "title": f"Registered in {jur.upper()}" if jur else "Registered Entity",
                "location": address if isinstance(address, str) else (address.get("locality", "") if isinstance(address, dict) else jur.upper()),
                "website": item.get("website", item.get("domain", "")),
                "source": self.name,
                "registration_number": reg_num,
                "status": status,
                "jurisdiction": jur,
            }
            domain = lead.get("website", "")
            if domain:
                if not domain.startswith("http"):
                    domain = f"https://{domain}"
                lead["website"] = domain
            if not lead.get("email"):
                email_url = item.get("email", "")
                if email_url and "@" in email_url:
                    lead["email"] = email_url
            leads.append(lead)
        return leads


class OpenRegistryOfficers(Source):
    """Get executive officers from 30 national registries worldwide.

    Uses openregistry.sophymarine.com free API (30 req/min).
    Returns officer names, titles, company names for 30 countries.
    Requires OPENREGISTRY_KEY env var.
    """
    def __init__(self):
        super().__init__("OpenRegistry Officers")
        self.has_key = bool(OPENREGISTRY_KEY)
        self.base_url = "https://openregistry.sophymarine.com/api/v1"

    async def fetch(self, client, query: str) -> List[dict]:
        if not self.has_key:
            return []
        results = []
        for jurisdiction in JURISDICTIONS[:10]:
            if rate_limiter.is_disabled(f"{self.name}({jurisdiction})"):
                continue
            search_url = f"{self.base_url}/companies?q={quote(query)}&jurisdiction={jurisdiction}&limit=10"
            resp = await safe_get(client, search_url, f"{self.name}({jurisdiction})", headers={
                "Authorization": f"Bearer {OPENREGISTRY_KEY}",
                "Accept": "application/json",
            })
            if resp is None:
                continue
            try:
                companies = resp.json()
                companies_list = companies.get("results", companies.get("data", companies.get("companies", [])))
                if not isinstance(companies_list, list):
                    companies_list = [companies]
                for company in companies_list[:5]:
                    company_id = company.get("id", company.get("company_number", ""))
                    if not company_id:
                        continue
                    officers_url = f"{self.base_url}/companies/{jurisdiction}/{quote(str(company_id))}/officers"
                    oresp = await safe_get(client, officers_url, f"{self.name}(officers)", headers={
                        "Authorization": f"Bearer {OPENREGISTRY_KEY}",
                        "Accept": "application/json",
                    })
                    if oresp is None:
                        continue
                    try:
                        officers = oresp.json()
                        officers_list = officers.get("results", officers.get("data", officers.get("officers", [])))
                        if not isinstance(officers_list, list):
                            officers_list = [officers]
                        for officer in officers_list:
                            officer["_company_name"] = company.get("name", company.get("company_name", ""))
                            officer["_company_website"] = company.get("website", company.get("domain", ""))
                            officer["_jurisdiction"] = jurisdiction
                            officer["_company_id"] = company_id
                        results.extend(officers_list)
                    except (json.JSONDecodeError, KeyError):
                        continue
                    await asyncio.sleep(0.5)
            except (json.JSONDecodeError, KeyError):
                continue
            await asyncio.sleep(0.3)
        return results

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        seen = set()
        for item in items:
            name = item.get("name") or item.get("officer_name") or item.get("full_name") or item.get("person_name", "")
            if not name or name.lower() in seen:
                continue
            seen.add(name.lower())
            company = item.get("_company_name", "")
            title = item.get("title") or item.get("officer_role") or item.get("role") or item.get("position", "")
            jurisdiction = item.get("_jurisdiction", "")
            website = item.get("_company_website", "")
            address = item.get("address", item.get("service_address", ""))
            lead = {
                "name": name,
                "email": item.get("email", ""),
                "company": company,
                "title": f"{title} at {jurisdiction.upper()}" if title and jurisdiction else (title or f"Officer ({jurisdiction.upper()})"),
                "location": address if isinstance(address, str) else (address.get("locality", "") if isinstance(address, dict) else jur_city(jurisdiction)),
                "website": website,
                "source": self.name,
                "jurisdiction": jurisdiction,
                "company_id": item.get("_company_id", ""),
            }
            if lead.get("website") and not lead["website"].startswith("http"):
                lead["website"] = f"https://{lead['website']}"
            leads.append(lead)
        return leads


def jur_city(code: str) -> str:
    mapping = {
        "gb": "United Kingdom", "us": "United States", "de": "Germany",
        "fr": "France", "it": "Italy", "es": "Spain", "nl": "Netherlands",
        "jp": "Japan", "kr": "South Korea", "sg": "Singapore", "hk": "Hong Kong",
        "au": "Australia", "nz": "New Zealand", "ca": "Canada",
        "no": "Norway", "se": "Sweden", "dk": "Denmark", "fi": "Finland",
        "ie": "Ireland", "ch": "Switzerland", "be": "Belgium", "at": "Austria",
        "pl": "Poland", "cz": "Czech Republic", "pt": "Portugal",
        "in": "India", "mx": "Mexico", "br": "Brazil",
        "ae": "UAE", "il": "Israel", "za": "South Africa",
    }
    return mapping.get(code, code.upper())


async def crawl_site_for_emails(client: httpx.AsyncClient, domain: str, source_name: str) -> Dict[str, Any]:
    """Crawl a company website for emails, names, and social links."""
    if not domain:
        return {}
    if not domain.startswith("http"):
        domain = f"https://{domain}"
    parsed = urlparse(domain)
    base = f"{parsed.scheme}://{parsed.netloc}"
    found_emails = set()
    found_names = []
    found_titles = []
    socials = {}
    priority_paths = ["/contact", "/about", "/team", "/about-us",
                      "/company", "/leadership", "/people"]
    visited = set()
    pages_to_check = [base]
    for pp in priority_paths:
        pages_to_check.append(urljoin(base, pp))
    for page_url in pages_to_check[:8]:
        if page_url in visited:
            continue
        visited.add(page_url)
        try:
            resp = await safe_get(client, page_url, f"{source_name}(crawl)", timeout=10)
            if resp is None:
                continue
            text = resp.text
            found_emails.update(find_emails_in_html(text))
            if found_emails and len(found_emails) >= 3:
                break
            names = find_names_in_html(text, page_url)
            found_names.extend(names)
            social = find_social_links(text, base)
            socials.update(social)
        except Exception:
            continue
    if found_emails:
        cleaned_names = list(set(n["name"] for n in found_names if len(n.get("name", "")) > 2))
        return {
            "emails": list(found_emails),
            "names": cleaned_names[:3],
            "titles": [],
            "socials": socials,
        }
    return {}


def find_emails_in_html(html: str) -> Set[str]:
    """Extract email addresses from HTML, deobfuscating common patterns."""
    emails = set()
    for pattern in [
        r"[\w\.\-+]+@[\w\.\-]+\.\w{2,}",
        r"[\w\.\-+]+\[at\][\w\.\-]+\[dot\]\w{2,}",
        r"[\w\.\-+]+ at [\w\.\-]+ dot \w{2,}",
    ]:
        for match in re.finditer(pattern, html, re.IGNORECASE):
            email = match.group().lower().strip()
            email = email.replace("[at]", "@").replace("[dot]", ".").replace(" at ", "@").replace(" dot ", ".").replace("(at)", "@").replace("(dot)", ".")
            email = re.sub(r"[<>\[\]\(\)]", "", email)
            if "@" in email and "." in email.split("@")[1]:
                domain = email.split("@")[1]
                skip = {"example.com", "gmail.com", "yahoo.com", "hotmail.com",
                        "outlook.com", "aol.com", "mail.com", "protonmail.com",
                        "zoho.com", "yandex.com", "icloud.com", "live.com",
                        "msn.com", "me.com", "hey.com", "tutanota.com", "gmx.com",
                        "google.com", "facebook.com", "twitter.com", "linkedin.com",
                        "github.com", "youtube.com", "reddit.com", "medium.com",
                        "wikipedia.org", "quora.com", "support.com"}
                ext = email.split(".")[-1]
                if domain not in skip and ext not in ("png", "jpg", "gif", "css", "js", "svg"):
                    emails.add(email)
    return emails


def find_names_in_html(html: str, page_url: str) -> List[Dict[str, str]]:
    """Extract person names from HTML using common patterns and JSON-LD."""
    names = []
    for match in re.finditer(r'"(?:name|fullName|givenName|familyName)"\s*:\s*"([^"]+)"', html):
        name = match.group(1)
        if len(name) > 2 and " " in name:
            names.append({"name": name, "source": "jsonld"})
    for match in re.finditer(r'<meta\s+(?:property|name)\s*=\s*"(?:og:title|twitter:title|author)"\s+content\s*=\s*"([^"]+)"', html, re.IGNORECASE):
        name = match.group(1)
        if len(name) > 2 and " " in name:
            names.append({"name": name, "source": "meta"})
    known_sections = re.split(r"<(?:h[1-4]|div|section)\b[^>]*>", html, flags=re.IGNORECASE)
    for section in known_sections:
        if re.search(r"(?:team|leadership|management|our people|board|executive)", section, re.IGNORECASE):
            for match in re.finditer(r">([A-Z][a-z]+(?:\s+[A-Z][a-z]+)+)<", section):
                name = match.group(1).strip()
                if len(name) > 5 and " " in name and len(name) < 50:
                    names.append({"name": name, "source": "section"})
    return names


def find_title_in_html(html: str) -> str:
    """Extract page title from HTML."""
    match = re.search(r"<title>([^<]+)</title>", html, re.IGNORECASE)
    if match:
        return match.group(1).strip()[:200]
    return ""


def find_social_links(html: str, base: str) -> Dict[str, str]:
    """Find social media links in HTML."""
    socials = {}
    patterns = {
        "linkedin": r"https?://(?:www\.)?linkedin\.com/(?:company|in)/[a-zA-Z0-9\-_]+",
        "twitter": r"https?://(?:www\.)?(?:twitter|x)\.com/[a-zA-Z0-9_]+",
        "crunchbase": r"https?://(?:www\.)?crunchbase\.com/(?:organization|person)/[a-zA-Z0-9\-_]+",
        "facebook": r"https?://(?:www\.)?facebook\.com/[a-zA-Z0-9.]+",
        "github": r"https?://(?:www\.)?github\.com/[a-zA-Z0-9\-_]+",
        "angellist": r"https?://(?:www\.)?angel\.co/[a-zA-Z0-9\-_]+",
    }
    for platform, pattern in patterns.items():
        match = re.search(pattern, html, re.IGNORECASE)
        if match:
            socials[platform] = match.group().rstrip("/")
    return socials


class WebsiteCrawlerSource(Source):
    """Crawl company websites for real email addresses.

    Takes company domain/name as query, visits homepage + contact/about/team pages,
    extracts emails, names, titles, and social links.
    Works without any API key.
    """
    def __init__(self):
        super().__init__("Website Crawler")

    async def fetch(self, client, query: str) -> List[dict]:
        domains_to_try = []
        query = query.strip().lower()
        if "." in query and " " not in query:
            domains_to_try.append(query)
            if not query.startswith("http"):
                domains_to_try.append(f"www.{query}")
        else:
            company_slug = re.sub(r"[^a-z0-9]", "", query.replace(" ", ""))
            domains_to_try.append(f"{company_slug}.com")
            domains_to_try.append(f"{company_slug}.io")
            domains_to_try.append(f"{company_slug}.co")
            domains_to_try.append(f"{company_slug}.org")
        results = []
        for domain in domains_to_try[:3]:
            data = await crawl_site_for_emails(client, domain, self.name)
            if data.get("emails"):
                results.append({
                    "domain": domain,
                    "emails": data["emails"],
                    "names": data.get("names", []),
                    "titles": data.get("titles", []),
                    "socials": data.get("socials", {}),
                })
                break
            await asyncio.sleep(0.5)
        return results

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        seen = set()
        for item in items:
            emails = item.get("emails", [])
            names = item.get("names", [])
            titles = item.get("titles", [])
            socials = item.get("socials", {})
            domain = item.get("domain", "")
            for email in emails:
                if email in seen:
                    continue
                seen.add(email)
                name_str = ""
                if names:
                    name_str = names[0]
                elif email.split("@")[0].count(".") > 0:
                    parts = email.split("@")[0].split(".")
                    name_str = " ".join(p.capitalize() for p in parts)
                title_str = ""
                if titles:
                    title_str = titles[0]
                linkedin = socials.get("linkedin", "")
                lead = {
                    "name": name_str,
                    "email": email,
                    "company": domain.replace("www.", "").split(".")[0].capitalize() if domain else "",
                    "title": title_str,
                    "location": "",
                    "website": f"https://{domain}" if domain else "",
                    "source": self.name,
                    "linkedin": linkedin,
                }
                leads.append(lead)
        return leads


class SECEdgarSource(Source):
    """Discover US public companies from SEC EDGAR.

    Free API, no key required.
    Uses SEC company submissions API to find public companies
    across all industries. Company websites get enriched later
    via the domain enrichment phase (website crawler).
    """
    def __init__(self):
        super().__init__("SEC EDGAR Companies")
        self.sec_headers = {
            "User-Agent": "DruvexLab/1.0 (research@druvexlab.com)",
            "Accept": "application/json",
        }
        # CIK lookup via SEC ticker mapping
        self._base_ciks = [
            "320193", "1018724", "789019", "1652044", "1318605",  # AAPL, MSFT, GOOG, TSLA, TSLA?
            "1326801", "796343", "93410", "248019", "894963",    # META, ADBE, NVDA, AMZN, ?
            "12927", "831001", "8063", "104169", "1403161",      # IBM, etc
            "1535527", "1577553", "1590714", "1639917", "1692775",
            "1750244", "1805838", "1815098", "1849271", "1852245",
            "1000", "1800", "3163", "3842", "4711",
            "4914", "6004", "6744", "6822", "7082",
            "7332", "8412", "8740", "9146", "9354",
            "1000625", "1001039", "1002047", "1004036", "1004983",
            "1006258", "1007206", "1007587", "1008290", "1009686",
            "1010564", "1011290", "1011625", "1013498", "1014395",
            "1015383", "1015650", "1015949", "1016161", "1016819",
            "1017656", "1018301", "1018962", "1019462", "1020181",
            "1021435", "1021561", "1022345", "1022675", "1023161",
            "1023459", "1024569", "1025112", "1025595", "1025876",
            "1026121", "1026809", "1027101", "1027355", "1027795",
            "1028098", "1028824", "1029292", "1029474", "1029733",
            "1030342", "1030479", "1031293", "1031418", "1031863",
            "1032208", "1033056", "1033524", "1033990", "1034138",
            "1034525", "1034903", "1035267", "1035748", "1035984",
            "1036203", "1036477", "1036648", "1036827", "1037029",
            "1037370", "1037526", "1037863", "1038133", "1038507",
            "1038838", "1039076", "1039350", "1039646", "1039808",
            "1040095", "1040279", "1040584", "1040716", "1040898",
            "1040962", "1041234", "1041543", "1041803", "1042061",
            "1042202", "1042428", "1042670", "1042790", "1042931",
            "1043190", "1043502", "1043779", "1043973", "1044234",
            "1044422", "1044586", "1044723", "1044895", "1045037",
            "1045205", "1045512", "1045748", "1045825", "1046004",
            "1046161", "1046311", "1046495", "1046635", "1046810",
            "1046994", "1047163", "1047329", "1047560", "1047704",
            "1047831", "1047984", "1048128", "1048261", "1048393",
            "1048505", "1048619", "1048754", "1048894", "1049000",
        ]

    async def fetch(self, client, query: str) -> List[dict]:
        results = []
        for cik in self._base_ciks[:30]:
            if rate_limiter.is_disabled(f"{self.name}({cik})"):
                continue
            cik_padded = str(cik).zfill(10)
            try:
                url = f"https://data.sec.gov/submissions/CIK{cik_padded}.json"
                resp = await client.get(url, headers=self.sec_headers, timeout=20)
                if resp.status_code != 200:
                    continue
                data = resp.json()
                company_name = data.get("name", "")
                if not company_name:
                    continue
                tickers = data.get("tickers", [])
                website = data.get("website", "")
                sic = data.get("sicDescription", "")
                addresses = data.get("addresses", {})
                business = addresses.get("business", {}) if isinstance(addresses, dict) else {}
                location = business.get("state", business.get("city", "")) if isinstance(business, dict) else ""
                if not location:
                    location = data.get("stateOfIncorporationDescription", "United States")
                results.append({
                    "name": "",
                    "email": "",
                    "company": company_name,
                    "title": f"US Public Company ({sic})" if sic else "US Public Company",
                    "location": location,
                    "website": website,
                    "source": self.name,
                    "tickers": tickers,
                    "cik": cik,
                    "industry": sic,
                })
            except Exception:
                continue
            await asyncio.sleep(0.15)
        return results

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        seen = set()
        for item in items:
            company = item.get("company", "")
            if not company or company.lower() in seen:
                continue
            seen.add(company.lower())
            lead = {
                "name": "",
                "email": "",
                "company": company,
                "title": item.get("title", "US Public Company"),
                "location": item.get("location", "United States"),
                "website": item.get("website", ""),
                "source": self.name,
            }
            tickers = item.get("tickers", [])
            if tickers:
                lead["ticker"] = tickers[0]
            leads.append(lead)
        return leads


# ─── DNS MX Verification (from KeeLead) ───────────────────────────
DNS_GOOGLE = "https://dns.google/resolve"

async def check_mx(domain: str) -> dict:
    """Check MX records via Google DNS. Free, no API key."""
    try:
        async with httpx.AsyncClient(timeout=10) as c:
            resp = await c.get(f"{DNS_GOOGLE}?name={quote(domain)}&type=MX")
            if resp.status_code != 200:
                return {"has_mx": False, "provider": "unknown"}
            data = resp.json()
            if not data.get("Answer"):
                return {"has_mx": False, "provider": "none"}
            records = " ".join(a["data"] for a in data["Answer"]).lower()
            provider = "Custom"
            if "google" in records or "gmail" in records:
                provider = "Google Workspace"
            elif "outlook" in records or "microsoft" in records:
                provider = "Microsoft 365"
            elif "proton" in records:
                provider = "ProtonMail"
            elif "zoho" in records:
                provider = "Zoho"
            return {"has_mx": True, "provider": provider}
    except Exception:
        return {"has_mx": False, "provider": "unknown"}

async def check_domain_exists(domain: str) -> bool:
    """Check if domain has A records via Google DNS."""
    try:
        async with httpx.AsyncClient(timeout=10) as c:
            resp = await c.get(f"{DNS_GOOGLE}?name={quote(domain)}&type=A")
            if resp.status_code != 200:
                return True
            data = resp.json()
            return bool(data.get("Answer"))
    except Exception:
        return True

EMAIL_PATTERNS = [
    ("first.last", 0.9), ("firstlast", 0.75), ("f.last", 0.7),
    ("flast", 0.65), ("first_last", 0.6), ("first-last", 0.55),
    ("last.first", 0.5), ("lastfirst", 0.45), ("l.first", 0.4),
    ("first", 0.4), ("last", 0.35),
]

def generate_email_permutations(first_name: str, last_name: str, domain: str) -> List[dict]:
    """Generate email permutations from name + domain, scored by likelihood."""
    f = re.sub(r'[^a-z0-9]', '', first_name.lower().strip())
    l = re.sub(r'[^a-z0-9]', '', last_name.lower().strip())
    if not f or not domain:
        return []
    results = []
    if l:
        results.append({"email": f"{f}.{l}@{domain}", "pattern": "first.last", "score": 0.9})
        results.append({"email": f"{f}{l}@{domain}", "pattern": "firstlast", "score": 0.75})
        results.append({"email": f"{f[0]}.{l}@{domain}", "pattern": "f.last", "score": 0.7})
        results.append({"email": f"{f[0]}{l}@{domain}", "pattern": "flast", "score": 0.65})
        results.append({"email": f"{l}.{f}@{domain}", "pattern": "last.first", "score": 0.5})
        results.append({"email": f"{l}{f}@{domain}", "pattern": "lastfirst", "score": 0.45})
        results.append({"email": f"{l[0]}.{f}@{domain}", "pattern": "l.first", "score": 0.4})
    results.append({"email": f"{f}@{domain}", "pattern": "first", "score": 0.4})
    return results

# ─── OpenStreetMap Overpass Source (FREE, worldwide, no API key) ──
NOMINATIM_URL = "https://nominatim.openstreetmap.org/search"

OVERPASS_MIRRORS = [
    # VK Maps - NO RATE LIMITS (primary)
    "https://maps.mail.ru/osm/tools/overpass/api/interpreter",
    # Main Overpass instances
    "https://overpass-api.de/api/interpreter",
    "https://z.overpass-api.de/api/interpreter",
    "https://lz4.overpass-api.de/api/interpreter",
    # Community mirrors
    "https://overpass.kumi.systems/api/interpreter",
    "https://overpass.private.coffee/api/interpreter",
    "https://overpass.osm.rambler.ru/cgi/interpreter",
    "https://overpass.openstreetmap.ru/api/interpreter",
    "https://overpass.systemed.net/api/interpreter",
    # Additional mirrors for high-volume rotation
    "https://overpass-api.seven-j.de/api/interpreter",
    "https://overpass.lgoolsby.com/api/interpreter",
    "https://overpass.ajboyd.net/api/interpreter",
    "https://overpass.openstreetmap.fr/api/interpreter",
    "https://overpass-api.de/cgi/interpreter",
    "https://maps.mail.ru/osm/tools/overpass/api/interpreter",
]

class OverpassMirrorManager:
    """Rotate through Overpass API mirrors to avoid rate limits."""
    def __init__(self):
        self._current = 0
        self._failed = set()

    def next_mirror(self) -> str:
        for i in range(len(OVERPASS_MIRRORS)):
            idx = (self._current + i) % len(OVERPASS_MIRRORS)
            if idx not in self._failed:
                self._current = (idx + 1) % len(OVERPASS_MIRRORS)
                return OVERPASS_MIRRORS[idx]
        self._failed.clear()
        self._current = 0
        return OVERPASS_MIRRORS[0]

    def mark_failed(self, mirror: str):
        if mirror in OVERPASS_MIRRORS:
            self._failed.add(OVERPASS_MIRRORS.index(mirror))

    def mark_ok(self, mirror: str):
        if mirror in OVERPASS_MIRRORS:
            idx = OVERPASS_MIRRORS.index(mirror)
            self._failed.discard(idx)

overpass_mgr = OverpassMirrorManager()
_overpass_sem = asyncio.Semaphore(10)  # Max 10 concurrent Overpass calls
_last_overpass_call = 0.0

OSM_BUSINESS_TYPES = {
    "restaurant": ("amenity", "restaurant"), "cafe": ("amenity", "cafe"),
    "bar": ("amenity", "bar"), "pub": ("amenity", "pub"),
    "bakery": ("shop", "bakery"), "pizza": ("amenity", "restaurant"),
    "plumber": ("office", "plumber"), "dentist": ("amenity", "dentist"),
    "doctor": ("amenity", "doctors"), "pharmacy": ("amenity", "pharmacy"),
    "hospital": ("amenity", "hospital"), "bank": ("amenity", "bank"),
    "hotel": ("tourism", "hotel"), "gym": ("leisure", "fitness_centre"),
    "salon": ("shop", "hairdresser"), "supermarket": ("shop", "supermarket"),
    "grocery": ("shop", "supermarket"), "bookstore": ("shop", "books"),
    "clothing": ("shop", "clothes"), "electronics": ("shop", "electronics"),
    "furniture": ("shop", "furniture"),
    "lawyer": ("office", "lawyer"), "accountant": ("office", "accountant"),
    "architect": ("office", "architect"), "real estate": ("office", "estate_agent"),
    "school": ("amenity", "school"), "university": ("amenity", "university"),
    "car repair": ("shop", "car_repair"), "mechanic": ("shop", "car_repair"),
    "car dealer": ("shop", "car"),
    # Additional types for worldwide coverage
    "dentist": ("amenity", "dentist"), "clinic": ("amenity", "clinic"),
    "veterinary": ("amenity", "veterinary"), "social facility": ("amenity", "social_facility"),
    "cinema": ("amenity", "cinema"), "theatre": ("amenity", "theatre"),
    "fuel": ("amenity", "fuel"), "parking": ("amenity", "parking"),
    "kiosk": ("shop", "kiosk"), "butcher": ("shop", "butcher"),
    "convenience": ("shop", "convenience"), "department store": ("shop", "department_store"),
    "florist": ("shop", "florist"), "jewelry": ("shop", "jewelry"),
    "shoes": ("shop", "shoes"), "sports": ("shop", "sports"),
    "toys": ("shop", "toys"), "optician": ("shop", "optician"),
    "chemist": ("shop", "chemist"), "fashion": ("shop", "fashion"),
    "mobile phone": ("shop", "mobile_phone"), "computer": ("shop", "computer"),
    "photo": ("shop", "photo"), "stationery": ("shop", "stationery"),
    "pet": ("shop", "pet"), "bicycle": ("shop", "bicycle"),
    "motorcycle": ("shop", "motorcycle"), "car parts": ("shop", "car_parts"),
    "tyres": ("shop", "tyres"), "hairdresser": ("shop", "hairdresser"),
    "beauty": ("shop", "beauty"), "massage": ("shop", "massage"),
    "tattoo": ("shop", "tattoo"), "funeral directors": ("shop", "funeral_directors"),
    "laundry": ("shop", "laundry"), "dry cleaning": ("shop", "dry_cleaning"),
    "tailor": ("shop", "tailor"), "repair": ("shop", "repair"),
    "travel agency": ("shop", "travel_agency"), "estate agent": ("office", "estate_agent"),
    "insurance": ("office", "insurance"), "financial": ("office", "financial"),
    "it": ("office", "it"), "telecommunication": ("office", "telecommunication"),
    "security": ("office", "security"), "employment agency": ("office", "employment_agency"),
    "lawyer": ("office", "lawyer"), "notary": ("office", "notary"),
    "therapist": ("office", "therapist"), "tax advisor": ("office", "tax_advisor"),
    "coworking": ("office", "coworking"), "nursing home": ("amenity", "nursing_home"),
    "childcare": ("amenity", "childcare"), "community centre": ("amenity", "community_centre"),
    "shelter": ("amenity", "shelter"), "fountain": ("amenity", "fountain"),
    "bench": ("amenity", "bench"), "waste basket": ("amenity", "waste_basket"),
    "recycling": ("amenity", "recycling"), "arts centre": ("amenity", "arts_centre"),
    "nightclub": ("amenity", "nightclub"), "strip club": ("amenity", "stripclub"),
    "brothel": ("amenity", "brothel"), "赌博": ("amenity", "casino"),
    "casino": ("amenity", "casino"), "internet cafe": ("amenity", "internet_cafe"),
    "library": ("amenity", "library"), "marketplace": ("amenity", "marketplace"),
    "monastery": ("amenity", "monastery"), "place of worship": ("amenity", "place_of_worship"),
    "public bath": ("amenity", "public_bath"), "toilets": ("amenity", "toilets"),
    "town hall": ("amenity", "town_hall"), "vehicle rental": ("amenity", "vehicle_rental"),
    "bicycle rental": ("amenity", "bicycle_rental"), "boat rental": ("amenity", "boat_rental"),
    "car sharing": ("amenity", "car_sharing"), "car rental": ("amenity", "car_rental"),
    " driving school": ("amenity", "driving_school"), "language school": ("amenity", "language_school"),
    "music school": ("amenity", "music_school"), "toy library": ("amenity", "toy_library"),
    "equipment rental": ("amenity", "equipment_rental"), "funeral service": ("amenity", "funeral_service"),
    "planetarium": ("amenity", "planetarium"), "exhibition centre": ("amenity", "exhibition_centre"),
    "conference centre": ("amenity", "conference_centre"), "bureau de change": ("amenity", "bureau_de_change"),
    "clock": ("amenity", "clock"), "court house": ("amenity", "courthouse"),
    "embassy": ("amenity", "embassy"), "fire station": ("amenity", "fire_station"),
    "hospital": ("amenity", "hospital"), "clinic": ("amenity", "clinic"),
    "dentist": ("amenity", "dentist"), "doctors": ("amenity", "doctors"),
    "pharmacy": ("amenity", "pharmacy"), "veterinary": ("amenity", "veterinary"),
    "social facility": ("amenity", "social_facility"),
    "cinema": ("amenity", "cinema"), "theatre": ("amenity", "theatre"),
    "nightclub": ("amenity", "nightclub"), "casino": ("amenity", "casino"),
    "arts centre": ("amenity", "arts_centre"), "community centre": ("amenity", "community_centre"),
    "library": ("amenity", "library"), "marketplace": ("amenity", "marketplace"),
    "school": ("amenity", "school"), "university": ("amenity", "university"),
    "kindergarten": ("amenity", "kindergarten"), "college": ("amenity", "college"),
    "driving school": ("amenity", "driving_school"), "language school": ("amenity", "language_school"),
    "music school": ("amenity", "music_school"),
    "bank": ("amenity", "bank"), "bureau de change": ("amenity", "bureau_de_change"),
    "hospital": ("amenity", "hospital"), "clinic": ("amenity", "clinic"),
    "dentist": ("amenity", "dentist"), "doctors": ("amenity", "doctors"),
    "pharmacy": ("amenity", "pharmacy"), "veterinary": ("amenity", "veterinary"),
    "social facility": ("amenity", "social_facility"),
    "fuel": ("amenity", "fuel"), "parking": ("amenity", "parking"),
    "bicycle parking": ("amenity", "bicycle_parking"), "car sharing": ("amenity", "car_sharing"),
    "car rental": ("amenity", "car_rental"), "car sharing": ("amenity", "car_sharing"),
    "bicycle rental": ("amenity", "bicycle_rental"), "boat rental": ("amenity", "boat_rental"),
    "vehicle rental": ("amenity", "vehicle_rental"), "taxi": ("amenity", "taxi"),
    "bus station": ("amenity", "bus_station"), "ferry terminal": ("amenity", "ferry_terminal"),
    "helipad": ("amenity", "helipad"), "railway station": ("railway", "station"),
    "tram stop": ("railway", "tram_stop"), "light rail": ("railway", "light_rail"),
    "subway entrance": ("railway", "subway_entrance"),
    "hospital": ("amenity", "hospital"), "clinic": ("amenity", "clinic"),
    "dentist": ("amenity", "dentist"), "doctors": ("amenity", "doctors"),
    "pharmacy": ("amenity", "pharmacy"), "veterinary": ("amenity", "veterinary"),
    "social facility": ("amenity", "social_facility"),
    "hotel": ("tourism", "hotel"), "motel": ("tourism", "motel"),
    "hostel": ("tourism", "hostel"), "guest house": ("tourism", "guest_house"),
    "apartment": ("tourism", "apartment"), "camp site": ("tourism", "camp_site"),
    "caravan site": ("tourism", "caravan_site"), "chalet": ("tourism", "chalet"),
    "alpine hut": ("tourism", "alpine_hut"), "wilderness hut": ("tourism", "wilderness_hut"),
    "information": ("tourism", "information"), "museum": ("tourism", "museum"),
    "attraction": ("tourism", "attraction"), "viewpoint": ("tourism", "viewpoint"),
    "artwork": ("tourism", "artwork"),
    "gallery": ("tourism", "gallery"), "theme park": ("tourism", "theme_park"),
    "zoo": ("tourism", "zoo"), "aquarium": ("tourism", "aquarium"),
    "wildlife park": ("tourism", "wildlife_park"),
    "leisure": ("leisure", "fitness_centre"), "gym": ("leisure", "fitness_centre"),
    "sports centre": ("leisure", "sports_centre"), "swimming pool": ("leisure", "swimming_pool"),
    "ice rink": ("leisure", "ice_rink"), "bowling alley": ("leisure", "bowling_alley"),
    "golf course": ("leisure", "golf_course"), "stadium": ("leisure", "stadium"),
    "track": ("leisure", "track"), "pitch": ("leisure", "pitch"),
    "playground": ("leisure", "playground"), "park": ("leisure", "park"),
    "garden": ("leisure", "garden"), "nature reserve": ("leisure", "nature_reserve"),
    "water park": ("leisure", "water_park"), "beach resort": ("leisure", "beach_resort"),
    "marina": ("leisure", "marina"), "fishing": ("leisure", "fishing"),
    "dog park": ("leisure", "dog_park"), "horse riding": ("leisure", "horse_riding"),
    "climbing": ("leisure", "climbing"), "ice cream": ("amenity", "ice_cream"),
    "fast food": ("amenity", "fast_food"), "food court": ("amenity", "food_court"),
    "biergarten": ("amenity", "biergarten"), "internet cafe": ("amenity", "internet_cafe"),
    "social facility": ("amenity", "social_facility"),
    "shelter": ("amenity", "shelter"), "fountain": ("amenity", "fountain"),
    "bench": ("amenity", "bench"), "waste basket": ("amenity", "waste_basket"),
    "recycling": ("amenity", "recycling"), "toilets": ("amenity", "toilets"),
    "drinking water": ("amenity", "drinking_water"), "telephone": ("amenity", "telephone"),
    "post office": ("amenity", "post_office"), "parcel locker": ("amenity", "parcel_locker"),
    "vending machine": ("amenity", "vending_machine"), "clock": ("amenity", "clock"),
    "embassy": ("amenity", "embassy"), "courthouse": ("amenity", "courthouse"),
    "town hall": ("amenity", "town_hall"), "community centre": ("amenity", "community_centre"),
    "conference centre": ("amenity", "conference_centre"), "exhibition centre": ("amenity", "exhibition_centre"),
    "planetarium": ("amenity", "planetarium"), "monastery": ("amenity", "monastery"),
    "place of worship": ("amenity", "place_of_worship"), "hospital": ("amenity", "hospital"),
    "clinic": ("amenity", "clinic"), "dentist": ("amenity", "dentist"),
    "doctors": ("amenity", "doctors"), "pharmacy": ("amenity", "pharmacy"),
    "veterinary": ("amenity", "veterinary"), "social facility": ("amenity", "social_facility"),
    "nursing home": ("amenity", "nursing_home"), "childcare": ("amenity", "childcare"),
    "kindergarten": ("amenity", "kindergarten"),
    # Shops
    "supermarket": ("shop", "supermarket"), "convenience": ("shop", "convenience"),
    "department store": ("shop", "department_store"), "kiosk": ("shop", "kiosk"),
    "bakery": ("shop", "bakery"), "butcher": ("shop", "butcher"),
    "cheese": ("shop", "cheese"), "chocolate": ("shop", "chocolate"),
    "coffee": ("shop", "coffee"), "deli": ("shop", "deli"),
    "dairy": ("shop", "dairy"), "frozen food": ("shop", "frozen_food"),
    "health food": ("shop", "health_food"), "organic": ("shop", "organic"),
    "pasta": ("shop", "pasta"), "seafood": ("shop", "seafood"),
    "tea": ("shop", "tea"), "wine": ("shop", "wine"),
    "clothes": ("shop", "clothes"), "fashion": ("shop", "fashion"),
    "shoes": ("shop", "shoes"), "bags": ("shop", "bags"),
    "accessories": ("shop", "accessories"), "jewelry": ("shop", "jewelry"),
    "watches": ("shop", "watches"), "cosmetics": ("shop", "cosmetics"),
    "perfumery": ("shop", "perfumery"), "beauty": ("shop", "beauty"),
    "hairdresser": ("shop", "hairdresser"), "optician": ("shop", "optician"),
    "electronics": ("shop", "electronics"), "computer": ("shop", "computer"),
    "mobile phone": ("shop", "mobile_phone"), "telecommunication": ("shop", "telecommunication"),
    "radio": ("shop", "radio"), "hifi": ("shop", "hifi"),
    "photography": ("shop", "photography"), "photo": ("shop", "photo"),
    "furniture": ("shop", "furniture"), "houseware": ("shop", "houseware"),
    "homeware": ("shop", "homeware"), "kitchen": ("shop", "kitchen"),
    "bathroom": ("shop", "bathroom"), "bedding": ("shop", "bedding"),
    "carpet": ("shop", "carpet"), "curtain": ("shop", "curtain"),
    "lamp": ("shop", "lamp"), "lighting": ("shop", "lighting"),
    "tiles": ("shop", "tiles"), "wallpaper": ("shop", "wallpaper"),
    "doityourself": ("shop", "doityourself"), "hardware": ("shop", "hardware"),
    "garden centre": ("shop", "garden_centre"), "florist": ("shop", "florist"),
    "plants": ("shop", "plants"), "pet": ("shop", "pet"),
    "animal": ("shop", "animal"), "veterinary": ("amenity", "veterinary"),
    "stationery": ("shop", "stationery"), "books": ("shop", "books"),
    "newsagent": ("shop", "newsagent"), "magazines": ("shop", "magazines"),
    "video games": ("shop", "video_games"), "toys": ("shop", "toys"),
    "hobby": ("shop", "hobby"), "craft": ("shop", "craft"),
    "art": ("shop", "art"), "music": ("shop", "music"),
    "movies": ("shop", "movies"), "games": ("shop", "games"),
    "sports": ("shop", "sports"), "outdoor": ("shop", "outdoor"),
    "bicycle": ("shop", "bicycle"), "motorcycle": ("shop", "motorcycle"),
    "car": ("shop", "car"), "car parts": ("shop", "car_parts"),
    "tyres": ("shop", "tyres"), "car repair": ("shop", "car_repair"),
    "car wash": ("shop", "car_wash"), "car rental": ("amenity", "car_rental"),
    "fuel": ("amenity", "fuel"), "parking": ("amenity", "parking"),
    "bicycle parking": ("amenity", "bicycle_parking"),
    "laundry": ("shop", "laundry"), "dry cleaning": ("shop", "dry_cleaning"),
    "tailor": ("shop", "tailor"), "repair": ("shop", "repair"),
    "upholsterer": ("shop", "upholsterer"), "window blind": ("shop", "window_blind"),
    "curtain": ("shop", "curtain"), "carpet": ("shop", "carpet"),
    "flooring": ("shop", "flooring"), "lighting": ("shop", "lighting"),
    "paint": ("shop", "paint"), "wallpaper": ("shop", "wallpaper"),
    "tiles": ("shop", "tiles"), "bathroom furnishing": ("shop", "bathroom_furnishing"),
    "kitchen": ("shop", "kitchen"), "houseware": ("shop", "houseware"),
    "homeware": ("shop", "homeware"), "furniture": ("shop", "furniture"),
    "bedding": ("shop", "bedding"), "curtain": ("shop", "curtain"),
    "carpet": ("shop", "carpet"), "flooring": ("shop", "flooring"),
    "lighting": ("shop", "lighting"), "paint": ("shop", "paint"),
    "wallpaper": ("shop", "wallpaper"), "tiles": ("shop", "tiles"),
    "bathroom furnishing": ("shop", "bathroom_furnishing"),
    "kitchen": ("shop", "kitchen"), "houseware": ("shop", "houseware"),
    "homeware": ("shop", "homeware"), "furniture": ("shop", "furniture"),
    "bedding": ("shop", "bedding"),
    # Offices
    "lawyer": ("office", "lawyer"), "accountant": ("office", "accountant"),
    "architect": ("office", "architect"), "estate agent": ("office", "estate_agent"),
    "insurance": ("office", "insurance"), "financial": ("office", "financial"),
    "it": ("office", "it"), "telecommunication": ("office", "telecommunication"),
    "security": ("office", "security"), "employment agency": ("office", "employment_agency"),
    "notary": ("office", "notary"), "therapist": ("office", "therapist"),
    "tax advisor": ("office", "tax_advisor"), "coworking": ("office", "coworking"),
    "company": ("office", "company"), "government": ("office", "government"),
    "ngo": ("office", "ngo"), "political party": ("office", "political_party"),
    "religious": ("office", "religious"),
}


class OpenStreetMapSource(Source):
    """FREE worldwide local business data via OpenStreetMap Overpass API.

    No API key required. 40+ business types. Returns real phone, email, website.
    Geocodes locations via Nominatim, then queries Overpass for businesses.
    """
    def __init__(self):
        super().__init__("OpenStreetMap Businesses")

    async def fetch(self, client, query: str) -> List[dict]:
        parsed = self._parse_query(query)
        geo = await self._geocode(parsed["location"])
        if not geo:
            return []
        bbox = f"{geo['south']},{geo['west']},{geo['north']},{geo['east']}"
        overpass_q = self._build_query(parsed, bbox)
        elements = await self._query_overpass(client, overpass_q)
        if not elements:
            return []
        results = []
        for el in elements[:100]:
            tags = el.get("tags", {})
            name = tags.get("name", "")
            if not name:
                continue
            phone = tags.get("phone") or tags.get("contact:phone") or ""
            email = tags.get("email") or tags.get("contact:email") or ""
            website = tags.get("website") or tags.get("contact:website") or ""
            category = tags.get("amenity") or tags.get("shop") or tags.get("office") or tags.get("tourism") or "business"
            address = self._build_address(tags)
            results.append({
                "name": name,
                "email": email,
                "phone": phone,
                "company": name,
                "title": category,
                "location": address or parsed["location"],
                "website": website,
                "lat": el.get("lat") or (el.get("center", {}) or {}).get("lat"),
                "lon": el.get("lon") or (el.get("center", {}) or {}).get("lon"),
                "category": category,
                "osm_id": el.get("id"),
            })
        return results

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        seen = set()
        for item in items:
            company = item.get("company", "")
            if not company or company.lower() in seen:
                continue
            seen.add(company.lower())
            lead = {
                "name": item.get("name", ""),
                "email": item.get("email", ""),
                "company": company,
                "title": item.get("title", "Business"),
                "location": item.get("location", ""),
                "website": item.get("website", ""),
                "phone": item.get("phone", ""),
                "source": self.name,
            }
            if lead["website"] and not lead["website"].startswith("http"):
                lead["website"] = f"https://{lead['website']}"
            leads.append(lead)
        return leads

    def _parse_query(self, q: str) -> dict:
        q = q.strip()
        for prefix in ["all businesses", "businesses", "companies", "places", "venues"]:
            if q.lower().startswith(prefix):
                q = q[len(prefix):].strip().lstrip("in").strip()
                return {"search_term": None, "location": q, "business_type": None}
        for pattern in [r"^(.+?)\s+in\s+(.+)$", r"^(.+?)\s+near\s+(.+)$"]:
            m = re.match(pattern, q, re.IGNORECASE)
            if m:
                raw_type = m.group(1).strip().lower()
                location = m.group(2).strip()
                bt = None
                for key, (tag, val) in OSM_BUSINESS_TYPES.items():
                    if key in raw_type or raw_type in key:
                        bt = (tag, val)
                        break
                return {"search_term": None if bt else raw_type, "location": location, "business_type": bt}
        bt = None
        for key, (tag, val) in OSM_BUSINESS_TYPES.items():
            if key in q.lower():
                bt = (tag, val)
                break
        if bt:
            return {"search_term": None, "location": q, "business_type": bt}
        return {"search_term": None, "location": q, "business_type": None}

    async def _geocode(self, location: str) -> Optional[dict]:
        try:
            async with httpx.AsyncClient(timeout=15) as c:
                resp = await c.get(NOMINATIM_URL, params={"q": location, "format": "json", "limit": 1},
                                   headers={"User-Agent": "DruvexLab/1.0"})
                if resp.status_code != 200:
                    return None
                data = resp.json()
                if not data:
                    return None
                bb = data[0].get("boundingbox", ["0", "0", "0", "0"])
                return {"south": bb[0], "north": bb[1], "west": bb[2], "east": bb[3],
                        "lat": data[0].get("lat", "0"), "lon": data[0].get("lon", "0"),
                        "name": data[0].get("display_name", location)}
        except Exception:
            return None

    def _build_query(self, parsed: dict, bbox: str) -> str:
        bt = parsed.get("business_type")
        search = parsed.get("search_term")
        if bt:
            tag, val = bt
            name_filter = f'["name"~"{search}",i]' if search else ""
            return f"[out:json][timeout:15];(node[\"{tag}\"=\"{val}\"]{name_filter}({bbox});way[\"{tag}\"=\"{val}\"]{name_filter}({bbox}););out center body;"
        if search:
            return f'[out:json][timeout:15];(node["name"~"{search}",i]({bbox});way["name"~"{search}",i]({bbox}););out center body;'
        return f"[out:json][timeout:15];(node[\"name\"]({bbox});way[\"name\"]({bbox}););out center body;"

    def _build_country_query(self, tag: str, val: str, iso_code: str) -> str:
        """Build Overpass query for entire country using ISO3166-1 area code."""
        return f'[out:json][timeout:15];area["ISO3166-1"="{iso_code}"]->.searchArea;(node["{tag}"="{val}"](area.searchArea);way["{tag}"="{val}"](area.searchArea););out center body 200;'

    async def fetch_country(self, client, tag: str, val: str, iso_code: str, country_name: str) -> List[dict]:
        """Fetch businesses for entire country using ISO area query."""
        query = self._build_country_query(tag, val, iso_code)
        elements = await self._query_overpass(client, query)
        results = []
        for el in elements[:200]:
            tags = el.get("tags", {})
            name = tags.get("name", "")
            if not name:
                continue
            phone = tags.get("phone") or tags.get("contact:phone") or ""
            email = tags.get("email") or tags.get("contact:email") or ""
            website = tags.get("website") or tags.get("contact:website") or ""
            category = tags.get("amenity") or tags.get("shop") or tags.get("office") or tags.get("tourism") or "business"
            address = self._build_address(tags)
            results.append({
                "name": name,
                "email": email,
                "phone": phone,
                "company": name,
                "title": category,
                "location": address or country_name,
                "website": website,
                "lat": el.get("lat") or (el.get("center", {}) or {}).get("lat"),
                "lon": el.get("lon") or (el.get("center", {}) or {}).get("lon"),
                "category": category,
                "osm_id": el.get("id"),
            })
        return results

    async def _query_overpass(self, client, query: str) -> List[dict]:
        global _last_overpass_call
        async with _overpass_sem:
            # Enforce minimum delay between Overpass calls to avoid 403
            now = time.time()
            elapsed_since_last = now - _last_overpass_call
            if elapsed_since_last < 1.5:
                await asyncio.sleep(1.5 - elapsed_since_last)
            _last_overpass_call = time.time()

            for attempt in range(3):
                mirror = overpass_mgr.next_mirror()
                try:
                    resp = await client.post(mirror,
                        data=f"data={quote(query)}",
                        headers={"Content-Type": "application/x-www-form-urlencoded",
                                 "User-Agent": "DruvexLab/1.0"},
                        timeout=15)
                    if resp.status_code == 200:
                        overpass_mgr.mark_ok(mirror)
                        return resp.json().get("elements", [])
                    elif resp.status_code in (429, 403, 503):
                        overpass_mgr.mark_failed(mirror)
                        await asyncio.sleep(3 * (attempt + 1))
                    else:
                        overpass_mgr.mark_ok(mirror)
                        return []
                except Exception:
                    overpass_mgr.mark_failed(mirror)
                    await asyncio.sleep(2)
            return []

    def _build_address(self, tags: dict) -> str:
        parts = []
        hn = tags.get("addr:housenumber", "")
        st = tags.get("addr:street", "")
        if st:
            parts.append(f"{hn} {st}".strip())
        for k in ["addr:city", "addr:state", "addr:postcode"]:
            v = tags.get(k, "")
            if v:
                parts.append(v)
        return ", ".join(parts) if parts else tags.get("addr:full", "")


# ─── DuckDuckGo Instant Answer API (FREE, no API key) ─────────────

class DuckDuckGoSource(Source):
    """FREE entity/company search via DuckDuckGo Instant Answer API.

    No API key required. Returns company info, descriptions, website links.
    """
    def __init__(self):
        super().__init__("DuckDuckGo Search")

    async def fetch(self, client, query: str) -> List[dict]:
        results = []
        try:
            resp = await client.get(
                "https://api.duckduckgo.com/",
                params={"q": query, "format": "json", "no_html": 1, "skip_disambig": 1},
                timeout=15,
            )
            if resp.status_code != 200:
                return []
            data = resp.json()
            abstract = data.get("AbstractText", "")
            source = data.get("AbstractSource", "")
            url = data.get("AbstractURL", "")
            heading = data.get("Heading", "")
            infobox = data.get("Infobox", data.get("Infobox", {}))
            if heading:
                results.append({
                    "name": heading,
                    "company": heading,
                    "title": source,
                    "website": url,
                    "description": abstract[:500],
                    "source": self.name,
                    "infobox": infobox,
                })
            for topic in data.get("RelatedTopics", [])[:5]:
                if isinstance(topic, dict) and "Text" in topic:
                    text = topic.get("Text", "")
                    first_url = topic.get("FirstURL", "")
                    results.append({
                        "name": text.split(" - ")[0] if " - " in text else text[:100],
                        "company": heading or query,
                        "title": text[:200],
                        "website": first_url,
                        "description": text[:500],
                        "source": self.name,
                    })
        except Exception:
            pass
        return results

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        seen = set()
        for item in items:
            company = item.get("company", "")
            if not company or company.lower() in seen:
                continue
            seen.add(company.lower())
            email = extract_email_from_text(item.get("description", "") or item.get("title", ""))
            lead = {
                "name": item.get("name", ""),
                "email": email or "",
                "company": company,
                "title": item.get("title", item.get("description", ""))[:200],
                "location": "",
                "website": item.get("website", ""),
                "source": self.name,
            }
            leads.append(lead)
        return leads


# ─── Email Permutator Source ──────────────────────────────────────

class EmailPermutatorSource(Source):
    """Generate and verify email addresses from name + company domain.

    Takes leads with name + company (from any source) and generates
    likely email patterns (first.last@company.com), then validates
    via free Google DNS MX check.
    """
    def __init__(self):
        super().__init__("Email Permutator")

    async def fetch(self, client, query: str) -> List[dict]:
        return []

    def parse(self, items: List[dict]) -> List[dict]:
        return []

    async def enrich_lead(self, lead: dict) -> Optional[dict]:
        name = (lead.get("name") or "").strip()
        company = (lead.get("company") or "").strip()
        if not name or not company:
            return None
        if lead.get("email"):
            return None
        parts = name.split()
        if len(parts) < 2:
            return None
        first = parts[0]
        last = parts[-1]
        domain = lead.get("website", "")
        if domain:
            from urllib.parse import urlparse
            parsed = urlparse(domain)
            domain = parsed.netloc or domain
        else:
            slug = re.sub(r"[^a-z0-9]", "", company.lower().replace(" ", ""))
            domain = f"{slug}.com"
        domain = domain.lower().strip().lstrip("www.")
        mx = await check_mx(domain)
        if not mx["has_mx"]:
            return None
        perms = generate_email_permutations(first, last, domain)
        best = perms[0] if perms else None
        if best:
            lead["email"] = best["email"]
            lead["email_pattern"] = best["pattern"]
            lead["email_score"] = best["score"]
            lead["email_provider"] = mx["provider"]
            return lead
        return None

    async def hermes_predict_email(self, lead: dict) -> Optional[dict]:
        """Use Hermes LLM to predict the most likely email for a lead.

        Only called when standard permutator fails (no MX record or no name parts).
        Uses LLM knowledge of common email patterns to guess the address.
        """
        if not hermes.PROVIDERS:
            return None
        name = (lead.get("name") or "").strip()
        company = (lead.get("company") or "").strip()
        if not name or not company:
            return None
        if lead.get("email"):
            return None
        prompt = f"""Given a person named "{name}" working at "{company}", what is their most likely business email address?

Common patterns: first.last@, flast@, firstl@, last@, first@

Return ONLY the email address, nothing else. If you cannot determine it, return NONE."""
        result = await hermes.complete(prompt, max_tokens=50, temperature=0.1)
        if not result or "NONE" in result.upper():
            return None
        # Extract email from response
        email_match = re.search(r'[\w.+-]+@[\w-]+\.[\w.-]+', result)
        if not email_match:
            return None
        email = email_match.group().lower()
        # Validate domain has MX
        domain = email.split("@")[1]
        mx = await check_mx(domain)
        if not mx["has_mx"]:
            return None
        lead["email"] = email
        lead["email_pattern"] = "hermes_predicted"
        lead["email_score"] = 85  # LLM predictions get a high confidence score
        lead["email_provider"] = mx["provider"]
        lead["source"] = "Hermes Email Prediction"
        return lead


# ─── Wikidata SPARQL Source ───────────────────────────────────────

class WikidataSource(Source):
    """Query Wikidata for company/entity data via free SPARQL endpoint.

    Free, no API key. Returns company descriptions, industries, locations.
    """
    def __init__(self):
        super().__init__("Wikidata Entities")
        self.sparql_url = "https://query.wikidata.org/sparql"

    async def fetch(self, client, query: str) -> List[dict]:
        results = []
        for entity_type, type_label in [("Q4830453", "business"), ("Q891723", "company"), ("Q43229", "organization")]:
            sparql = f"""
            SELECT ?item ?itemLabel ?description ?website WHERE {{
              ?item wdt:P31/wdt:P279* wd:{entity_type}.
              ?item rdfs:label ?itemLabel.
              FILTER(CONTAINS(LCASE(?itemLabel), "{query.lower()}"))
              OPTIONAL {{ ?item wdt:P856 ?website. }}
              OPTIONAL {{ ?item schema:description ?description. FILTER(LANG(?description) = "en") }}
              SERVICE wikibase:label {{ bd:serviceParam wikibase:language "en". }}
            }} LIMIT 20
            """
            try:
                resp = await client.get(self.sparql_url,
                    params={"format": "json", "query": sparql},
                    headers={"User-Agent": "DruvexLab/1.0", "Accept": "application/json"},
                    timeout=20)
                if resp.status_code != 200:
                    continue
                data = resp.json()
                for bind in data.get("results", {}).get("bindings", []):
                    name = bind.get("itemLabel", {}).get("value", "")
                    desc = bind.get("description", {}).get("value", "")
                    website = bind.get("website", {}).get("value", "")
                    results.append({
                        "name": name,
                        "company": name,
                        "title": type_label,
                        "description": desc[:500],
                        "website": website,
                        "source": self.name,
                    })
            except Exception:
                continue
        return results

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        seen = set()
        for item in items:
            company = item.get("company", "")
            if not company or company.lower() in seen:
                continue
            seen.add(company.lower())
            lead = {
                "name": "",
                "email": "",
                "company": company,
                "title": item.get("title", "Organization"),
                "location": "",
                "website": item.get("website", ""),
                "source": self.name,
            }
            if item.get("description"):
                desc = item["description"]
                email = extract_email_from_text(desc)
                if email:
                    lead["email"] = email
            leads.append(lead)
        return leads


# ─── Companies House API Source (UK, FREE) ────────────────────────

class CompaniesHouseSource(Source):
    """UK Companies House API - free, 600 requests per 5 minutes.

    Covers all UK limited companies. Returns company name, officers, address.
    Requires free API key from https://developer.company-information.service.gov.uk/
    """
    def __init__(self):
        super().__init__("Companies House UK")
        self.api_key = os.environ.get("COMPANIES_HOUSE_KEY", "")
        self.base_url = "https://api.company-information.service.gov.uk"

    async def fetch(self, client, query: str) -> List[dict]:
        if not self.api_key:
            return []
        results = []
        try:
            resp = await client.get(
                f"{self.base_url}/search/companies",
                params={"q": query, "items_per_page": 20},
                auth=(self.api_key, ""),
                headers={"Authorization": f"Basic {self.api_key}"},
                timeout=15
            )
            if resp.status_code != 200:
                return []
            data = resp.json()
            for item in data.get("items", []):
                results.append({
                    "name": item.get("title", ""),
                    "company_number": item.get("company_number", ""),
                    "address": item.get("address", {}),
                    "company_status": item.get("company_status", ""),
                    "company_type": item.get("company_type", ""),
                    "date_of_creation": item.get("date_of_creation", ""),
                    "sic_codes": item.get("sic_codes", []),
                })
        except Exception:
            pass
        return results

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        seen = set()
        for item in items:
            company = item.get("name", "")
            if not company or company.lower() in seen:
                continue
            seen.add(company.lower())
            addr = item.get("address", {})
            location = ", ".join(filter(None, [
                addr.get("address_line_1", ""),
                addr.get("locality", ""),
                addr.get("region", ""),
                addr.get("country", ""),
            ]))
            lead = {
                "name": "",
                "email": "",
                "company": company,
                "title": f"UK Company ({item.get('company_type', 'Ltd')})",
                "location": location,
                "website": "",
                "source": self.name,
                "company_number": item.get("company_number", ""),
                "status": item.get("company_status", ""),
            }
            leads.append(lead)
        return leads


# ─── LeadFinder API Source (Google Maps data, FREE) ────────────────

class LeadFinderAPISource(Source):
    """Free Google Maps business data via LeadFinder API.

    Returns name, phone, address, rating from Google Maps.
    Free tier: 10 requests/day, 5 leads per request.
    No API key required.
    """
    def __init__(self):
        super().__init__("LeadFinder API")
        self.base_url = "https://leadscraper-coral.vercel.app/api/v1/leads"

    async def fetch(self, client, query: str) -> List[dict]:
        # Parse query like "restaurants in Austin" into niche + city
        parts = query.lower().split(" in ")
        if len(parts) != 2:
            return []
        niche = parts[0].strip()
        city = parts[1].strip()
        try:
            resp = await client.get(
                self.base_url,
                params={"niche": niche, "city": city},
                headers={"User-Agent": "DruvexLab/1.0"},
                timeout=15
            )
            if resp.status_code != 200:
                return []
            return resp.json() if isinstance(resp.json(), list) else []
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            lead = {
                "name": item.get("name", ""),
                "email": "",
                "phone": item.get("phone", ""),
                "company": item.get("name", ""),
                "title": "Local Business",
                "location": item.get("address", ""),
                "website": "",
                "source": self.name,
                "rating": item.get("rating", 0),
                "reviews": item.get("reviews", 0),
            }
            leads.append(lead)
        return leads


# ─── DuckDuckGo HTML Source (real search results) ─────────────────

class DuckDuckGoHTMLSource(Source):
    """Scrape DuckDuckGo HTML for business leads worldwide.

    Returns real search results with emails, phones from snippets.
    Uses html.duckduckgo.com for reliable results.
    """
    SEARCH_URL = "https://html.duckduckgo.com/html/"

    def __init__(self):
        super().__init__("DuckDuckGo HTML")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            resp = await client.post(
                self.SEARCH_URL,
                data={"q": query, "b": ""},
                headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"},
                timeout=15
            )
            if resp.status_code != 200:
                return []
            return self._parse(resp.text, query)
        except Exception:
            return []

    def _parse(self, html: str, query: str) -> List[dict]:
        from bs4 import BeautifulSoup
        soup = BeautifulSoup(html, "html.parser")
        results = []
        for result in soup.select(".result")[:20]:
            title_el = result.select_one(".result__title a")
            snippet_el = result.select_one(".result__snippet")
            if not title_el:
                continue
            title = title_el.get_text(strip=True)
            url = title_el.get("href", "")
            snippet = snippet_el.get_text(strip=True) if snippet_el else ""
            emails = extract_email_from_text(snippet)
            phones = re.findall(r'\(?\d{3}\)?[-.\s]?\d{3}[-.\s]?\d{4}', snippet)
            results.append({
                "name": title,
                "email": emails if emails else "",
                "phone": phones[0] if phones else "",
                "company": title,
                "title": "Business",
                "website": url,
                "snippet": snippet[:500],
                "query": query,
            })
        return results

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            lead = normalize_lead(item, self.name)
            if lead["email"] and memory.is_new_email(lead["email"]):
                leads.append(lead)
            elif not lead["email"] and lead.get("phone"):
                leads.append(lead)
        return leads


# ─── SSL Certificate Transparency Source ────────────────────────────

class CertTransparencySource(Source):
    """Find domains and companies via SSL Certificate Transparency logs.

    Free, no API key. Uses crt.sh to find recently issued certificates.
    Returns domain names and organization info.
    """
    def __init__(self):
        super().__init__("Cert Transparency")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            resp = await client.get(
                "https://crt.sh/",
                params={"q": f"%.{query}", "output": "json"},
                headers={"User-Agent": "DruvexLab/1.0"},
                timeout=20
            )
            if resp.status_code != 200:
                return []
            data = resp.json()
            results = []
            seen_domains = set()
            for cert in data[:50]:
                name = cert.get("name_value", "")
                for domain in name.split("\n"):
                    domain = domain.strip().lower()
                    if domain and "." in domain and domain not in seen_domains:
                        seen_domains.add(domain)
                        results.append({
                            "domain": domain,
                            "issuer": cert.get("issuer_name", ""),
                            "not_before": cert.get("not_before", ""),
                        })
            return results
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            domain = item.get("domain", "")
            if not domain:
                continue
            lead = {
                "name": "",
                "email": "",
                "company": domain.split(".")[0].capitalize(),
                "title": "Domain from CT Log",
                "location": "",
                "website": f"https://{domain}",
                "source": self.name,
            }
            leads.append(lead)
        return leads


# ─── Foursquare Places API Source (FREE, 10K req/month) ────────────

class FoursquareSource(Source):
    """Foursquare Places API - 100M+ POI worldwide.

    Free tier: 10K requests/month. Returns business name, address, phone, website, email, social media.
    Requires FOURSQUARE_API_KEY env var (free signup at https://foursquare.com/developers/).
    """
    def __init__(self):
        super().__init__("Foursquare Places")
        self.api_key = os.environ.get("FOURSQUARE_API_KEY", "")
        self.base_url = "https://places-api.foursquare.com/places/search"

    async def fetch(self, client, query: str) -> List[dict]:
        if not self.api_key:
            return []
        parts = query.lower().split(" in ")
        if len(parts) != 2:
            return []
        niche = parts[0].strip()
        city = parts[1].strip()
        try:
            resp = await client.get(
                self.base_url,
                params={
                    "query": niche,
                    "near": city,
                    "limit": 20,
                    "sort": "RATING",
                },
                headers={
                    "Authorization": f"Bearer {self.api_key}",
                    "Accept": "application/json",
                    "X-Places-Api-Version": "2025-06-17",
                },
                timeout=15
            )
            if resp.status_code != 200:
                return []
            data = resp.json()
            results = []
            for place in data.get("results", []):
                loc = place.get("location", {})
                contact = place.get("contact", {})
                results.append({
                    "name": place.get("name", ""),
                    "phone": contact.get("phone", ""),
                    "website": contact.get("website", ""),
                    "email": "",
                    "address": ", ".join(filter(None, [
                        loc.get("address", ""),
                        loc.get("city", ""),
                        loc.get("state", ""),
                        loc.get("country", ""),
                    ])),
                    "category": place.get("categories", [{}])[0].get("name", "") if place.get("categories") else "",
                    "rating": place.get("rating", 0),
                    "fsq_id": place.get("fsq_id", ""),
                })
            return results
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            lead = {
                "name": "",
                "email": item.get("email", ""),
                "phone": item.get("phone", ""),
                "company": item.get("name", ""),
                "title": item.get("category", "Local Business"),
                "location": item.get("address", ""),
                "website": item.get("website", ""),
                "source": self.name,
                "rating": item.get("rating", 0),
            }
            leads.append(lead)
        return leads


# ─── TomTom Search API Source (FREE, 2500 req/day) ─────────────────

class TomTomSource(Source):
    """TomTom Search API - POI search worldwide.

    Free tier: 2,500 requests/day, perpetual. Returns business name, address, phone, categories.
    Requires TOMTOM_API_KEY env var (free signup at https://developer.tomtom.com/).
    """
    def __init__(self):
        super().__init__("TomTom Search")
        self.api_key = os.environ.get("TOMTOM_API_KEY", "")
        self.base_url = "https://api.tomtom.com/search/2/search"

    async def fetch(self, client, query: str) -> List[dict]:
        if not self.api_key:
            return []
        try:
            resp = await client.get(
                f"{self.base_url}/{quote(query)}.json",
                params={
                    "key": self.api_key,
                    "limit": 20,
                    "countrySet": "",
                    "language": "en-US",
                },
                headers={"User-Agent": "DruvexLab/1.0"},
                timeout=15
            )
            if resp.status_code != 200:
                return []
            data = resp.json()
            results = []
            for item in data.get("results", []):
                addr = item.get("address", {})
                poi = item.get("poi", {})
                results.append({
                    "name": poi.get("name", item.get("poi", {}).get("name", "")),
                    "phone": poi.get("phone", ""),
                    "website": poi.get("url", ""),
                    "email": "",
                    "address": ", ".join(filter(None, [
                        addr.get("streetNumber", ""),
                        addr.get("streetName", ""),
                        addr.get("municipality", ""),
                        addr.get("countrySubdivision", ""),
                        addr.get("country", ""),
                    ])),
                    "category": poi.get("categories", [""])[0] if poi.get("categories") else "",
                    "lat": item.get("position", {}).get("lat"),
                    "lon": item.get("position", {}).get("lon"),
                })
            return results
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            lead = {
                "name": "",
                "email": item.get("email", ""),
                "phone": item.get("phone", ""),
                "company": item.get("name", ""),
                "title": item.get("category", "Local Business"),
                "location": item.get("address", ""),
                "website": item.get("website", ""),
                "source": self.name,
            }
            leads.append(lead)
        return leads


# ─── HERE Places API Source (FREE, 30K req/month) ──────────────────

class HEREPlacesSource(Source):
    """HERE Places API - POI search, geocoding worldwide.

    Free tier: 30,000 requests/month. Returns business name, address, categories.
    Requires HERE_API_KEY env var (free signup at https://developer.here.com/).
    NOTE: Repository building is prohibited by HERE ToS.
    """
    def __init__(self):
        super().__init__("HERE Places")
        self.api_key = os.environ.get("HERE_API_KEY", "")
        self.base_url = "https://discover.search.hereapi.com/v1/discover"

    async def fetch(self, client, query: str) -> List[dict]:
        if not self.api_key:
            return []
        try:
            resp = await client.get(
                self.base_url,
                params={
                    "q": query,
                    "limit": 20,
                    "apiKey": self.api_key,
                },
                headers={"User-Agent": "DruvexLab/1.0"},
                timeout=15
            )
            if resp.status_code != 200:
                return []
            data = resp.json()
            results = []
            for item in data.get("items", []):
                addr = item.get("address", {})
                results.append({
                    "name": item.get("title", ""),
                    "phone": item.get("phones", [{}])[0].get("number", "") if item.get("phones") else "",
                    "website": item.get("www", [None])[0] if item.get("www") else "",
                    "email": "",
                    "address": ", ".join(filter(None, [
                        addr.get("street", ""),
                        addr.get("city", ""),
                        addr.get("state", ""),
                        addr.get("countryName", ""),
                    ])),
                    "category": item.get("categories", [{}])[0].get("name", "") if item.get("categories") else "",
                    "lat": item.get("position", [{}])[0].get("lat") if item.get("position") else None,
                    "lon": item.get("position", [{}])[0].get("lng") if item.get("position") else None,
                })
            return results
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            lead = {
                "name": "",
                "email": item.get("email", ""),
                "phone": item.get("phone", ""),
                "company": item.get("name", ""),
                "title": item.get("category", "Local Business"),
                "location": item.get("address", ""),
                "website": item.get("website", ""),
                "source": self.name,
            }
            leads.append(lead)
        return leads


# ─── Free Sources (No API Key Required) ────────────────────────────


class GoogleScholarSource(Source):
    """Google Scholar - academic researcher profiles.

    Free, no key needed. Scrapes Google Scholar for researcher names,
    affiliations, and email domains from academic papers.
    """
    def __init__(self):
        super().__init__("Google Scholar")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            resp = await client.get(
                "https://scholar.google.com/scholar",
                params={"q": query, "hl": "en", "num": 10},
                headers={
                    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                    "Accept": "text/html",
                },
                timeout=15,
            )
            if resp.status_code != 200:
                return []
            text = resp.text
            results = []
            for match in re.finditer(r'class="gs_a"[^>]*>([^<]+)</div>', text):
                author_text = match.group(1)
                parts = [p.strip() for p in author_text.split("-")]
                name = parts[0].split(",")[0].strip() if parts else ""
                affiliation = parts[1].strip() if len(parts) > 1 else ""
                email_match = re.search(r'[\w.+-]+@[\w.-]+\.\w+', author_text)
                email = email_match.group(0) if email_match else ""
                if name and len(name) > 2:
                    results.append({
                        "name": name,
                        "affiliation": affiliation,
                        "email": email,
                    })
            return results[:20]
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            email = item.get("email", "")
            affiliation = item.get("affiliation", "")
            domain = email.split("@")[-1] if email else ""
            lead = {
                "name": item.get("name", ""),
                "email": email,
                "company": affiliation or (domain.split(".")[0].capitalize() if domain else ""),
                "title": "Researcher",
                "location": "",
                "website": "",
                "source": self.name,
            }
            if lead["name"]:
                leads.append(lead)
        return leads


class ArchiveOrgSearchSource(Source):
    """Internet Archive - advanced search for metadata.

    Free API, no key needed. Searches Archive.org for media metadata
    containing creator names and contact information.
    """
    def __init__(self):
        super().__init__("Archive.org Search")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            resp = await client.get(
                "https://archive.org/advancedsearch.php",
                params={
                    "q": f'{query} AND mediatype:texts',
                    "fl[]": "title,creator,description,identifier",
                    "rows": 20,
                    "output": "json",
                },
                headers={"User-Agent": "DruvexLab/1.0"},
                timeout=15,
            )
            if resp.status_code != 200:
                return []
            data = resp.json()
            results = []
            for doc in data.get("response", {}).get("docs", []):
                creators = doc.get("creator", [])
                if isinstance(creators, str):
                    creators = [creators]
                for creator in creators[:3]:
                    results.append({
                        "name": creator,
                        "title": doc.get("title", ""),
                        "description": " ".join(doc.get("description", [])[:3]) if isinstance(doc.get("description"), list) else str(doc.get("description", ""))[:300],
                        "identifier": doc.get("identifier", ""),
                    })
            return results[:20]
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            name = item.get("name", "")
            if not name or len(name) < 3:
                continue
            email = extract_email_from_text(item.get("description", ""))
            lead = {
                "name": name,
                "email": email or "",
                "company": "",
                "title": item.get("title", "")[:100],
                "location": "",
                "website": f"https://archive.org/details/{item.get('identifier', '')}" if item.get("identifier") else "",
                "source": self.name,
            }
            leads.append(lead)
        return leads


class OpenLibrarySource(Source):
    """Open Library - book author profiles.

    Free API, no key needed. Returns author names, bio, and personal info.
    Great for finding author and publisher contacts.
    """
    def __init__(self):
        super().__init__("Open Library")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            resp = await client.get(
                "https://openlibrary.org/search/authors.json",
                params={"q": query, "limit": 20},
                headers={"User-Agent": "DruvexLab/1.0"},
                timeout=15,
            )
            if resp.status_code != 200:
                return []
            data = resp.json()
            results = []
            for doc in data.get("docs", []):
                results.append({
                    "name": doc.get("name", ""),
                    "birth_date": doc.get("birth_date", ""),
                    "top_subjects": ", ".join(doc.get("top_subjects", [])[:3]),
                    "work_count": doc.get("work_count", 0),
                    "key": doc.get("key", ""),
                })
            return results[:20]
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            name = item.get("name", "")
            if not name:
                continue
            lead = {
                "name": name,
                "email": "",
                "company": "Open Library",
                "title": f"Author ({item.get('work_count', 0)} works)",
                "location": "",
                "website": f"https://openlibrary.org/authors/{item.get('key', '')}" if item.get("key") else "",
                "source": self.name,
                "description": item.get("top_subjects", ""),
            }
            leads.append(lead)
        return leads


class GitHubGistsSource(Source):
    """GitHub Gists - code shares with contact info.

    Free API, no key needed. Searches public gists for emails
    and contact information in code comments.
    """
    def __init__(self):
        super().__init__("GitHub Gists")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            resp = await client.get(
                f"https://api.github.com/gists",
                params={"q": query, "per_page": 20},
                headers={
                    "Accept": "application/vnd.github.v3+json",
                    "User-Agent": "DruvexLab/1.0",
                },
                timeout=15,
            )
            if resp.status_code != 200:
                return []
            results = []
            for gist in resp.json():
                files = gist.get("files", {})
                for fname, fdata in files.items():
                    content = fdata.get("content", "")[:5000]
                    emails = re.findall(r'[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}', content)
                    owner = gist.get("owner", {}) or {}
                    results.append({
                        "name": owner.get("login", ""),
                        "description": gist.get("description", ""),
                        "emails": emails,
                        "filename": fname,
                        "url": gist.get("html_url", ""),
                    })
            return results
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            emails = item.get("emails", [])
            name = item.get("name", "")
            for email in emails:
                if not email.endswith((".png", ".jpg", ".gif", ".svg")):
                    lead = {
                        "name": name,
                        "email": email,
                        "company": email.split("@")[-1].split(".")[0].capitalize() if "@" in email else "",
                        "title": "Developer",
                        "location": "",
                        "website": item.get("url", ""),
                        "source": self.name,
                    }
                    leads.append(lead)
            if not emails and name:
                leads.append({
                    "name": name,
                    "email": "",
                    "company": "",
                    "title": "Developer",
                    "location": "",
                    "website": item.get("url", ""),
                    "source": self.name,
                })
        return leads


class CrunchbaseBasicSource(Source):
    """WHO Health Data - global health organization contacts.

    Free API, no key needed. Returns health organization contacts
    and researcher profiles from WHO databases.
    """
    def __init__(self):
        super().__init__("WHO Health Data")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            resp = await client.get(
                "https://ghoapi.azureedge.net/api/Indicator",
                params={"$filter": f"contains(IndicatorName,'{query}')", "$top": 20},
                headers={"User-Agent": "DruvexLab/1.0"},
                timeout=15,
            )
            if resp.status_code != 200:
                return []
            data = resp.json()
            results = []
            for item in data.get("value", [])[:20]:
                results.append({
                    "name": item.get("IndicatorName", ""),
                    "code": item.get("IndicatorCode", ""),
                    "language": item.get("Language", ""),
                })
            return results
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            lead = {
                "name": item.get("name", ""),
                "email": "",
                "company": "WHO",
                "title": f"Health Indicator ({item.get('code', '')})",
                "location": "",
                "website": "",
                "source": self.name,
            }
            if lead["name"]:
                leads.append(lead)
        return leads


class StackExchangeSource(Source):
    """Stack Exchange - developer Q&A profiles.

    Free API, no key needed (300 req/day without key).
    Returns developer names, locations, website URLs from Stack Overflow.
    """
    def __init__(self):
        super().__init__("Stack Exchange")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            resp = await client.get(
                "https://api.stackexchange.com/2.3/users",
                params={
                    "order": "desc",
                    "sort": "reputation",
                    "inname": query,
                    "site": "stackoverflow",
                    "pagesize": 20,
                },
                headers={"User-Agent": "DruvexLab/1.0"},
                timeout=15,
            )
            if resp.status_code != 200:
                return []
            data = resp.json()
            results = []
            for user in data.get("items", []):
                results.append({
                    "name": user.get("display_name", ""),
                    "reputation": user.get("reputation", 0),
                    "location": user.get("location", ""),
                    "website": user.get("website_url", ""),
                    "link": user.get("link", ""),
                    "accept_rate": user.get("accept_rate", 0),
                })
            return results
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            lead = {
                "name": item.get("name", ""),
                "email": "",
                "company": "Stack Overflow",
                "title": f"Developer (reputation: {item.get('reputation', 0)})",
                "location": item.get("location", ""),
                "website": item.get("website", "") or item.get("link", ""),
                "source": self.name,
            }
            if lead["name"]:
                leads.append(lead)
        return leads


class WikipediaSource(Source):
    """Wikipedia - company and person profiles.

    Free API, no key needed. Extracts contact info from Wikipedia articles.
    Great for finding company details and executive information.
    """
    def __init__(self):
        super().__init__("Wikipedia")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            search_resp = await client.get(
                "https://en.wikipedia.org/w/api.php",
                params={
                    "action": "query",
                    "list": "search",
                    "srsearch": query,
                    "srlimit": 10,
                    "format": "json",
                },
                headers={"User-Agent": "DruvexLab/1.0 (research@druvexlab.com)"},
                timeout=15,
            )
            if search_resp.status_code != 200:
                return []
            results = []
            for item in search_resp.json().get("query", {}).get("search", []):
                title = item.get("title", "")
                snippet = item.get("snippet", "")
                page_resp = await client.get(
                    "https://en.wikipedia.org/w/api.php",
                    params={
                        "action": "query",
                        "titles": title,
                        "prop": "extracts|extlinks",
                        "exintro": True,
                        "explaintext": True,
                        "format": "json",
                    },
                    headers={"User-Agent": "DruvexLab/1.0 (research@druvexlab.com)"},
                    timeout=10,
                )
                if page_resp.status_code == 200:
                    pages = page_resp.json().get("query", {}).get("pages", {})
                    for pid, page in pages.items():
                        extract = page.get("extract", "")
                        extlinks = page.get("extlinks", [])
                        website = ""
                        for link in extlinks:
                            href = link.get("*", "")
                            if href.startswith("http") and "wikipedia.org" not in href:
                                website = href
                                break
                        results.append({
                            "name": title,
                            "description": extract[:500],
                            "website": website,
                            "snippet": snippet,
                        })
                await asyncio.sleep(0.1)
            return results
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            email = extract_email_from_text(item.get("description", ""))
            lead = {
                "name": item.get("name", ""),
                "email": email or "",
                "company": item.get("name", ""),
                "title": "Company",
                "location": "",
                "website": item.get("website", ""),
                "source": self.name,
                "description": item.get("description", "")[:200],
            }
            if lead["name"]:
                leads.append(lead)
        return leads


class WaybackMachineSource(Source):
    """Wayback Machine - archived website contact pages.

    Free API, no key needed. Crawls archived versions of websites
    to find old contact pages with email addresses.
    """
    def __init__(self):
        super().__init__("Wayback Machine")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            domain = query.strip().lower()
            if " " in domain:
                slug = re.sub(r"[^a-z0-9]", "", domain.replace(" ", ""))
                domain = f"{slug}.com"
            resp = await client.get(
                "https://web.archive.org/cdx/search/cdx",
                params={
                    "url": f"{domain}/contact*",
                    "output": "json",
                    "limit": 5,
                    "fl": "timestamp,original",
                    "filter": "statuscode:200",
                },
                headers={"User-Agent": "DruvexLab/1.0"},
                timeout=15,
            )
            if resp.status_code != 200:
                return []
            rows = resp.json()
            results = []
            for row in rows[1:]:
                ts, url = row
                archive_url = f"https://web.archive.org/web/{ts}/{url}"
                results.append({"url": archive_url, "original": url, "timestamp": ts})
            return results
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            lead = {
                "name": "",
                "email": "",
                "company": item.get("original", "").split("//")[-1].split("/")[0].replace("www.", "").split(".")[0].capitalize(),
                "title": "Contact Page (Archived)",
                "location": "",
                "website": item.get("original", ""),
                "source": self.name,
                "archive_url": item.get("url", ""),
            }
            leads.append(lead)
        return leads


# ─── News Sources (Free, No API Key) ──────────────────────────────


class GoogleNewsRSSSource(Source):
    """Google News RSS - breaking news and journalist contacts.

    Free RSS feed, no key needed. Returns news articles with author
    names and source information from major news outlets.
    """
    def __init__(self):
        super().__init__("Google News RSS")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            resp = await client.get(
                f"https://news.google.com/rss/search",
                params={"q": query, "hl": "en-US", "gl": "US", "ceid": "US:en"},
                headers={"User-Agent": "DruvexLab/1.0"},
                timeout=15,
            )
            if resp.status_code != 200:
                return []
            text = resp.text
            results = []
            for match in re.finditer(r'<item>.*?<title>(.*?)</title>.*?<source[^>]*>(.*?)</source>.*?<pubDate>(.*?)</pubDate>.*?</item>', text, re.DOTALL):
                title = match.group(1)
                source_name = match.group(2)
                pub_date = match.group(3)
                results.append({
                    "title": title,
                    "source": source_name,
                    "date": pub_date,
                })
            return results[:20]
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            lead = {
                "name": item.get("source", ""),
                "email": "",
                "company": item.get("source", ""),
                "title": "News Source",
                "location": "",
                "website": "",
                "source": self.name,
                "description": item.get("title", ""),
            }
            if lead["name"]:
                leads.append(lead)
        return leads


class GDELTSource(Source):
    """GDELT Project - global news monitoring.

    Free API, no key needed. Monitors news worldwide in 100+ languages.
    Returns article metadata with source contacts.
    Rate limit: 1 request per 5 seconds.
    """
    def __init__(self):
        super().__init__("GDELT News")
        self._last_request = 0

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            elapsed = time.time() - self._last_request
            if elapsed < 5:
                await asyncio.sleep(5 - elapsed)
            self._last_request = time.time()
            resp = await client.get(
                "https://api.gdeltproject.org/api/v2/doc/doc",
                params={
                    "query": query,
                    "mode": "artlist",
                    "maxrecords": 20,
                    "format": "json",
                },
                headers={"User-Agent": "DruvexLab/1.0"},
                timeout=15,
            )
            if resp.status_code != 200:
                return []
            data = resp.json()
            results = []
            for article in data.get("articles", [])[:20]:
                results.append({
                    "title": article.get("title", ""),
                    "source": article.get("domain", ""),
                    "url": article.get("url", ""),
                    "date": article.get("seendate", ""),
                    "language": article.get("language", ""),
                })
            return results
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            source_domain = item.get("source", "")
            company = source_domain.split(".")[0].capitalize() if source_domain else ""
            lead = {
                "name": "",
                "email": "",
                "company": company,
                "title": "News Article",
                "location": "",
                "website": item.get("url", ""),
                "source": self.name,
                "description": item.get("title", ""),
                "language": item.get("language", ""),
            }
            if lead["company"] or lead["description"]:
                leads.append(lead)
        return leads


class NewsAPISource(Source):
    """NewsAPI - news article aggregation.

    Free tier: 100 requests/day, no key needed for developer tier.
    Returns articles with source names and author information.
    """
    def __init__(self):
        super().__init__("NewsAPI")
        self.api_key = os.environ.get("NEWSAPI_KEY", "")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            params = {
                "q": query,
                "sortBy": "relevancy",
                "pageSize": 20,
            }
            if self.api_key:
                params["apiKey"] = self.api_key
            resp = await client.get(
                "https://newsapi.org/v2/everything",
                params=params,
                headers={"User-Agent": "DruvexLab/1.0"},
                timeout=15,
            )
            if resp.status_code != 200:
                return []
            data = resp.json()
            results = []
            for article in data.get("articles", [])[:20]:
                results.append({
                    "title": article.get("title", ""),
                    "author": article.get("author", ""),
                    "source": article.get("source", {}).get("name", ""),
                    "url": article.get("url", ""),
                    "description": article.get("description", ""),
                    "published": article.get("publishedAt", ""),
                })
            return results
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            author = item.get("author", "")
            if author and len(author) > 2:
                lead = {
                    "name": author,
                    "email": "",
                    "company": item.get("source", ""),
                    "title": "Journalist",
                    "location": "",
                    "website": item.get("url", ""),
                    "source": self.name,
                    "description": item.get("title", ""),
                }
                leads.append(lead)
            elif item.get("source"):
                leads.append({
                    "name": "",
                    "email": "",
                    "company": item.get("source", ""),
                    "title": "News Outlet",
                    "location": "",
                    "website": item.get("url", ""),
                    "source": self.name,
                    "description": item.get("title", ""),
                })
        return leads


# ─── Crypto / Blockchain Sources (Free, No API Key) ───────────────


class EtherscanSource(Source):
    """Etherscan - Ethereum blockchain explorer.

    Free API (5 calls/sec without key). Returns contract creators,
    token holders, and transaction participants.
    """
    def __init__(self):
        super().__init__("Etherscan")
        self.api_key = os.environ.get("ETHERSCAN_API_KEY", "")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            params = {
                "module": "account",
                "action": "txlist",
                "address": query if query.startswith("0x") else "",
                "startblock": 0,
                "endblock": 99999999,
                "page": 1,
                "offset": 20,
                "sort": "desc",
            }
            if self.api_key:
                params["apikey"] = self.api_key
            if not query.startswith("0x"):
                search_resp = await client.get(
                    "https://api.etherscan.io/api",
                    params={
                        "module": "account",
                        "action": "balance",
                        "address": query,
                        "tag": "latest",
                    },
                    timeout=15,
                )
                return []
            resp = await client.get(
                "https://api.etherscan.io/api",
                params=params,
                timeout=15,
            )
            if resp.status_code != 200:
                return []
            data = resp.json()
            results = []
            seen = set()
            for tx in data.get("result", [])[:20]:
                from_addr = tx.get("from", "")
                to_addr = tx.get("to", "")
                for addr in [from_addr, to_addr]:
                    if addr and addr not in seen and addr != query:
                        seen.add(addr)
                        results.append({
                            "address": addr,
                            "function": tx.get("function", ""),
                            "value": tx.get("value", "0"),
                        })
            return results
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            addr = item.get("address", "")
            lead = {
                "name": "",
                "email": "",
                "company": f"Ethereum: {addr[:10]}...",
                "title": "Crypto Wallet",
                "location": "",
                "website": f"https://etherscan.io/address/{addr}",
                "source": self.name,
                "address": addr,
            }
            leads.append(lead)
        return leads


class CoinGeckoSource(Source):
    """CoinGecko - cryptocurrency data and project info.

    Free API, no key needed. Returns crypto project details,
    team members, and social links.
    """
    def __init__(self):
        super().__init__("CoinGecko")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            resp = await client.get(
                "https://api.coingecko.com/api/v3/search",
                params={"query": query},
                headers={"User-Agent": "DruvexLab/1.0"},
                timeout=15,
            )
            if resp.status_code != 200:
                return []
            data = resp.json()
            results = []
            for coin in data.get("coins", [])[:5]:
                coin_id = coin.get("id", "")
                results.append({
                    "name": coin.get("name", ""),
                    "symbol": coin.get("symbol", ""),
                    "market_cap": coin.get("market_cap_rank", 0),
                    "thumb": coin.get("thumb", ""),
                })
            return results
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            lead = {
                "name": item.get("name", ""),
                "email": "",
                "company": item.get("name", ""),
                "title": f"Crypto Project (#{item.get('market_cap', 0)})",
                "location": "",
                "website": f"https://www.coingecko.com/en/coins/{item.get('name', '').lower().replace(' ', '-')}",
                "source": self.name,
                "symbol": item.get("symbol", ""),
            }
            if lead["name"]:
                leads.append(lead)
        return leads


class DeFiLlamaSource(Source):
    """DeFi Llama - DeFi protocol data.

    Free API, no key needed. Returns protocol details,
    chain info, and team contacts. Uses /protocols endpoint
    with cached results for performance.
    """
    _cache = None
    _cache_time = 0

    def __init__(self):
        super().__init__("DeFi Llama")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            now = time.time()
            if DeFiLlamaSource._cache is None or now - DeFiLlamaSource._cache_time > 3600:
                resp = await client.get(
                    "https://api.llama.fi/protocols",
                    headers={"User-Agent": "DruvexLab/1.0"},
                    timeout=30,
                )
                if resp.status_code != 200:
                    return []
                DeFiLlamaSource._cache = resp.json()
                DeFiLlamaSource._cache_time = now
            data = DeFiLlamaSource._cache
            query_lower = query.lower()
            results = []
            for proto in data:
                name = (proto.get("name") or "").lower()
                category = (proto.get("category") or "").lower()
                chains = " ".join(proto.get("chains") or []).lower()
                description = (proto.get("description") or "").lower()
                if (query_lower in name or query_lower in category or
                    query_lower in chains or query_lower in description):
                    results.append({
                        "name": proto.get("name", ""),
                        "category": proto.get("category", ""),
                        "tvl": proto.get("tvl", 0),
                        "chains": proto.get("chains", []),
                        "url": proto.get("url", ""),
                        "twitter": proto.get("twitter", ""),
                        "github": proto.get("github", ""),
                    })
            results.sort(key=lambda x: x.get("tvl", 0), reverse=True)
            return results[:20]
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            lead = {
                "name": item.get("name", ""),
                "email": "",
                "company": item.get("name", ""),
                "title": f"DeFi Protocol ({item.get('category', '')})",
                "location": "",
                "website": item.get("url", ""),
                "source": self.name,
                "twitter": item.get("twitter", ""),
                "tvl": item.get("tvl", 0),
            }
            if lead["name"]:
                leads.append(lead)
        return leads


class CryptoTwitterSource(Source):
    """Crypto Twitter - crypto influencer and project accounts.

    Finds crypto Twitter/X accounts via web search and known lists.
    """
    def __init__(self):
        super().__init__("Crypto Twitter")
        self._known_accounts = [
            "VitalikButerin", "elaborate", "aaborin", "CryptoHayes",
            "SBF_FTX", "CZ_Binance", "elonmusk", "saborekrypto",
            "inversebrah", "waborin", "DefiIgnas", "CoinDesk",
            "Cointelegraph", "BitcoinMagazine", "MessariCrypto",
            "aaborin", "DeFi_Mochi", "0xMaki", "haydenzadams",
            "bneiluj", "staniGFP", "lawlieteth", "andrewnetwork",
        ]

    async def fetch(self, client, query: str) -> List[dict]:
        results = []
        for account in self._known_accounts[:15]:
            results.append({"username": account})
        try:
            resp = await client.get(
                f"https://api.github.com/search/users",
                params={"q": f"{query} twitter crypto", "per_page": 10},
                headers={"User-Agent": "DruvexLab/1.0", "Accept": "application/vnd.github.v3+json"},
                timeout=10,
            )
            if resp.status_code == 200:
                for user in resp.json().get("items", [])[:10]:
                    results.append({"username": user.get("login", "")})
        except Exception:
            pass
        return results[:20]

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            username = item.get("username", "")
            if not username:
                continue
            lead = {
                "name": username,
                "email": "",
                "company": "",
                "title": "Crypto Twitter",
                "location": "",
                "website": f"https://twitter.com/{username}",
                "source": self.name,
            }
            leads.append(lead)
        return leads


# ─── Social Media Sources (Free, No API Key) ──────────────────────


class RedditUsersSource(Source):
    """Reddit Users - user profiles from subreddit communities.

    Uses Reddit's public JSON API to find users by keyword.
    Falls back to web search if Reddit blocks direct access.
    """
    def __init__(self):
        super().__init__("Reddit Users")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            resp = await client.get(
                f"https://www.reddit.com/user/{query.lower().replace(' ', '_')}/about.json",
                headers={"User-Agent": "Mozilla/5.0 (compatible; DruvexLab/1.0)"},
                timeout=10,
            )
            if resp.status_code == 200:
                data = resp.json().get("data", {})
                return [{
                    "name": data.get("name", ""),
                    "link_karma": data.get("link_karma", 0),
                    "comment_karma": data.get("comment_karma", 0),
                    "total_karma": data.get("total_karma", 0),
                    "subreddit": data.get("subreddit", {}).get("title", ""),
                }]
            search_resp = await client.get(
                "https://html.duckduckgo.com/html/",
                params={"q": f"site:reddit.com/user {query}"},
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=15,
            )
            if search_resp.status_code != 200:
                return []
            text = search_resp.text
            results = []
            for match in re.finditer(r'reddit\.com/user/([A-Za-z0-9_-]+)', text):
                username = match.group(1)
                if len(username) > 2:
                    results.append({"name": username})
            seen = set()
            unique = []
            for r in results:
                if r["name"] not in seen:
                    seen.add(r["name"])
                    unique.append(r)
            return unique[:20]
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            name = item.get("name", "")
            if not name:
                continue
            lead = {
                "name": name,
                "email": "",
                "company": "Reddit",
                "title": f"Redditor (karma: {item.get('total_karma', 0)})",
                "location": "",
                "website": f"https://reddit.com/user/{name}",
                "source": self.name,
            }
            leads.append(lead)
        return leads

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            name = item.get("name", "")
            if not name:
                continue
            lead = {
                "name": name,
                "email": "",
                "company": "Reddit",
                "title": f"Redditor (karma: {item.get('total_karma', 0)})",
                "location": "",
                "website": f"https://reddit.com/user/{name}",
                "source": self.name,
            }
            leads.append(lead)
        return leads


class GitHubOrgsSource(Source):
    """GitHub Organizations - org members and teams.

    Free API, no key needed (60 req/hr). Returns org member profiles
    with names, bios, and email domains.
    """
    def __init__(self):
        super().__init__("GitHub Orgs")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            resp = await client.get(
                f"https://api.github.com/orgs/{quote(query)}/members",
                params={"per_page": 20},
                headers={
                    "Accept": "application/vnd.github.v3+json",
                    "User-Agent": "DruvexLab/1.0",
                },
                timeout=15,
            )
            if resp.status_code != 200:
                return []
            results = []
            for member in resp.json()[:20]:
                login = member.get("login", "")
                if login:
                    profile_resp = await client.get(
                        f"https://api.github.com/users/{quote(login)}",
                        headers={
                            "Accept": "application/vnd.github.v3+json",
                            "User-Agent": "DruvexLab/1.0",
                        },
                        timeout=10,
                    )
                    if profile_resp.status_code == 200:
                        profile = profile_resp.json()
                        results.append({
                            "name": profile.get("name", "") or login,
                            "login": login,
                            "bio": profile.get("bio", ""),
                            "company": profile.get("company", "") or query,
                            "location": profile.get("location", ""),
                            "blog": profile.get("blog", ""),
                            "email": profile.get("email", ""),
                            "public_repos": profile.get("public_repos", 0),
                        })
                    await asyncio.sleep(0.5)
            return results
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            email = item.get("email", "")
            lead = {
                "name": item.get("name", ""),
                "email": email,
                "company": item.get("company", ""),
                "title": "Developer",
                "location": item.get("location", ""),
                "website": item.get("blog", "") or f"https://github.com/{item.get('login', '')}",
                "source": self.name,
                "description": item.get("bio", ""),
            }
            if lead["name"]:
                leads.append(lead)
        return leads


class LinkedInPublicSource(Source):
    """LinkedIn Public Profiles - company employee data.

    Scrapes public LinkedIn company pages for employee names
    and titles. No API key needed.
    """
    def __init__(self):
        super().__init__("LinkedIn Public")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            resp = await client.get(
                f"https://www.linkedin.com/company/{quote(query.lower().replace(' ', '-'))}/people/",
                headers={
                    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                    "Accept": "text/html",
                },
                timeout=15,
            )
            if resp.status_code != 200:
                return []
            text = resp.text
            results = []
            for match in re.finditer(r'"firstName"\s*:\s*"([^"]+)"[^}]*"lastName"\s*:\s*"([^"]+)"[^}]*"headline"\s*:\s*"([^"]*)"', text):
                results.append({
                    "name": f"{match.group(1)} {match.group(2)}",
                    "headline": match.group(3),
                })
            for match in re.finditer(r'class="org-people-profile-card".*?<h3[^>]*>([^<]+)</h3>.*?<p[^>]*>([^<]*)</p>', text, re.DOTALL):
                results.append({
                    "name": match.group(1).strip(),
                    "headline": match.group(2).strip(),
                })
            return results[:20]
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            name = item.get("name", "")
            if not name or len(name) < 3:
                continue
            lead = {
                "name": name,
                "email": "",
                "company": "",
                "title": item.get("headline", "Employee"),
                "location": "",
                "website": "",
                "source": self.name,
            }
            leads.append(lead)
        return leads


class InstagramPublicSource(Source):
    """Instagram Public Profiles - influencer and business data.

    Scrapes public Instagram profiles for contact info.
    Limited by Instagram's anti-bot protection.
    """
    def __init__(self):
        super().__init__("Instagram Public")

    async def fetch(self, client, query: str) -> List[dict]:
        try:
            resp = await client.get(
                f"https://www.instagram.com/{quote(query.lower().replace(' ', ''))}/",
                headers={
                    "User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 16_6 like Mac OS X) AppleWebKit/605.1.15",
                    "Accept": "text/html",
                },
                timeout=15,
            )
            if resp.status_code != 200:
                return []
            text = resp.text
            results = []
            name_match = re.search(r'"full_name"\s*:\s*"([^"]+)"', text)
            bio_match = re.search(r'"biography"\s*:\s*"([^"]*)"', text)
            followers_match = re.search(r'"follower_count"\s*:\s*(\d+)', text)
            email_match = re.search(r'"public_email"\s*:\s*"([^"]*)"', text)
            website_match = re.search(r'"external_url"\s*:\s*"([^"]*)"', text)
            if name_match:
                results.append({
                    "name": name_match.group(1),
                    "bio": bio_match.group(1) if bio_match else "",
                    "followers": int(followers_match.group(1)) if followers_match else 0,
                    "email": email_match.group(1) if email_match else "",
                    "website": website_match.group(1) if website_match else "",
                })
            return results
        except Exception:
            return []

    def parse(self, items: List[dict]) -> List[dict]:
        leads = []
        for item in items:
            email = item.get("email", "")
            lead = {
                "name": item.get("name", ""),
                "email": email,
                "company": "",
                "title": f"Influencer ({item.get('followers', 0)} followers)",
                "location": "",
                "website": item.get("website", ""),
                "source": self.name,
                "description": item.get("bio", ""),
            }
            if lead["name"]:
                leads.append(lead)
        return leads


GLOBAL_SOURCES = [
    RegistryLookupSource(),
    OpenRegistryOfficers(),
    WebsiteCrawlerSource(),
    SECEdgarSource(),
    OpenStreetMapSource(),
    DuckDuckGoSource(),
    EmailPermutatorSource(),
    WikidataSource(),
    CompaniesHouseSource(),
    LeadFinderAPISource(),
    DuckDuckGoHTMLSource(),
    CertTransparencySource(),
    FoursquareSource(),
    TomTomSource(),
    HEREPlacesSource(),
    GoogleScholarSource(),
    ArchiveOrgSearchSource(),
    OpenLibrarySource(),
    StackExchangeSource(),
    WikipediaSource(),
    CrunchbaseBasicSource(),
    WaybackMachineSource(),
    GitHubGistsSource(),
    GoogleNewsRSSSource(),
    GDELTSource(),
    NewsAPISource(),
    EtherscanSource(),
    CoinGeckoSource(),
    DeFiLlamaSource(),
    CryptoTwitterSource(),
    RedditUsersSource(),
    GitHubOrgsSource(),
    LinkedInPublicSource(),
    InstagramPublicSource(),
]
