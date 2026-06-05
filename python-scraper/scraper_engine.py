import asyncio
import json
import time
import hashlib
import re
import os
import sys
import logging
import random
from datetime import datetime
from typing import Dict, List, Any, Optional, Set, Tuple
from urllib.parse import quote, urlparse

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
from base_source import Source, normalize_lead, score_lead, get_domain, extract_email_from_text, safe_get, rate_limiter, make_lead_id
from global_sources import hermes

OUTPUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "leads_output")
os.makedirs(OUTPUT_DIR, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s: %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(
            os.path.join(OUTPUT_DIR, "scraper.log"),
            mode="a", encoding="utf-8",
        ),
    ],
)
logger = logging.getLogger(__name__)

# Hourly report tracking
_last_hourly_report = time.time()
HOURLY_REPORT_INTERVAL = 3600  # 1 hour in seconds
_session_start = time.time()
_total_leads_this_session = 0



GITHUB_TOKENS = [t.strip() for t in os.environ.get("GITHUB_PAT", "").split(",") if t.strip()]
GITHUB_TOKEN = GITHUB_TOKENS[0] if GITHUB_TOKENS else ""
if not GITHUB_TOKEN:
    print("""
  WARNING: GITHUB_PAT not set. Set it to get 90+ leads:
  Windows: $env:GITHUB_PAT="ghp_xxx"
  Linux:   export GITHUB_PAT="ghp_xxx"
  Get one at: https://github.com/settings/tokens
  Without it: ~60 GitHub API req/hr (with PAT: 5000/hr)
  Only GitHub profiles can produce 90+ leads
  Multiple tokens: GITHUB_PAT="token1,token2,token3"
""")
GEMINI_KEY = os.environ.get("GEMINI_API_KEY", "")
_token_index = 0
_token_lock = __import__("threading").Lock()

def get_next_token() -> str:
    global _token_index
    if not GITHUB_TOKENS:
        return ""
    with _token_lock:
        t = GITHUB_TOKENS[_token_index % len(GITHUB_TOKENS)]
        _token_index += 1
        return t





def get_completion_estimate(current_leads: int, target_leads: int, elapsed: float) -> str:
    """Estimate time remaining based on current pace."""
    if current_leads == 0 or elapsed < 1:
        return "calculating..."
    rate = current_leads / elapsed
    remaining = target_leads - current_leads
    if rate > 0 and remaining > 0:
        secs = remaining / rate
        if secs < 60:
            return f"{secs:.0f}s remaining"
        elif secs < 3600:
            return f"{secs/60:.1f}min remaining"
        else:
            return f"{secs/3600:.1f}hrs remaining"
    return "near completion"


def flush_hourly_report(exporter, iteration_leads: list, iteration: int, total_iterations: int):
    """Auto-save leads every hour and print progress report."""
    global _last_hourly_report, _total_leads_this_session
    now = time.time()
    if now - _last_hourly_report < HOURLY_REPORT_INTERVAL and iteration < total_iterations - 1:
        return False

    elapsed = now - _session_start
    _total_leads_this_session += len(iteration_leads)
    stats = memory.get_stats()
    est = get_completion_estimate(_total_leads_this_session, 100_000_000, elapsed)

    report = (
        f"\n{'='*60}\n"
        f"HOURLY LEAD REPORT\n"
        f"{'='*60}\n"
        f"Time elapsed:        {elapsed/60:.1f} minutes\n"
        f"Leads this session:  {_total_leads_this_session}\n"
        f"Leads archived:      {stats['leads_archived']}\n"
        f"Unique emails:       {stats['unique_emails_seen']}\n"
        f"Sources tracked:     {stats['sources_tracked']}\n"
        f"Iteration:           {iteration+1}/{total_iterations}\n"
        f"Rate:                {_total_leads_this_session/max(elapsed,1):.1f} leads/sec\n"
        f"ETA to 100M:         {est}\n"
        f"{'='*60}\n"
    )
    logger.info(report)

    # Save hourly snapshot
    ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    snapshot_path = os.path.join(OUTPUT_DIR, f"hourly_report_{ts}.json")
    try:
        report_data = {
            "timestamp": ts,
            "elapsed_minutes": round(elapsed / 60, 1),
            "leads_this_session": _total_leads_this_session,
            "leads_archived": stats["leads_archived"],
            "unique_emails": stats["unique_emails_seen"],
            "sources_tracked": stats["sources_tracked"],
            "rate_leads_per_sec": round(_total_leads_this_session / max(elapsed, 1), 2),
            "iteration": iteration + 1,
            "total_iterations": total_iterations,
        }
        with open(snapshot_path, "w") as f:
            json.dump(report_data, f, indent=2)
        logger.info(f"  Hourly report saved: {snapshot_path}")
    except Exception as e:
        logger.debug(f"  Failed to save hourly report: {e}")

    _last_hourly_report = now
    return True


class GitHubUserSearch(Source):
    def __init__(self):
        super().__init__("GitHub User Search")
        self.has_token = bool(GITHUB_TOKEN)

    async def fetch(self, client, query):
        token = get_next_token()
        gh_headers = {"Authorization": f"token {token}"} if token else {}
        bio = " in:bio" if any(q in query.lower() for q in ["ceo", "cto", "founder", "vp", "head of", "director", "coo", "cmo", "cfo", "chief", "building", "engineer", "president", "partner"]) else ""
        url = f"https://api.github.com/search/users?q={quote(query)}{bio}+type:user&per_page=100&sort=followers"
        resp = await safe_get(client, url, self.name, headers=gh_headers)
        if resp is None:
            return []
        data = resp.json()
        users = data.get("items", [])
        results = []
        if self.has_token:
            for u in users[:10]:
                ulogin = u.get("login", "")
                uresp = await safe_get(client, f"https://api.github.com/users/{quote(ulogin)}", f"{self.name}(profile)", headers={"Authorization": f"token {get_next_token()}"} if GITHUB_TOKENS else {})
                if uresp is None:
                    continue
                results.append(uresp.json())
        return results

    def parse(self, users):
        leads = []
        for u in users:
            lead = normalize_lead(u, self.name)
            if lead["email"] and memory.is_new_email(lead["email"]):
                leads.append(lead)
            elif not lead["email"] and lead["name"]:
                leads.append(lead)
        return leads


class GitHubRepoSearch(Source):
    def __init__(self):
        super().__init__("GitHub Repo Search")
        self.has_token = bool(GITHUB_TOKEN)

    async def fetch(self, client, query):
        token = get_next_token()
        gh_headers = {"Authorization": f"token {token}"} if token else {}
        url = f"https://api.github.com/search/repositories?q={quote(query)}+in:readme&sort=stars&order=desc&per_page=50"
        resp = await safe_get(client, url, self.name, headers=gh_headers)
        if resp is None:
            return []
        repos = resp.json().get("items", [])
        results = []
        for repo in repos[:10]:
            full_name = repo.get("full_name", "")
            if self.has_token:
                owner = repo.get("owner", {})
                if owner:
                    owner_url = owner.get("url", "")
                    if owner_url:
                        uresp = await safe_get(client, owner_url, f"{self.name}(owner)", headers={"Authorization": f"token {get_next_token()}"} if GITHUB_TOKENS else {})
                        if uresp:
                            results.append(uresp.json())
                contrib_url = repo.get("contributors_url", "")
                if contrib_url:
                    cresp = await safe_get(client, contrib_url + "?per_page=3", f"{self.name}(contrib)", headers={"Authorization": f"token {get_next_token()}"} if GITHUB_TOKENS else {})
                    if cresp:
                        for c in cresp.json()[:3]:
                            if c.get("login"):
                                cp_url = c.get("url", "")
                                if cp_url:
                                    cp_resp = await safe_get(client, cp_url, f"{self.name}(contrib-profile)", headers={"Authorization": f"token {get_next_token()}"} if GITHUB_TOKENS else {})
                                    if cp_resp:
                                        results.append(cp_resp.json())
            else:
                email = extract_email_from_text(repo.get("description", "") or "")
                if email:
                    results.append(repo.get("owner", {}) or {})
                    results[-1]["email"] = email
        return results

    def parse(self, users):
        leads = []
        seen = set()
        for u in users:
            uid = u.get("id") or u.get("login", "")
            if uid in seen:
                continue
            seen.add(uid)
            lead = normalize_lead(u, self.name)
            if lead["email"] and memory.is_new_email(lead["email"]):
                leads.append(lead)
        return leads


class HNAlgolia(Source):
    def __init__(self):
        super().__init__("HackerNews Algolia")

    async def fetch(self, client, query):
        url = f"https://hn.algolia.com/api/v1/search?query={quote(query)}&tags=story&hitsPerPage=50"
        resp = await safe_get(client, url, self.name)
        if resp is None:
            return []
        data = resp.json()
        hits = data.get("hits", [])
        results = []
        for hit in hits:
            author = hit.get("author", "")
            title = hit.get("title", "")
            url_field = hit.get("url", "")
            points = hit.get("points", 0)
            if points < 5:
                continue
            results.append({
                "name": author,
                "title": title,
                "website": url_field,
                "description": hit.get("story_text", "")[:500],
                "points": points,
            })
        return results

    def parse(self, items):
        leads = []
        for item in items:
            email = extract_email_from_text(item.get("description", "") or item.get("title", ""))
            lead = {
                "name": item.get("name", ""),
                "email": email or "",
                "company": "",
                "title": item.get("title", "")[:200],
                "location": "",
                "website": item.get("website", ""),
                "source": self.name,
                "query": item.get("query", ""),
            }
            if lead["email"] and memory.is_new_email(lead["email"]):
                leads.append(lead)
            elif not lead["email"] and lead["name"]:
                lead["email"] = ""
                leads.append(lead)
        return leads


class HNUsers(Source):
    def __init__(self):
        super().__init__("HackerNews Users")

    async def fetch(self, client, query):
        results = []
        search_url = f"https://hn.algolia.com/api/v1/search?query={quote(query)}&tags=story&hitsPerPage=50"
        resp = await safe_get(client, search_url, self.name)
        if resp is None:
            return []
        authors = set()
        for hit in resp.json().get("hits", []):
            author = hit.get("author", "")
            if author and len(author) > 2:
                authors.add(author)
        for author in list(authors)[:5]:
            profile_url = f"https://hn.algolia.com/api/v1/users/{quote(author)}"
            presp = await safe_get(client, profile_url, f"{self.name}(profile)", timeout=10)
            if presp:
                udata = presp.json()
                about = udata.get("about", "")[:500]
                email = extract_email_from_text(about)
                results.append({
                    "name": author,
                    "email": email or "",
                    "title": about[:200] if about else "Hacker News User",
                    "karma": udata.get("karma", 0),
                })
        return results

    def parse(self, items):
        leads = []
        for item in items:
            lead = {
                "name": item.get("name", ""),
                "email": item.get("email", ""),
                "company": "",
                "title": item.get("title", "Hacker News User"),
                "location": "",
                "website": f"https://news.ycombinator.com/user?id={item.get('name', '')}",
                "source": self.name,
            }
            if lead["email"]:
                if memory.is_new_email(lead["email"]):
                    leads.append(lead)
            else:
                leads.append(lead)
        return leads


class DevToArticles(Source):
    def __init__(self):
        super().__init__("Dev.to Articles")

    async def fetch(self, client, query):
        url = f"https://dev.to/api/articles?tag={quote(query)}&per_page=50"
        resp = await safe_get(client, url, self.name)
        if resp is None:
            return []
        return resp.json()

    def parse(self, articles):
        leads = []
        for a in articles:
            user = a.get("user", {}) or {}
            lead = normalize_lead({
                "name": user.get("name", ""),
                "email": user.get("email", ""),
                "username": user.get("username", ""),
                "title": a.get("title", ""),
                "description": a.get("description", ""),
                "website": user.get("website_url", "") or a.get("url", ""),
                "location": user.get("location", ""),
            }, self.name)
            if not lead["email"]:
                continue
            if memory.is_new_email(lead["email"]):
                leads.append(lead)
        return leads


class PyPIMaintainers(Source):
    def __init__(self):
        super().__init__("PyPI Maintainers")

    async def fetch(self, client, query):
        url = f"https://pypi.org/simple/{quote(query)}/"
        resp = await safe_get(client, url, self.name)
        if resp is None:
            return []
        email = extract_email_from_text(resp.text)
        return [{"name": query, "email": email or ""}]

    def parse(self, items):
        leads = []
        for item in items:
            lead = normalize_lead(item, self.name)
            if lead["email"] and memory.is_new_email(lead["email"]):
                leads.append(lead)
        return leads


class NPMMaintainers(Source):
    def __init__(self):
        super().__init__("NPM Maintainers")

    async def fetch(self, client, query):
        url = f"https://registry.npmjs.org/{quote(query)}"
        resp = await safe_get(client, url, self.name)
        if resp is None:
            return []
        data = resp.json()
        results = []
        for m in data.get("maintainers", []):
            results.append({
                "name": m.get("name", ""),
                "email": m.get("email", ""),
            })
        return results

    def parse(self, items):
        leads = []
        for item in items:
            lead = normalize_lead(item, self.name)
            if lead["email"] and memory.is_new_email(lead["email"]):
                leads.append(lead)
        return leads


class DockerHub(Source):
    def __init__(self):
        super().__init__("DockerHub")

    async def fetch(self, client, query):
        url = f"https://hub.docker.com/v2/repositories/{quote(query)}/?page_size=25"
        resp = await safe_get(client, url, self.name)
        if resp is None:
            return []
        data = resp.json()
        results = data.get("results", [])
        out = []
        for r in results[:10]:
            name = r.get("name", "")
            owner = r.get("user", "") or r.get("namespace", "") or ""
            pull_count = r.get("pull_count", 0)
            out.append({
                "name": name,
                "company": owner,
                "title": f"DockerHub Publisher ({pull_count} pulls)" if pull_count else "DockerHub Publisher",
            })
        return out

    def parse(self, items):
        return [normalize_lead(item, self.name) for item in items if item.get("name")]


class GitLabUsers(Source):
    def __init__(self):
        super().__init__("GitLab Users")

    async def fetch(self, client, query):
        url = f"https://gitlab.com/api/v4/users?search={quote(query)}&per_page=20"
        resp = await safe_get(client, url, self.name)
        if resp is None:
            return []
        return resp.json()

    def parse(self, users):
        leads = []
        for u in users:
            lead = normalize_lead({
                "name": u.get("name", ""),
                "email": u.get("email", "") or u.get("public_email", ""),
                "username": u.get("username", ""),
                "website": u.get("web_url", "") or u.get("website_url", ""),
                "location": u.get("location", ""),
            }, self.name)
            if lead["email"] and memory.is_new_email(lead["email"]):
                leads.append(lead)
        return leads


class ProductHunt(Source):
    def __init__(self):
        super().__init__("Product Hunt")

    async def fetch(self, client, query):
        url = f"https://api.producthunt.com/v1/posts?search[query]={quote(query)}&per_page=20"
        resp = await safe_get(client, url, self.name, headers={"Accept": "application/json", "Host": "api.producthunt.com"})
        if resp is None:
            return []
        data = resp.json()
        posts = data.get("posts", [])
        results = []
        for p in posts[:10]:
            user = p.get("user", {}) or {}
            results.append({
                "name": user.get("name", "") or p.get("name", ""),
                "email": user.get("email", "") or "",
                "title": user.get("headline", "") or p.get("tagline", ""),
                "website": user.get("website_url", "") or p.get("redirect_url", ""),
                "company": p.get("name", ""),
            })
        return results

    def parse(self, items):
        leads = []
        for item in items:
            lead = normalize_lead(item, self.name)
            if lead["email"] and memory.is_new_email(lead["email"]):
                leads.append(lead)
        return leads


class RedditSubmissions(Source):
    def __init__(self):
        super().__init__("Reddit Submissions")

    async def fetch(self, client, query):
        url = f"https://www.reddit.com/search.json?q={quote(query)}&limit=25&sort=top&t=year"
        resp = await safe_get(client, url, self.name, headers={"User-Agent": "Mozilla/5.0 (compatible; DruvexBot/1.0)"})
        if resp is None:
            return []
        data = resp.json()
        children = data.get("data", {}).get("children", [])
        results = []
        for child in children[:15]:
            d = child.get("data", {})
            author = d.get("author", "")
            title = d.get("title", "")
            selftext = d.get("selftext", "")[:300]
            subreddit = d.get("subreddit", "")
            results.append({
                "name": author,
                "title": title,
                "description": selftext,
                "company": subreddit,
            })
        return results

    def parse(self, items):
        leads = []
        for item in items:
            email = extract_email_from_text(item.get("description", ""))
            lead = normalize_lead({
                "name": item.get("name", ""),
                "email": email or "",
                "title": item.get("title", ""),
                "company": item.get("company", ""),
            }, self.name)
            leads.append(lead)
        return leads


SOURCES: List[Source] = [
    GitHubUserSearch(),
    GitHubRepoSearch(),
    HNAlgolia(),
    DevToArticles(),
    PyPIMaintainers(),
    NPMMaintainers(),
    DockerHub(),
    GitLabUsers(),
    RedditSubmissions(),
]

# Add global sources (worldwide coverage)
try:
    from global_sources import GLOBAL_SOURCES as GLOBAL_SRC_LIST
    for gs in GLOBAL_SRC_LIST:
        SOURCES.append(gs)
    if GLOBAL_SRC_LIST:
        logger.info(f"Loaded {len(GLOBAL_SRC_LIST)} global sources: {[s.name for s in GLOBAL_SRC_LIST]}")
except Exception as e:
    logger.debug(f"Global sources not loaded: {e}")

INDUSTRIES = [
    "SaaS", "Fintech", "Healthtech", "AI", "Cybersecurity",
    "DevOps", "E-commerce", "Edtech", "CleanTech", "AgriTech",
    "Web3", "Developer Tools", "Marketplace", "LegalTech", "HR Tech",
    "MarTech", "PropTech", "InsurTech", "BioTech", "MedTech",
]

CITIES = [
    "New York", "London", "San Francisco", "Los Angeles", "Chicago",
    "Toronto", "Sydney", "Berlin", "Paris", "Singapore",
    "Dubai", "Amsterdam", "Tokyo", "Seoul", "Mumbai",
    "Austin", "Miami", "Seattle", "Denver", "Boston",
    "Melbourne", "Vancouver", "Dublin", "Stockholm", "Tel Aviv",
]

# ─── MASSIVE QUERY GENERATOR (target: 6,667+ queries for 100K tasks) ──

_ROLES = [
    "CEO", "CTO", "COO", "CFO", "CMO", "CIO", "CISO", "CDO",
    "Founder", "Co-founder", "Owner", "Managing Director",
    "President", "Vice President", "Director", "Head of",
    "VP Engineering", "VP Sales", "VP Marketing", "VP Operations",
    "Head of Engineering", "Head of Product", "Head of Marketing",
    "General Manager", "Country Manager", "Regional Director",
    "Chief Technology Officer", "Chief Executive Officer",
    "Chief Operating Officer", "Chief Financial Officer",
    "Chief Marketing Officer", "Chief Revenue Officer",
    "Partner", "Principal", "Associate Director",
    "Executive Director", "Non-executive Director",
    "Board Member", "Chairman", "Presidente Ejecutivo",
    "Geschäftsführer", "Directeur Général", "Direttore Generale",
]

_INDUSTRIES = [
    "tech", "SaaS", "fintech", "healthtech", "edtech", "legaltech",
    "ecommerce", "AI", "blockchain", "cybersecurity", "cloud",
    "digital agency", "marketing agency", "consulting",
    "real estate", "finance", "banking", "insurance",
    "healthcare", "pharma", "biotech", "medtech",
    "manufacturing", "logistics", "supply chain", "energy",
    "retail", "hospitality", "tourism", "food",
    "automotive", "aerospace", "defense", "mining",
    "agriculture", "education", "media", "entertainment",
    "gaming", "fitness", "wellness", "beauty",
    "legal", "accounting", "architecture", "engineering",
    "construction", "telecommunications", "semiconductor",
]

_CITIES = [
    # North America (50)
    "New York", "Los Angeles", "Chicago", "Houston", "Phoenix",
    "San Francisco", "San Diego", "Dallas", "Seattle", "Denver",
    "Boston", "Miami", "Atlanta", "Las Vegas", "Portland",
    "Nashville", "Charlotte", "Detroit", "Minneapolis", "Tampa",
    "Orlando", "San Antonio", "Philadelphia", "Columbus", "Indianapolis",
    "Toronto", "Vancouver", "Montreal", "Calgary", "Ottawa",
    "Edmonton", "Winnipeg", "Quebec City", "Halifax", "Victoria",
    "Mexico City", "Guadalajara", "Monterrey", "Cancun", "Puebla",
    "Austin", "Raleigh", "Salt Lake City", "Pittsburgh", "Milwaukee",
    "Kansas City", "Jacksonville", "Fort Worth", "ucson", "Mesa",
    # Europe (60)
    "London", "Paris", "Berlin", "Munich", "Frankfurt",
    "Hamburg", "Amsterdam", "Rotterdam", "Brussels", "Antwerp",
    "Vienna", "Zurich", "Geneva", "Milan", "Rome",
    "Naples", "Madrid", "Barcelona", "Lisbon", "Porto",
    "Dublin", "Cork", "Stockholm", "Gothenburg", "Copenhagen",
    "Oslo", "Helsinki", "Warsaw", "Krakow", "Prague",
    "Budapest", "Bucharest", "Athens", "Istanbul", "Moscow",
    "Edinburgh", "Glasgow", "Manchester", "Birmingham", "Leeds",
    "Bristol", "Newcastle", "Sheffield", "Nottingham", "Cardiff",
    "Lyon", "Marseille", "Lille", "Cologne", "Düsseldorf",
    "Stuttgart", "Nuremberg", "Hanover", "Antwerp", "Ghent",
    "Bratislava", "Ljubljana", "Zagreb", "Sofia", "Belgrade",
    # Asia-Pacific (50)
    "Tokyo", "Osaka", "Kyoto", "Seoul", "Busan",
    "Shanghai", "Beijing", "Shenzhen", "Guangzhou", "Chengdu",
    "Hong Kong", "Taipei", "Singapore", "Bangkok", "Chiang Mai",
    "Kuala Lumpur", "Jakarta", "Bali", "Manila", "Hanoi",
    "Ho Chi Minh City", "Mumbai", "Delhi", "Bangalore", "Chennai",
    "Hyderabad", "Kolkata", "Pune", "Ahmedabad", "Jaipur",
    "Sydney", "Melbourne", "Brisbane", "Perth", "Adelaide",
    "Auckland", "Wellington", "Christchurch", "Gold Coast", "Canberra",
    "Taipei", "Kaohsiung", "Bangalore", "Surat", "Lahore",
    "Islamabad", "Dhaka", "Colombo", "Kathmandu", "Yangon",
    # Middle East (20)
    "Dubai", "Abu Dhabi", "Doha", "Riyadh", "Jeddah",
    "Kuwait City", "Manama", "Muscat", "Amman", "Beirut",
    "Tel Aviv", "Jerusalem", "Istanbul", "Ankara", "Antalya",
    "Tehran", "Isfahan", "Shiraz", "Baghdad", "Erbil",
    # Africa (20)
    "Cape Town", "Johannesburg", "Durban", "Pretoria", "Nairobi",
    "Lagos", "Accra", "Cairo", "Alexandria", "Casablanca",
    "Tunis", "Addis Ababa", "Dar es Salaam", "Kampala", "Kigali",
    "Luanda", "Maputo", "Windhoek", "Gaborone", "Lusaka",
    # South America (20)
    "São Paulo", "Rio de Janeiro", "Buenos Aires", "Santiago", "Lima",
    "Bogota", "Medellin", "Quito", "Montevideo", "Asuncion",
    "Caracas", "Brasilia", "Salvador", "Fortaleza", "Belo Horizonte",
    "Córdoba", "Rosario", "Valparaíso", "Guayaquil", "Cali",
]

def _generate_all_queries():
    """Generate ~6,700 unique queries for exactly 100K tasks (6,700 × 15 sources)."""
    queries = set()

    # Role × City (40 roles × 120 cities = 4,800)
    for role in _ROLES[:40]:
        for city in _CITIES[:120]:
            queries.add(f"{role} in {city}")

    # Industry × City (30 industries × 60 cities = 1,800)
    for ind in _INDUSTRIES[:30]:
        for city in _CITIES[:60]:
            queries.add(f"{ind} company {city}")

    # Role × Industry (20 roles × 30 industries = 600, dedup removes overlap)
    for role in _ROLES[:20]:
        for ind in _INDUSTRIES[:30]:
            queries.add(f"{role} {ind}")

    # Direct patterns
    for q in [
        "CEO at", "Founder at", "CTO at", "Co-founder at", "building",
        "CEO & Founder", "startup founder", "tech entrepreneur",
        "serial entrepreneur", "VC partner", "angel investor",
        "managing partner", "board director", "interim CEO",
        "fractional CTO", "chief architect", "staff engineer",
        "principal engineer", "VP Engineering", "Head of Product",
    ]:
        queries.add(q)

    return list(queries)

# Generate at import time
ALL_QUERIES = _generate_all_queries()
print(f"  Query generator: {len(ALL_QUERIES)} unique queries generated")

# Legacy names for compatibility
SEARCH_TERMS = ALL_QUERIES
GLOBAL_SEARCH_TERMS = []
GOLD_QUERIES = [
    "CEO at", "Founder at", "CTO at", "Co-founder at", "building",
    "CEO & Founder", "Founder & CEO", "CTO & Co-founder",
    "startup founder", "tech founder", "serial entrepreneur",
    "VC partner", "angel investor", "managing partner",
    "board director", "interim CEO", "fractional CTO",
    "chief architect", "staff engineer", "principal engineer",
    "VP Engineering", "Head of Product", "Head of Engineering",
    "SaaS founder", "B2B founder", "Enterprise founder",
    "digital agency owner", "consulting firm partner",
    "law firm partner", "medical practice owner",
    "real estate developer", "restaurant chain owner",
]

TOP_PACKAGES = [
    "react", "vue", "angular", "svelte", "next", "nuxt", "express", "fastify", "hono",
    "django", "flask", "fastapi", "rails", "laravel", "symfony", "spring-boot",
    "tensorflow", "pytorch", "transformers", "langchain", "openai",
    "axios", "lodash", "dayjs", "date-fns", "zod", "prisma", "typeorm", "mongoose",
    "tailwindcss", "bootstrap", "shadcn-ui", "radix-ui", "chakra-ui", "mui",
    "vite", "webpack", "esbuild", "rollup", "parcel",
    "playwright", "cypress", "vitest", "jest", "mocha",
    "redis", "mongodb", "postgres", "mysql", "sqlite", "supabase", "firebase",
    "docker", "kubernetes", "nginx", "traefik", "caddy",
    "numpy", "pandas", "scipy", "scikit-learn", "matplotlib", "plotly",
    "requests", "httpx", "aiohttp", "beautifulsoup4", "scrapy", "selenium",
    "click", "typer", "rich", "pydantic", "sqlalchemy", "alembic",
    "ruff", "black", "pylint", "mypy", "pre-commit",
    "boto3", "google-cloud-storage", "azure-identity",
    "celery", "rq", "huey", "kafka-python", "pulsar-client",
    "pytest", "coverage", "tox", "nox", "poetry", "pipenv", "hatch",
    "jupyter", "ipython", "notebook", "voila", "streamlit", "gradio",
    "pillow", "opencv-python", "albumentations", "torchvision",
    "sentry-sdk", "loguru", "structlog", "prometheus-client",
    "graphql-core", "strawberry-graphql", "ariadne", "tartiflette",
    "clickhouse-driver", "duckdb", "polars", "dask", "ray",
    "argparse", "tomli", "orjson", "msgpack", "protobuf",
]

PACKAGE_SOURCES = {"PyPI Maintainers", "NPM Maintainers", "DockerHub"}

SELF_IMPROVEMENT_PROMPT = """You are a lead generation AI optimizer. Based on our source performance data:
{sources_summary}

Our top sources are: {top_sources}

Our top queries are: {top_queries}

What new search queries should we try? Return a JSON array of 5-10 search query strings.
Try to be creative and specific. Consider niche industries, emerging tech, and specific roles.
Return ONLY valid JSON like: ["query1", "query2", ...]"""


async def run_source(source: Source, query: str, client: httpx.AsyncClient, sem: asyncio.Semaphore) -> Tuple[str, List[dict], float]:
    if rate_limiter.is_disabled(source.name) or rate_limiter.is_disabled(source.name.split("(")[0]):
        return source.name, [], 0.0
    async with sem:
        start = time.time()
        try:
            raw_data = await source.fetch(client, query)
            leads = source.parse(raw_data)
            elapsed = time.time() - start
            return source.name, leads, elapsed
        except Exception as e:
            logger.debug(f"  {source.name} error: {e}")
            return source.name, [], 0.0


def merge_leads_by_email(leads: List[dict]) -> List[dict]:
    merged = {}
    for l in leads:
        email = (l.get("email") or "").lower()
        if email:
            if email in merged:
                existing = merged[email]
                for k, v in l.items():
                    if v and not existing.get(k):
                        existing[k] = v
            else:
                merged[email] = dict(l)
        else:
            merged[make_lead_id(l)] = dict(l)
    return list(merged.values())


class LeadExporter:
    def __init__(self):
        self.buffer: List[dict] = []

    def add(self, lead: dict):
        self.buffer.append(lead)

    def flush(self):
        if not self.buffer:
            return
        ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        path = os.path.join(OUTPUT_DIR, f"leads_batch_{ts}.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump(self.buffer, f, indent=2, ensure_ascii=False)
        logger.info(f"  Wrote {len(self.buffer)} leads to {path}")
        self.buffer = []


async def ai_generate_queries(mem_stats: dict, top_sources: list, top_queries: list) -> List[str]:
    # Try Gemini first
    if GEMINI_KEY:
        try:
            sources_summary = "\n".join([
                f"- {s['source']}: {s['total_found']} found, {s['total_accepted']} accepted, avg score {s.get('avg_score', 0)}, {s.get('rate_limit_hits', 0)} rate limits"
                for s in sorted(mem_stats, key=lambda x: x.get("total_accepted", 0), reverse=True)[:5]
            ])
            prompt = SELF_IMPROVEMENT_PROMPT.format(
                sources_summary=sources_summary or "No data yet",
                top_sources=", ".join([s["source"] for s in top_sources]) or "None yet",
                top_queries=", ".join(top_queries) or "None yet",
            )
            async with httpx.AsyncClient(timeout=30) as c:
                resp = await c.post(
                    f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.0-flash:generateContent?key={GEMINI_KEY}",
                    json={"contents": [{"parts": [{"text": prompt}]}]},
                )
                if resp.status_code == 200:
                    text = resp.json()["candidates"][0]["content"]["parts"][0]["text"]
                    start = text.find("[")
                    end = text.rfind("]")
                    if start != -1 and end > start:
                        queries = json.loads(text[start:end + 1])
                        logger.info(f"  Gemini generated {len(queries)} new queries: {queries[:5]}...")
                        return queries
        except Exception as e:
            logger.debug(f"  Gemini query generation failed: {e}")

    # Fallback: use Hermes LLM
    if hermes.PROVIDERS:
        try:
            queries = await hermes.generate_queries(top_queries, top_sources)
            if queries:
                logger.info(f"  Hermes generated {len(queries)} new queries: {queries[:5]}...")
                return queries
        except Exception as e:
            logger.debug(f"  Hermes query generation failed: {e}")

    return []


async def main_loop(iterations: int = 5, max_queries: int = 500):
    exporter = LeadExporter()

    total_source_stats = {}
    global_queries = set(SEARCH_TERMS)
    for gq in GLOBAL_SEARCH_TERMS:
        global_queries.add(gq)

    for iteration in range(iterations):
        logger.info(f"{'='*60}")
        logger.info(f"ITERATION {iteration + 1}/{iterations}")
        logger.info(f"{'='*60}")

        # Load state
        mem_stats = memory.get_stats()
        logger.info(f"  Memory: {mem_stats['unique_emails_seen']} unique emails, {mem_stats['leads_archived']} archived leads")

        best_sources = memory.get_best_sources(5)
        if not best_sources:
            best_sources = [{"source": s.name} for s in SOURCES]

        queries = list(global_queries)
        if iteration > 0 and len(queries) < 30:
            extra = await ai_generate_queries(
                [dict(r) for r in memory._conn.execute("SELECT * FROM source_stats").fetchall()],
                best_sources,
                queries[-10:],
            )
            for q in extra:
                if q not in global_queries:
                    global_queries.add(q)
                    queries.append(q)

        random.shuffle(queries)
        queries = queries[:max_queries]

        conn = httpx.AsyncClient(
            limits=httpx.Limits(max_keepalive_connections=500, max_connections=1500),
            timeout=httpx.Timeout(30.0),
        )

        sem = asyncio.Semaphore(1000)

        iteration_leads = []

        async with conn as client:
            # Run ALL queries × ALL sources in parallel (1000 concurrent)
            all_tasks = []
            for query in queries:
                for src in SOURCES:
                    if rate_limiter.is_disabled(src.name):
                        continue
                    stats = memory.get_source(src.name)
                    if stats and stats.get("rate_limit_hits", 0) > 5:
                        memory.enable_source(src.name, False)
                        rate_limiter.hit(src.name, 429)
                        continue
                    all_tasks.append((query, src))

            logger.info(f"  Running {len(all_tasks)} query×source combinations in parallel (batched)...")

            async def run_task(query, src):
                return query, *await run_source(src, query, client, sem)

            # Batch tasks to avoid memory issues on Colab/limited environments
            BATCH_SIZE = 100
            results = []
            for i in range(0, len(all_tasks), BATCH_SIZE):
                batch = all_tasks[i:i+BATCH_SIZE]
                batch_coros = [run_task(q, s) for q, s in batch]
                batch_results = await asyncio.gather(*batch_coros, return_exceptions=True)
                results.extend(batch_results)
                if len(all_tasks) > BATCH_SIZE:
                    logger.info(f"    Batch {i//BATCH_SIZE + 1}/{(len(all_tasks)+BATCH_SIZE-1)//BATCH_SIZE} done ({len(results)}/{len(all_tasks)} tasks)")

            # Group results by query
            query_results = {}
            for result in results:
                if isinstance(result, Exception):
                    continue
                query, src_name, leads, elapsed = result
                if query not in query_results:
                    query_results[query] = []
                query_results[query].append((src_name, leads))

            # Process results per query
            for query in queries:
                query_leads = []
                for src_name, src_leads in query_results.get(query, []):
                    for lead in src_leads:
                        domain = get_domain(lead.get("email", ""))
                        phone = lead.get("phone", "")
                        company = lead.get("company", "")
                        email = lead.get("email", "")

                        if memory.is_duplicate(email, phone, company, domain):
                            continue

                        lead["score"] = score_lead(lead)
                        if lead["score"] < 70:
                            continue

                        if lead["email"]:
                            memory.mark_seen(email, phone, company, domain, src_name)

                        memory.archive_lead(lead)
                        query_leads.append(lead)
                        exporter.add(lead)

                memory.record_query(query, "all", len(query_leads), len(query_leads),
                                   sum(l.get("score", 0) for l in query_leads) / max(len(query_leads), 1),
                                   0)
                iteration_leads.extend(query_leads)
                if query_leads:
                    logger.info(f"    Query '{query}': {len(query_leads)} new leads (accumulated: {len(iteration_leads)})")

            # Domain enrichment phase: crawl company websites for emails
            # Collect unique domains from leads found this iteration
            domains_to_crawl = set()
            for lead in iteration_leads:
                website = (lead.get("website") or "").strip()
                company = (lead.get("company") or "").strip()
                email = (lead.get("email") or "").strip()
                if not email and website and website.startswith("http"):
                    parsed = urlparse(website)
                    if parsed.netloc:
                        domains_to_crawl.add(parsed.netloc)
                elif not email and company and len(company) > 2:
                    slug = re.sub(r"[^a-z0-9]", "", company.lower().replace(" ", ""))
                    domains_to_crawl.add(slug)
            if domains_to_crawl:
                logger.info(f"  Enriching {len(domains_to_crawl)} domains via website crawl...")
                wc_sources = [s for s in SOURCES if s.name == "Website Crawler"]
                if wc_sources:
                    wc = wc_sources[0]
                    domain_batches = list(domains_to_crawl)[:10]
                    for domain in domain_batches:
                        if rate_limiter.is_disabled(wc.name):
                            break
                        wc_raw = await wc.fetch(client, domain)
                        wc_leads = wc.parse(wc_raw)
                        for lead in wc_leads:
                            if not lead.get("email"):
                                continue
                            dedup_key = lead["email"].lower()
                            is_dup = any(
                                l.get("email", "").lower() == dedup_key
                                for l in iteration_leads
                            )
                            if is_dup:
                                continue
                            if memory.is_new_email(lead["email"]):
                                lead["score"] = score_lead(lead)
                                if lead["score"] >= 70:
                                    memory.mark_seen(lead["email"], "", lead.get("company", ""), get_domain(lead["email"]), wc.name)
                                    memory.archive_lead(lead)
                                    iteration_leads.append(lead)
                                    exporter.add(lead)
                                    logger.info(f"    Enriched: {lead['email']} from {domain}")
                        await asyncio.sleep(0.5)
                    logger.info(f"  Domain enrichment complete")

            # Email permutator enrichment: generate emails for leads with name+company but no email
            perm_sources = [s for s in SOURCES if s.name == "Email Permutator" and hasattr(s, 'enrich_lead')]
            if perm_sources:
                perm = perm_sources[0]
                perm_count = 0
                for lead in iteration_leads:
                    if lead.get("email") or not lead.get("name") or not lead.get("company"):
                        continue
                    enriched = await perm.enrich_lead(lead)
                    if enriched and enriched.get("email"):
                        dedup_key = enriched["email"].lower()
                        is_dup = any(
                            l.get("email", "").lower() == dedup_key
                            for l in iteration_leads
                        )
                        if is_dup:
                            continue
                        if memory.is_new_email(enriched["email"]):
                            enriched["score"] = score_lead(enriched)
                            if enriched["score"] >= 70:
                                memory.mark_seen(enriched["email"], "", enriched.get("company", ""), get_domain(enriched["email"]), perm.name)
                                memory.archive_lead(enriched)
                                iteration_leads.append(enriched)
                                exporter.add(enriched)
                                perm_count += 1
                                logger.info(f"    Permutated: {enriched['email']} for {enriched['name']} @ {enriched['company']}")
                if perm_count:
                    logger.info(f"  Email permutator generated {perm_count} new emails")

            # Hermes email prediction: use LLM to guess emails for leads that permutator missed
            if hermes.PROVIDERS:
                hermes_perm_count = 0
                for lead in iteration_leads:
                    if lead.get("email") or not lead.get("name") or not lead.get("company"):
                        continue
                    hermes_lead = await perm.hermes_predict_email(lead)
                    if hermes_lead and hermes_lead.get("email"):
                        dedup_key = hermes_lead["email"].lower()
                        is_dup = any(
                            l.get("email", "").lower() == dedup_key
                            for l in iteration_leads
                        )
                        if is_dup:
                            continue
                        if memory.is_new_email(hermes_lead["email"]):
                            hermes_lead["score"] = score_lead(hermes_lead)
                            if hermes_lead["score"] >= 70:
                                memory.mark_seen(hermes_lead["email"], "", hermes_lead.get("company", ""), get_domain(hermes_lead["email"]), "Hermes Email")
                                memory.archive_lead(hermes_lead)
                                iteration_leads.append(hermes_lead)
                                exporter.add(hermes_lead)
                                hermes_perm_count += 1
                                logger.info(f"    Hermes predicted: {hermes_lead['email']} for {hermes_lead['name']} @ {hermes_lead['company']}")
                if hermes_perm_count:
                    logger.info(f"  Hermes email prediction generated {hermes_perm_count} new emails")

            # Hermes LLM enrichment phase: use AI to extract leads from DuckDuckGo text
            # Collect raw descriptions from ALL sources that didn't produce email leads
            ddg_raw_texts = []
            for query in queries:
                for src_name, src_leads in query_results.get(query, []):
                    # Collect text from sources that returned data but no email leads
                    if src_name in ("DuckDuckGo Search", "DuckDuckGo HTML") and not src_leads:
                        ddg_raw_texts.append(query)
            # Use Website Crawler raw results (sites without email)
            for lead in iteration_leads:
                if lead.get("website") and not lead.get("email"):
                    ddg_raw_texts.append(f"{lead.get('company', '')} {lead.get('website', '')}")
            # Use leads without email for Hermes prediction
            leads_no_email = [l for l in iteration_leads if not l.get("email") and l.get("name") and l.get("company")]
            for lead in leads_no_email[:20]:
                ddg_raw_texts.append(f"{lead['name']} works at {lead['company']} as {lead.get('title', 'employee')}")

            if ddg_raw_texts and hermes.PROVIDERS:
                logger.info(f"  Hermes LLM: enriching {len(ddg_raw_texts)} text snippets...")
                hermes_count = 0
                # Process in batches of 10 (larger batches for efficiency)
                for i in range(0, min(len(ddg_raw_texts), 40), 10):
                    batch = ddg_raw_texts[i:i+10]
                    combined_text = " | ".join(batch)
                    try:
                        extracted = await hermes.extract_leads_from_text(combined_text, source="main_loop")
                        for elead in extracted:
                            if not elead.get("email") and not elead.get("company"):
                                continue
                            email = elead.get("email", "")
                            company = elead.get("company", "")
                            phone = elead.get("phone", "")
                            domain = get_domain(email) if email else ""
                            if memory.is_duplicate(email, phone, company, domain):
                                continue
                            elead["source"] = "Hermes LLM"
                            elead["score"] = score_lead(elead)
                            if elead["score"] < 70:
                                continue
                            if email:
                                memory.mark_seen(email, phone, company, domain, "Hermes LLM")
                            memory.archive_lead(elead)
                            iteration_leads.append(elead)
                            exporter.add(elead)
                            hermes_count += 1
                            logger.info(f"    Hermes extracted: {email or company} (score={elead['score']})")
                    except Exception as e:
                        logger.debug(f"    Hermes enrichment batch error: {e}")
                    await asyncio.sleep(0.5)  # Shorter delay between batches
                if hermes_count:
                    logger.info(f"  Hermes LLM enriched {hermes_count} new leads (accumulated: {len(iteration_leads)})")

            # Package phase: query NPM, PyPI, DockerHub with popular package names
            random.shuffle(TOP_PACKAGES)
            for pkg in TOP_PACKAGES[:50]:
                logger.info(f"  Package: '{pkg}'")
                tasks = []
                for src in SOURCES:
                    if src.name not in PACKAGE_SOURCES:
                        continue
                    if rate_limiter.is_disabled(src.name):
                        continue
                    tasks.append(run_source(src, pkg, client, sem))
                if not tasks:
                    continue
                results = await asyncio.gather(*tasks, return_exceptions=True)
                pkg_leads = []
                for result in results:
                    if isinstance(result, Exception):
                        continue
                    src_name, leads, elapsed = result
                    for lead in leads:
                        domain = get_domain(lead.get("email", ""))
                        phone = lead.get("phone", "")
                        company = lead.get("company", "")
                        email = lead.get("email", "")
                        if memory.is_duplicate(email, phone, company, domain):
                            continue
                        lead["score"] = score_lead(lead)
                        if lead["score"] < 70:
                            continue
                        if lead["email"]:
                            memory.mark_seen(email, phone, company, domain, src_name)
                        memory.archive_lead(lead)
                        pkg_leads.append(lead)
                        exporter.add(lead)
                    memory.record_source_result(src_name, len(leads), len(leads), sum(l.get("score", 0) for l in leads) / max(len(leads), 1))
                iteration_leads.extend(pkg_leads)
                if pkg_leads:
                    logger.info(f"    Got {len(pkg_leads)} new leads from packages (accumulated: {len(iteration_leads)})")

            # OSM business phase: query OpenStreetMap for local businesses worldwide
            # City-level queries (high-value targets) - 200+ cities worldwide
            OSM_CITIES = [
                # North America
                "Austin", "New York", "Los Angeles", "Chicago", "Houston", "Phoenix",
                "San Francisco", "San Diego", "Dallas", "Seattle", "Denver", "Boston",
                "Miami", "Atlanta", "Las Vegas", "Portland", "Nashville", "Charlotte",
                "Detroit", "Minneapolis", "Tampa", "Orlando", "San Antonio", "Philadelphia",
                "Toronto", "Vancouver", "Montreal", "Calgary", "Ottawa", "Edmonton",
                "Mexico City", "Guadalajara", "Monterrey", "Cancun", "Puebla",
                # Europe
                "London", "Paris", "Berlin", "Munich", "Frankfurt", "Hamburg",
                "Amsterdam", "Rotterdam", "Brussels", "Antwerp", "Vienna", "Zurich",
                "Geneva", "Milan", "Rome", "Naples", "Madrid", "Barcelona",
                "Lisbon", "Porto", "Dublin", "Cork", "Stockholm", "Gothenburg",
                "Copenhagen", "Oslo", "Helsinki", "Warsaw", "Krakow", "Prague",
                "Budapest", "Bucharest", "Athens", "Istanbul", "Moscow", "St Petersburg",
                "Edinburgh", "Glasgow", "Manchester", "Birmingham", "Leeds", "Bristol",
                # Asia-Pacific
                "Tokyo", "Osaka", "Kyoto", "Seoul", "Busan", "Shanghai", "Beijing",
                "Shenzhen", "Guangzhou", "Hong Kong", "Taipei", "Singapore", "Bangkok",
                "Chiang Mai", "Kuala Lumpur", "Jakarta", "Bali", "Manila", "Hanoi",
                "Ho Chi Minh City", "Mumbai", "Delhi", "Bangalore", "Chennai", "Hyderabad",
                "Kolkata", "Pune", "Ahmedabad", "Sydney", "Melbourne", "Brisbane",
                "Perth", "Auckland", "Wellington", "Adelaide", "Gold Coast",
                # Middle East
                "Dubai", "Abu Dhabi", "Doha", "Riyadh", "Jeddah", "Kuwait City",
                "Manama", "Muscat", "Amman", "Beirut", "Tel Aviv", "Jerusalem",
                # Africa
                "Cape Town", "Johannesburg", "Durban", "Nairobi", "Lagos", "Accra",
                "Cairo", "Alexandria", "Casablanca", "Tunis", "Addis Ababa", "Dar es Salaam",
                # South America
                "São Paulo", "Rio de Janeiro", "Buenos Aires", "Santiago", "Lima",
                "Bogota", "Medellin", "Quito", "Montevideo", "Asuncion", "Caracas",
            ]
            OSM_BIZ_TYPES = [
                "restaurants", "dentists", "hotels", "lawyers", "accountants",
                "real estate", "car repair", "gym", "salon", "pharmacy",
                "bakery", "electronics", "supermarket", "cafe", "bar",
                "clinic", "doctor", "hospital", "bank", "insurance",
                "florist", "jewelry", "clothing", "shoes", "furniture",
                "beauty", "pet", "optician", "books", "toys",
            ]
            # Generate city×type queries (randomized per iteration)
            OSM_CITY_QUERIES = []
            cities_sample = random.sample(OSM_CITIES, min(40, len(OSM_CITIES)))
            types_sample = random.sample(OSM_BIZ_TYPES, min(10, len(OSM_BIZ_TYPES)))
            for city in cities_sample:
                for biz in types_sample:
                    OSM_CITY_QUERIES.append(f"{biz} in {city}")
            random.shuffle(OSM_CITY_QUERIES)

            # Country-level queries (ISO3166-1 codes for worldwide coverage)
            OSM_COUNTRY_QUERIES = [
                # G20 economies
                ("US", "United States"), ("CA", "Canada"), ("GB", "United Kingdom"),
                ("DE", "Germany"), ("FR", "France"), ("IT", "Italy"), ("ES", "Spain"),
                ("JP", "Japan"), ("KR", "South Korea"), ("AU", "Australia"),
                ("BR", "Brazil"), ("MX", "Mexico"), ("IN", "India"),
                ("RU", "Russia"), ("CN", "China"), ("ID", "Indonesia"),
                ("TR", "Turkey"), ("SA", "Saudi Arabia"), ("AR", "Argentina"),
                # Europe
                ("NL", "Netherlands"), ("BE", "Belgium"), ("CH", "Switzerland"),
                ("AT", "Austria"), ("SE", "Sweden"), ("NO", "Norway"),
                ("DK", "Denmark"), ("FI", "Finland"), ("IE", "Ireland"),
                ("PT", "Portugal"), ("GR", "Greece"), ("PL", "Poland"),
                ("CZ", "Czech Republic"), ("HU", "Hungary"), ("RO", "Romania"),
                ("BG", "Bulgaria"), ("HR", "Croatia"), ("SK", "Slovakia"),
                ("SI", "Slovenia"), ("LT", "Lithuania"), ("LV", "Latvia"),
                ("EE", "Estonia"), ("LU", "Luxembourg"), ("CY", "Cyprus"),
                ("MT", "Malta"), ("IS", "Iceland"), ("LI", "Liechtenstein"),
                ("MC", "Monaco"), ("AD", "Andorra"), ("SM", "San Marino"),
                ("VA", "Vatican City"), ("ME", "Montenegro"), ("MK", "North Macedonia"),
                ("AL", "Albania"), ("RS", "Serbia"), ("BA", "Bosnia and Herzegovina"),
                ("XK", "Kosovo"), ("MD", "Moldova"), ("BY", "Belarus"),
                ("UA", "Ukraine"), ("GE", "Georgia"), ("AM", "Armenia"),
                ("AZ", "Azerbaijan"), ("KZ", "Kazakhstan"), ("UZ", "Uzbekistan"),
                ("TM", "Turkmenistan"), ("KG", "Kyrgyzstan"), ("TJ", "Tajikistan"),
                # Asia-Pacific
                ("SG", "Singapore"), ("HK", "Hong Kong"), ("TW", "Taiwan"),
                ("TH", "Thailand"), ("MY", "Malaysia"), ("PH", "Philippines"),
                ("VN", "Vietnam"), ("MM", "Myanmar"), ("KH", "Cambodia"),
                ("LA", "Laos"), ("BN", "Brunei"), ("MN", "Mongolia"),
                ("BD", "Bangladesh"), ("LK", "Sri Lanka"), ("NP", "Nepal"),
                ("BT", "Bhutan"), ("MV", "Maldives"), ("PK", "Pakistan"),
                ("AF", "Afghanistan"), ("IR", "Iran"), ("IQ", "Iraq"),
                ("SY", "Syria"), ("LB", "Lebanon"), ("JO", "Jordan"),
                ("IL", "Israel"), ("PS", "Palestine"), ("YE", "Yemen"),
                ("OM", "Oman"), ("KW", "Kuwait"), ("BH", "Bahrain"),
                ("QA", "Qatar"), ("AE", "UAE"), ("NZ", "New Zealand"),
                ("FJ", "Fiji"), ("PG", "Papua New Guinea"), ("SB", "Solomon Islands"),
                ("VU", "Vanuatu"), ("WS", "Samoa"), ("TO", "Tonga"),
                ("KI", "Kiribati"), ("MH", "Marshall Islands"), ("PW", "Palau"),
                ("FM", "Micronesia"), ("NR", "Nauru"), ("TV", "Tuvalu"),
                ("CK", "Cook Islands"), ("NU", "Niue"), ("TK", "Tokelau"),
                ("WF", "Wallis and Futuna"), ("PF", "French Polynesia"),
                ("NC", "New Caledonia"), ("GU", "Guam"), ("AS", "American Samoa"),
                ("VI", "US Virgin Islands"), ("PR", "Puerto Rico"),
                # Africa
                ("ZA", "South Africa"), ("NG", "Nigeria"), ("KE", "Kenya"),
                ("EG", "Egypt"), ("ET", "Ethiopia"), ("GH", "Ghana"),
                ("TZ", "Tanzania"), ("UG", "Uganda"), ("DZ", "Algeria"),
                ("MA", "Morocco"), ("TN", "Tunisia"), ("LY", "Libya"),
                ("SD", "Sudan"), ("SS", "South Sudan"), ("CM", "Cameroon"),
                ("CI", "Ivory Coast"), ("SN", "Senegal"), ("ML", "Mali"),
                ("BF", "Burkina Faso"), ("NE", "Niger"), ("TD", "Chad"),
                ("CG", "Congo"), ("CD", "DR Congo"), ("GA", "Gabon"),
                ("GQ", "Equatorial Guinea"), ("ST", "Sao Tome and Principe"),
                ("AO", "Angola"), ("ZM", "Zambia"), ("ZW", "Zimbabwe"),
                ("BW", "Botswana"), ("NA", "Namibia"), ("SZ", "Eswatini"),
                ("LS", "Lesotho"), ("MG", "Madagascar"), ("MU", "Mauritius"),
                ("SC", "Seychelles"), ("KM", "Comoros"), ("RE", "Reunion"),
                ("YT", "Mayotte"), ("MW", "Malawi"), ("MZ", "Mozambique"),
                ("RW", "Rwanda"), ("BI", "Burundi"), ("DJ", "Djibouti"),
                ("SO", "Somalia"), ("ER", "Eritrea"), ("LR", "Liberia"),
                ("SL", "Sierra Leone"), ("GN", "Guinea"), ("GW", "Guinea-Bissau"),
                ("GM", "Gambia"), ("CV", "Cape Verde"), ("MR", "Mauritania"),
                ("TG", "Togo"), ("BJ", "Benin"), ("AO", "Angola"),
                # Americas
                ("CO", "Colombia"), ("CL", "Chile"), ("PE", "Peru"),
                ("EC", "Ecuador"), ("VE", "Venezuela"), ("BO", "Bolivia"),
                ("PY", "Paraguay"), ("UY", "Uruguay"), ("CR", "Costa Rica"),
                ("PA", "Panama"), ("GT", "Guatemala"), ("HN", "Honduras"),
                ("SV", "El Salvador"), ("NI", "Nicaragua"), ("BZ", "Belize"),
                ("CU", "Cuba"), ("JM", "Jamaica"), ("HT", "Haiti"),
                ("DO", "Dominican Republic"), ("TT", "Trinidad and Tobago"),
                ("BB", "Barbados"), ("BS", "Bahamas"), ("BM", "Bermuda"),
                ("KY", "Cayman Islands"), ("VG", "British Virgin Islands"),
                ("AW", "Aruba"), ("CW", "Curaçao"), ("SX", "Sint Maarten"),
                ("GF", "French Guiana"), ("GP", "Guadeloupe"), ("MQ", "Martinique"),
                ("TC", "Turks and Caicos"), ("AI", "Anguilla"), ("MS", "Montserrat"),
                ("LC", "Saint Lucia"), ("VC", "Saint Vincent and the Grenadines"),
                ("GD", "Grenada"), ("KN", "Saint Kitts and Nevis"),
                ("AG", "Antigua and Barbuda"), ("DM", "Dominica"),
                # Middle East additional
                ("SY", "Syria"), ("LB", "Lebanon"), ("JO", "Jordan"),
                ("IL", "Israel"), ("PS", "Palestine"), ("YE", "Yemen"),
                ("OM", "Oman"), ("KW", "Kuwait"), ("BH", "Bahrain"),
                ("QA", "Qatar"), ("AE", "UAE"), ("SA", "Saudi Arabia"),
            ]

            # Top business types for country-level queries
            TOP_COUNTRY_TYPES = [
                ("restaurant", "amenity", "restaurant"),
                ("cafe", "amenity", "cafe"),
                ("hotel", "tourism", "hotel"),
                ("pharmacy", "amenity", "pharmacy"),
                ("dentist", "amenity", "dentist"),
                ("doctor", "amenity", "doctors"),
                ("bank", "amenity", "bank"),
                ("supermarket", "shop", "supermarket"),
                ("clothes", "shop", "clothes"),
                ("electronics", "shop", "electronics"),
                ("car repair", "shop", "car_repair"),
                ("furniture", "shop", "furniture"),
                ("jewelry", "shop", "jewelry"),
                ("beauty", "shop", "beauty"),
                ("lawyer", "office", "lawyer"),
                ("accountant", "office", "accountant"),
            ]

            # Run city-level queries in PARALLEL for speed
            random.shuffle(OSM_CITY_QUERIES)
            osm_src = None
            for s in SOURCES:
                if s.name == "OpenStreetMap Businesses":
                    osm_src = s
                    break
            if osm_src and not rate_limiter.is_disabled(osm_src.name):
                async def run_osm_city(biz_q):
                    if rate_limiter.is_disabled(osm_src.name):
                        return 0
                    try:
                        osm_raw = await osm_src.fetch(client, biz_q)
                        osm_leads = osm_src.parse(osm_raw)
                        osm_count = 0
                        for lead in osm_leads:
                            domain = get_domain(lead.get("email", ""))
                            phone = lead.get("phone", "")
                            company = lead.get("company", "")
                            email = lead.get("email", "")
                            if memory.is_duplicate(email, phone, company, domain):
                                continue
                            lead["score"] = score_lead(lead)
                            if lead["score"] < 70:
                                continue
                            if lead["email"]:
                                memory.mark_seen(email, phone, company, domain, osm_src.name)
                            memory.archive_lead(lead)
                            iteration_leads.append(lead)
                            exporter.add(lead)
                            osm_count += 1
                        memory.record_source_result(osm_src.name, len(osm_leads), osm_count, sum(l.get("score", 0) for l in osm_leads) / max(len(osm_leads), 1))
                        return osm_count
                    except Exception as e:
                        logger.debug(f"OSM city error: {e}")
                        return 0

                # Run 100 OSM city queries in parallel
                osm_city_tasks = [run_osm_city(q) for q in OSM_CITY_QUERIES[:100]]
                osm_city_results = await asyncio.gather(*osm_city_tasks, return_exceptions=True)
                osm_city_total = sum(r for r in osm_city_results if isinstance(r, int))
                if osm_city_total:
                    logger.info(f"    Got {osm_city_total} new leads from OSM City (accumulated: {len(iteration_leads)})")

                # Country-level queries (ISO3166-1 area queries) - PARALLEL
                random.shuffle(OSM_COUNTRY_QUERIES)

                async def run_osm_country(iso_code, country_name, biz_name, tag, val):
                    if rate_limiter.is_disabled(osm_src.name):
                        return 0
                    try:
                        osm_raw = await osm_src.fetch_country(client, tag, val, iso_code, country_name)
                        osm_leads = osm_src.parse(osm_raw)
                        osm_count = 0
                        for lead in osm_leads:
                            domain = get_domain(lead.get("email", ""))
                            phone = lead.get("phone", "")
                            company = lead.get("company", "")
                            email = lead.get("email", "")
                            if memory.is_duplicate(email, phone, company, domain):
                                continue
                            lead["score"] = score_lead(lead)
                            if lead["score"] < 70:
                                continue
                            if lead["email"]:
                                memory.mark_seen(email, phone, company, domain, osm_src.name)
                            memory.archive_lead(lead)
                            iteration_leads.append(lead)
                            exporter.add(lead)
                            osm_count += 1
                        return osm_count
                    except Exception as e:
                        logger.debug(f"OSM country error: {e}")
                        return 0

                # Build country tasks: 50 countries × 3 business types = 150 parallel tasks
                country_tasks = []
                for iso_code, country_name in OSM_COUNTRY_QUERIES[:50]:
                    biz_types = random.sample(TOP_COUNTRY_TYPES, min(3, len(TOP_COUNTRY_TYPES)))
                    for biz_name, tag, val in biz_types:
                        country_tasks.append(run_osm_country(iso_code, country_name, biz_name, tag, val))

                country_results = await asyncio.gather(*country_tasks, return_exceptions=True)
                country_total = sum(r for r in country_results if isinstance(r, int))
                if country_total:
                    logger.info(f"    Got {country_total} new leads from OSM Country queries (accumulated: {len(iteration_leads)})")

            if iteration_leads:
                all_unique = merge_leads_by_email(iteration_leads)
                ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
                path = os.path.join(OUTPUT_DIR, f"all_leads_{ts}.json")
                with open(path, "w", encoding="utf-8") as f:
                    json.dump(all_unique, f, indent=2, ensure_ascii=False)
                logger.info(f"  Saved {len(all_unique)} unique leads to {path}")

        exporter.flush()

        elapsed = time.time()
        stats = memory.get_stats()
        logger.info(f"  Stats: {stats['unique_emails_seen']} emails seen, {stats['leads_archived']} leads archived")

        # Hourly report
        flush_hourly_report(exporter, iteration_leads, iteration, iterations)

        # Print completion time estimate
        total_elapsed = time.time() - _session_start
        est = get_completion_estimate(len(iteration_leads), max_queries * len(SOURCES), total_elapsed)
        logger.info(f"  Iteration {iteration+1} complete. {est}")

    logger.info(f"{'='*60}")
    logger.info(f"DONE - All iterations complete")
    mem_stats = memory.get_stats()
    logger.info(f"Total: {mem_stats['leads_archived']} leads archived, {mem_stats['unique_emails_seen']} unique emails")
    logger.info(f"Sources: {mem_stats['sources_tracked']}")
    logger.info(f"Output dir: {OUTPUT_DIR}")
    logger.info(f"{'='*60}")


async def main():
    import argparse
    parser = argparse.ArgumentParser(description="Druvex Lead Scraper Engine")
    parser.add_argument("--iterations", type=int, default=5, help="Number of iterations to run")
    parser.add_argument("--quick", action="store_true", help="Quick test: 1 iteration, 3 queries")
    parser.add_argument("--stats", action="store_true", help="Show stats and exit")
    parser.add_argument("--discover", action="store_true", help="Discover new sources and exit")
    args = parser.parse_args()

    if args.stats:
        stats = memory.get_stats()
        print(json.dumps(stats, indent=2))
        best = memory.get_best_sources(10)
        for s in best:
            print(f"  {s['source']}: {s['total_found']} found, {s['total_accepted']} accepted, avg {s.get('avg_score', 0):.1f}")
        return

    if args.discover:
        candidates = memory.discover_new_sources()
        print(f"New source candidates: {candidates}")
        return

    if args.quick:
        await main_loop(iterations=1, max_queries=3)
    else:
        await main_loop(iterations=args.iterations)


if __name__ == "__main__":
    asyncio.run(main())
