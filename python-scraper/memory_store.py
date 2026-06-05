import sqlite3
import json
import os
import time
import hashlib
from datetime import datetime
from typing import Optional, Set, Dict, List, Any

DB_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "scraper_memory")
os.makedirs(DB_DIR, exist_ok=True)
DB_PATH = os.path.join(DB_DIR, "memory.db")


class MemoryStore:
    def __init__(self, db_path: str = DB_PATH):
        self.db_path = db_path
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._lock = __import__("threading").Lock()
        self._init_db()

    def _init_db(self):
        cur = self._conn.cursor()
        cur.executescript("""
            CREATE TABLE IF NOT EXISTS seen_emails (
                email TEXT PRIMARY KEY COLLATE NOCASE,
                first_seen TEXT NOT NULL,
                source TEXT
            );
            CREATE TABLE IF NOT EXISTS seen_phones (
                phone TEXT PRIMARY KEY,
                first_seen TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS seen_companies (
                company TEXT PRIMARY KEY COLLATE NOCASE,
                first_seen TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS seen_domains (
                domain TEXT PRIMARY KEY COLLATE NOCASE,
                first_seen TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS source_stats (
                source TEXT PRIMARY KEY,
                total_found INTEGER DEFAULT 0,
                total_accepted INTEGER DEFAULT 0,
                avg_score REAL DEFAULT 0.0,
                sum_score REAL DEFAULT 0.0,
                rate_limit_hits INTEGER DEFAULT 0,
                last_run TEXT,
                enabled INTEGER DEFAULT 1
            );
            CREATE TABLE IF NOT EXISTS query_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                query TEXT NOT NULL,
                source TEXT NOT NULL,
                leads_found INTEGER DEFAULT 0,
                leads_accepted INTEGER DEFAULT 0,
                avg_score REAL DEFAULT 0.0,
                run_time_sec REAL DEFAULT 0.0,
                timestamp TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS leads_archive (
                lead_id TEXT PRIMARY KEY,
                email TEXT,
                phone TEXT,
                name TEXT,
                company TEXT,
                title TEXT,
                location TEXT,
                website TEXT,
                source TEXT,
                score INTEGER,
                found_at TEXT NOT NULL,
                raw_data TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_queries_source ON query_history(source);
            CREATE INDEX IF NOT EXISTS idx_queries_time ON query_history(timestamp);
            CREATE INDEX IF NOT EXISTS idx_leads_email ON leads_archive(email);
            CREATE INDEX IF NOT EXISTS idx_leads_source ON leads_archive(source);
        """)
        self._conn.commit()

    def is_new_email(self, email: str) -> bool:
        if not email or "@" not in email:
            return False
        cur = self._conn.cursor()
        cur.execute("SELECT 1 FROM seen_emails WHERE email = ? COLLATE NOCASE", (email.strip().lower(),))
        return cur.fetchone() is None

    def mark_email(self, email: str, source: str = ""):
        if not email or "@" not in email:
            return
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO seen_emails (email, first_seen, source) VALUES (?, ?, ?)",
                (email.strip().lower(), datetime.utcnow().isoformat(), source),
            )
            self._conn.commit()

    def is_new_phone(self, phone: str) -> bool:
        if not phone:
            return False
        clean = re.sub(r"\D", "", phone) if __import__("re") else phone
        cur = self._conn.cursor()
        cur.execute("SELECT 1 FROM seen_phones WHERE phone = ?", (clean,))
        return cur.fetchone() is None

    def mark_phone(self, phone: str):
        if not phone:
            return
        clean = re.sub(r"\D", "", phone) if __import__("re") else phone
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO seen_phones (phone, first_seen) VALUES (?, ?)",
                (clean, datetime.utcnow().isoformat()),
            )
            self._conn.commit()

    def is_new_company(self, company: str) -> bool:
        if not company or len(company) < 3:
            return False
        cur = self._conn.cursor()
        cur.execute("SELECT 1 FROM seen_companies WHERE company = ? COLLATE NOCASE", (company.strip(),))
        return cur.fetchone() is None

    def mark_company(self, company: str):
        if not company or len(company) < 3:
            return
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO seen_companies (company, first_seen) VALUES (?, ?)",
                (company.strip(), datetime.utcnow().isoformat()),
            )
            self._conn.commit()

    def is_new_domain(self, domain: str) -> bool:
        if not domain or "." not in domain:
            return False
        cur = self._conn.cursor()
        cur.execute("SELECT 1 FROM seen_domains WHERE domain = ? COLLATE NOCASE", (domain.strip().lower(),))
        return cur.fetchone() is None

    def mark_domain(self, domain: str):
        if not domain or "." not in domain:
            return
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO seen_domains (domain, first_seen) VALUES (?, ?)",
                (domain.strip().lower(), datetime.utcnow().isoformat()),
            )
            self._conn.commit()

    def is_duplicate(self, email: str, phone: str, company: str, domain: str) -> bool:
        if email and not self.is_new_email(email):
            return True
        if phone and not self.is_new_phone(phone):
            return True
        if company and len(company) > 3 and not self.is_new_company(company):
            return True
        if domain and "." in domain and not self.is_new_domain(domain):
            return True
        return False

    def mark_seen(self, email: str, phone: str, company: str, domain: str, source: str = ""):
        self.mark_email(email, source)
        self.mark_phone(phone)
        self.mark_company(company)
        self.mark_domain(domain)

    def record_source_result(self, source: str, found: int, accepted: int, avg_score: float):
        with self._lock:
            cur = self._conn.execute(
                "SELECT total_found, total_accepted, sum_score FROM source_stats WHERE source = ?",
                (source,),
            )
            row = cur.fetchone()
            if row:
                tf = row["total_found"] + found
                ta = row["total_accepted"] + accepted
                ss = row["sum_score"] + avg_score * accepted
                new_avg = ss / max(ta, 1)
                self._conn.execute(
                    """UPDATE source_stats SET total_found=?, total_accepted=?, avg_score=?, sum_score=?, last_run=?
                       WHERE source=?""",
                    (tf, ta, round(new_avg, 2), ss, datetime.utcnow().isoformat(), source),
                )
            else:
                self._conn.execute(
                    """INSERT INTO source_stats (source, total_found, total_accepted, avg_score, sum_score, last_run)
                       VALUES (?, ?, ?, ?, ?, ?)""",
                    (source, found, accepted, round(avg_score, 2), avg_score * accepted, datetime.utcnow().isoformat()),
                )
            self._conn.commit()

    def record_rate_limit(self, source: str):
        with self._lock:
            self._conn.execute(
                "UPDATE source_stats SET rate_limit_hits = rate_limit_hits + 1 WHERE source = ?",
                (source,),
            )
            self._conn.commit()

    def record_query(self, query: str, source: str, found: int, accepted: int, avg_score: float, run_time: float):
        with self._lock:
            self._conn.execute(
                """INSERT INTO query_history (query, source, leads_found, leads_accepted, avg_score, run_time_sec, timestamp)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (query, source, found, accepted, round(avg_score, 2), round(run_time, 2), datetime.utcnow().isoformat()),
            )
            self._conn.commit()

    def archive_lead(self, lead: dict):
        email = (lead.get("email") or "").strip().lower()
        lid = hashlib.md5(("|".join([
            email, lead.get("phone", ""),
            (lead.get("name") or "").lower(),
            (lead.get("company") or "").lower(),
        ])).encode()).hexdigest()
        with self._lock:
            self._conn.execute(
                """INSERT OR IGNORE INTO leads_archive (lead_id, email, phone, name, company, title, location, website, source, score, found_at, raw_data)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (lid, email, lead.get("phone", ""), lead.get("name", ""), lead.get("company", ""),
                 lead.get("title", ""), lead.get("location", ""), lead.get("website", ""),
                 lead.get("source", ""), lead.get("score", 0), datetime.utcnow().isoformat(),
                 json.dumps(lead, default=str)[:5000]),
            )
            self._conn.commit()

    def get_best_sources(self, limit: int = 5) -> List[Dict]:
        cur = self._conn.execute(
            """SELECT source, total_found, total_accepted, avg_score, rate_limit_hits, enabled
               FROM source_stats WHERE enabled = 1 AND total_accepted > 0
               ORDER BY avg_score DESC, total_accepted DESC LIMIT ?""",
            (limit,),
        )
        return [dict(r) for r in cur.fetchall()]

    def get_source(self, name: str) -> Optional[Dict]:
        cur = self._conn.execute("SELECT * FROM source_stats WHERE source = ?", (name,))
        row = cur.fetchone()
        return dict(row) if row else None

    def enable_source(self, name: str, enabled: bool = True):
        with self._lock:
            self._conn.execute("UPDATE source_stats SET enabled = ? WHERE source = ?", (1 if enabled else 0, name))
            self._conn.commit()

    def discover_new_sources(self) -> List[str]:
        candidates = []
        existing = {r["source"] for r in self._conn.execute("SELECT source FROM source_stats").fetchall()}
        for src in SOURCE_CANDIDATES:
            if src not in existing:
                candidates.append(src)
        return candidates

    def get_total_leads(self) -> int:
        cur = self._conn.execute("SELECT COUNT(*) as c FROM leads_archive")
        return cur.fetchone()["c"]

    def get_stats(self) -> Dict:
        cur = self._conn.execute("SELECT COUNT(*) as c FROM seen_emails")
        emails = cur.fetchone()["c"]
        cur = self._conn.execute("SELECT COUNT(*) as c FROM leads_archive")
        archived = cur.fetchone()["c"]
        cur = self._conn.execute("SELECT COUNT(*) as c FROM source_stats")
        sources = cur.fetchone()["c"]
        cur = self._conn.execute("SELECT SUM(total_found) as f, SUM(total_accepted) as a FROM source_stats")
        row = cur.fetchone()
        return {
            "unique_emails_seen": emails,
            "leads_archived": archived,
            "sources_tracked": sources,
            "total_found": row["f"] or 0,
            "total_accepted": row["a"] or 0,
        }

    def close(self):
        self._conn.close()


SOURCE_CANDIDATES = [
    "GitHub API - User Search",
    "GitHub API - Repository Search",
    "GitHub API - Organization Members",
    "HackerNews Algolia - Stories",
    "HackerNews Algolia - Users",
    "HackerNews Algolia - Show HN",
    "Dev.to API - Articles",
    "Dev.to API - Users",
    "Product Hunt - Posts",
    "Product Hunt - Makers",
    "NPM Registry - Maintainers",
    "PyPI - Maintainers",
    "DockerHub - Repositories",
    "DockerHub - Teams",
    "StackOverflow - Users",
    "StackOverflow - Questions",
    "GitLab - Users",
    "GitLab - Projects",
    "BitBucket - Users",
    "Keybase - Users",
    "SEC EDGAR - Filings",
    "Reddit - Submissions",
    # Global sources (worldwide coverage)
    "Registry-Lookup Global",
    "OpenRegistry Officers",
    "Website Crawler",
    "SEC EDGAR Companies",
    # Future global sources
    "Common Crawl - Email Extraction",
    "OpenCorporates - Company Search",
    "Wikipedia - Company Listings",
    "Crunchbase - Company Profiles",
    "Angellist - Startup Profiles",
]


memory = MemoryStore()


import re
re_sub = __import__("re").sub
