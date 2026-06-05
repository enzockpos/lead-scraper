#!/usr/bin/env python3
"""
Druvex Distributed Worker - run thousands of instances in parallel.
Usage:
  python worker.py --id node-001 --pat "ghp_xxx" [--pat "ghp_yyy"]
  python worker.py --id colab-01 --pat "$GITHUB_PAT" --queries "CEO,CTO,Founder"
  python worker.py --coordinator-url "https://raw.githubusercontent.com/user/repo/main/tasks.json"

Architecture:
  [Coordinator: GitHub Repo / Google Sheet / JSON file]
      └── Tasks: { "query": "CEO at", "status": "pending" }
  [Workers: Colab / GHA / VPS]
      └── Pull tasks -> execute -> push results

Each worker runs autonomously. No central server needed.
"""
import asyncio
import json
import os
import sys
import time
import random
import hashlib
import argparse
import logging
from datetime import datetime
from typing import List, Optional
from urllib.parse import quote

OUTPUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "leads_output")
os.makedirs(OUTPUT_DIR, exist_ok=True)

# Load .env file if present (for local development)
_env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
if os.path.exists(_env_path):
    with open(_env_path) as _f:
        for _line in _f:
            _line = _line.strip()
            if _line and not _line.startswith("#") and "=" in _line:
                _k, _v = _line.split("=", 1)
                os.environ.setdefault(_k.strip(), _v.strip())

logger = None


async def work_loop(worker_id: str, max_queries: int = 50, iterations: int = 3):
    from scraper_engine import main_loop
    from memory_store import MemoryStore

    # Create worker-specific database to avoid conflicts in batch mode
    worker_db_dir = os.path.join(OUTPUT_DIR, "worker_dbs")
    os.makedirs(worker_db_dir, exist_ok=True)
    worker_db = os.path.join(worker_db_dir, f"memory_{worker_id}.db")
    worker_memory = MemoryStore(worker_db)

    # Patch the memory store in scraper_engine
    import scraper_engine
    scraper_engine.memory = worker_memory

    logger.info(f"Worker [{worker_id}] starting: {iterations} iterations, {max_queries} queries each")

    for i in range(iterations):
        logger.info(f"[{worker_id}] Iteration {i+1}/{iterations}")
        try:
            await main_loop(iterations=1, max_queries=max_queries)
            stats = worker_memory.get_stats()
            logger.info(f"[{worker_id}] Stats: {stats['leads_archived']} leads, {stats['unique_emails_seen']} emails")
        except Exception as e:
            logger.error(f"[{worker_id}] Iteration failed: {e}")

        if i < iterations - 1:
            wait = random.randint(30, 120)
            logger.info(f"[{worker_id}] Waiting {wait}s before next iteration...")
            await asyncio.sleep(wait)

    logger.info(f"[{worker_id}] Done. Total leads: {worker_memory.get_stats()['leads_archived']}")


def run_standalone(worker_id: str, pats: List[str], queries: List[str], iterations: int):
    if pats:
        os.environ["GITHUB_PAT"] = ",".join(pats)
        logger.info(f"[{worker_id}] Loaded {len(pats)} PATs")

    if queries:
        from scraper_engine import SEARCH_TERMS
        SEARCH_TERMS.clear()
        SEARCH_TERMS.extend(queries)
        logger.info(f"[{worker_id}] Using {len(queries)} custom queries")

    # Partition queries deterministically by worker ID for zero overlap
    if not queries:
        total_workers = int(os.environ.get("TOTAL_WORKERS", "1"))
        worker_num = int(hashlib.md5(worker_id.encode()).hexdigest(), 16) % total_workers if total_workers > 1 else 0
        from scraper_engine import SEARCH_TERMS
        partitioned = [q for i, q in enumerate(SEARCH_TERMS) if i % total_workers == worker_num]
        if partitioned:
            SEARCH_TERMS.clear()
            SEARCH_TERMS.extend(partitioned)
            logger.info(f"[{worker_id}] Partitioned: worker {worker_num}/{total_workers}, {len(SEARCH_TERMS)} queries")

    # Add gold queries for this worker (high-value CEO/Founder targets)
    from scraper_engine import GOLD_QUERIES
    added = 0
    for q in GOLD_QUERIES:
        if q not in SEARCH_TERMS:
            SEARCH_TERMS.append(q)
            added += 1
    if added:
        logger.info(f"[{worker_id}] Added {added} gold queries")

    asyncio.run(work_loop(worker_id, max_queries=len(SEARCH_TERMS) or 50, iterations=iterations))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Druvex Distributed Worker")
    parser.add_argument("--id", default=f"worker-{os.getpid()}", help="Unique worker ID")
    parser.add_argument("--pat", action="append", help="GitHub PAT(s). Can be specified multiple times")
    parser.add_argument("--queries", help="Comma-separated custom queries")
    parser.add_argument("--iterations", type=int, default=3, help="Number of iterations")
    parser.add_argument("--coordinator-url", help="URL to fetch tasks from (JSON)")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format=f"[%(asctime)s][{args.id}] %(levelname)s: %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(
                os.path.join(OUTPUT_DIR, f"worker_{args.id}.log"),
                mode="a", encoding="utf-8",
            ),
        ],
    )
    logger = logging.getLogger("worker")

    pats = args.pat or [os.environ.get("GITHUB_PAT", "")]
    pats = [p for p in pats if p.strip()]

    queries = []
    if args.queries:
        queries = [q.strip() for q in args.queries.split(",") if q.strip()]

    if args.coordinator_url:
        import urllib.request
        logger.info(f"[{args.id}] Fetching tasks from {args.coordinator_url}")
        try:
            resp = urllib.request.urlopen(args.coordinator_url)
            tasks = json.loads(resp.read())
            if isinstance(tasks, list):
                queries = [t["query"] for t in tasks if t.get("status") == "pending"]
                logger.info(f"[{args.id}] Got {len(queries)} pending tasks from coordinator")
        except Exception as e:
            logger.error(f"[{args.id}] Failed to fetch tasks: {e}")

    run_standalone(args.id, pats, queries, args.iterations)
