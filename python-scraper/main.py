import os
import json
import asyncio
import uuid
import time
import logging
import uvicorn
from fastapi import FastAPI, Request, BackgroundTasks
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from typing import List, Optional, Dict, Any
from scraper import perform_scrape, fetch_proxies, _global_dedup

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Druvex Lab Mass Lead Scraper Engine", version="2.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class ScrapeRequest(BaseModel):
    platform_ids: List[str]
    keywords: str
    max_results: int = 50
    site_patterns: Dict[str, str] = {}
    deep_scrape: bool = False
    location: Optional[str] = None
    role_filter: Optional[List[str]] = None


class MassScrapeRequest(BaseModel):
    """For 100M+ lead generation - massive batch scraping."""
    batches: List[ScrapeRequest]
    worker_id: Optional[str] = None
    priority: int = 0


class TaxonomyRequest(BaseModel):
    """Request for taxonomy expansion."""
    industry: str
    country: Optional[str] = None
    role: Optional[str] = None
    expand_count: int = 50


class BatchScrapeRequest(BaseModel):
    """For processing multiple keyword batches concurrently."""
    platform_ids: List[str]
    keyword_batches: List[str]
    max_results_per_batch: int = 50
    site_patterns: Dict[str, str] = {}
    concurrent_workers: int = 4


_active_log_queues: List[asyncio.Queue] = []
_job_registry: Dict[str, Dict[str, Any]] = {}
_proxy_refresh_interval = 300  # 5 minutes


async def _broadcast_log(source: str, status: str, message: str) -> None:
    payload = json.dumps({"source": source, "status": status, "message": message})
    for q in _active_log_queues:
        try:
            await q.put(f"data: {payload}\n\n")
        except Exception:
            pass


def log_callback(source: str, status: str, message: str) -> None:
    print(f"[{source}] {status}: {message}")
    try:
        loop = asyncio.get_running_loop()
        if loop.is_running():
            asyncio.ensure_future(_broadcast_log(source, status, message))
    except RuntimeError:
        pass


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "version": "2.0",
        "timestamp": time.time(),
        "active_jobs": len(_job_registry),
    }


@app.post("/scrape")
async def scrape(req: ScrapeRequest):
    results = await perform_scrape(
        req.platform_ids,
        req.keywords,
        req.max_results,
        req.site_patterns,
        log=log_callback,
        deep_scrape=req.deep_scrape,
        location=req.location,
        role_filter=req.role_filter,
    )

    total = sum(len(v) for v in results.values())
    all_leads = []
    for pid, leads in results.items():
        all_leads.extend(leads)

    return {
        "success": True,
        "results": results,
        "total": total,
        "platforms_scraped": len(results),
        "leads": all_leads,
    }


@app.post("/scrape/batch")
async def scrape_batch(req: BatchScrapeRequest, background_tasks: BackgroundTasks):
    """Process multiple keyword batches concurrently for massive scale."""
    job_id = str(uuid.uuid4())
    _job_registry[job_id] = {
        "id": job_id,
        "status": "running",
        "started_at": time.time(),
        "batches_total": len(req.keyword_batches),
        "batches_completed": 0,
        "total_leads": 0,
        "results": {},
    }

    async def _process_batch(batch_idx: int, keywords: str):
        try:
            batch_results = await perform_scrape(
                req.platform_ids,
                keywords,
                req.max_results_per_batch,
                req.site_patterns,
                log=log_callback,
            )
            _job_registry[job_id]["batches_completed"] += 1
            batch_leads = []
            for pid, leads in batch_results.items():
                batch_leads.extend(leads)
            _job_registry[job_id]["total_leads"] += len(batch_leads)
            _job_registry[job_id]["results"][f"batch_{batch_idx}"] = batch_leads
        except Exception as e:
            logger.error(f"Batch {batch_idx} failed: {e}")

    async def _run_all_batches():
        semaphore = asyncio.Semaphore(req.concurrent_workers)

        async def _limited_batch(idx: int, kw: str):
            async with semaphore:
                await _process_batch(idx, kw)

        tasks = [_limited_batch(i, kw) for i, kw in enumerate(req.keyword_batches)]
        await asyncio.gather(*tasks)
        _job_registry[job_id]["status"] = "completed"
        _job_registry[job_id]["completed_at"] = time.time()

    background_tasks.add_task(_run_all_batches)

    return {
        "success": True,
        "job_id": job_id,
        "batches": len(req.keyword_batches),
        "message": "Batch scraping started. Poll /jobs/{job_id} for status.",
    }


@app.post("/scrape/mass")
async def scrape_mass(req: MassScrapeRequest, background_tasks: BackgroundTasks):
    """Ultra-massive scraping endpoint for 100M+ leads pipeline."""
    job_id = str(uuid.uuid4())
    worker_id = req.worker_id or f"worker-{uuid.uuid4().hex[:8]}"

    _job_registry[job_id] = {
        "id": job_id,
        "worker_id": worker_id,
        "status": "running",
        "started_at": time.time(),
        "batches_total": len(req.batches),
        "batches_completed": 0,
        "total_leads": 0,
        "all_leads": [],
    }

    async def _process_mass_batch(batch_req: ScrapeRequest, batch_idx: int):
        try:
            results = await perform_scrape(
                batch_req.platform_ids,
                batch_req.keywords,
                batch_req.max_results,
                batch_req.site_patterns,
                log=log_callback,
                deep_scrape=batch_req.deep_scrape,
                location=batch_req.location,
                role_filter=batch_req.role_filter,
            )
            _job_registry[job_id]["batches_completed"] += 1
            batch_leads = []
            for pid, leads in results.items():
                batch_leads.extend(leads)
            _job_registry[job_id]["total_leads"] += len(batch_leads)
            _job_registry[job_id]["all_leads"].extend(batch_leads)
        except Exception as e:
            logger.error(f"Mass batch {batch_idx} failed: {e}")

    async def _run_mass_batches():
        for idx, batch_req in enumerate(req.batches):
            await _process_mass_batch(batch_req, idx)
            # Small delay between batches to avoid rate limits
            await asyncio.sleep(0.5)
        _job_registry[job_id]["status"] = "completed"
        _job_registry[job_id]["completed_at"] = time.time()

    background_tasks.add_task(_run_mass_batches)

    return {
        "success": True,
        "job_id": job_id,
        "worker_id": worker_id,
        "batches": len(req.batches),
        "message": "Mass scraping started. Poll /jobs/{job_id} for status.",
    }


@app.get("/jobs/{job_id}")
async def get_job(job_id: str):
    job = _job_registry.get(job_id)
    if not job:
        return JSONResponse(status_code=404, content={"error": "Job not found"})

    elapsed = time.time() - job["started_at"]
    return {
        "id": job["id"],
        "status": job["status"],
        "worker_id": job.get("worker_id"),
        "batches_completed": job["batches_completed"],
        "batches_total": job["batches_total"],
        "total_leads": job["total_leads"],
        "elapsed_seconds": round(elapsed, 1),
    }


@app.get("/jobs/{job_id}/leads")
async def get_job_leads(job_id: str, offset: int = 0, limit: int = 100):
    job = _job_registry.get(job_id)
    if not job:
        return JSONResponse(status_code=404, content={"error": "Job not found"})

    leads = job.get("all_leads", [])
    return {
        "total": len(leads),
        "offset": offset,
        "limit": limit,
        "leads": leads[offset:offset + limit],
    }


@app.delete("/jobs/{job_id}")
async def cancel_job(job_id: str):
    job = _job_registry.get(job_id)
    if not job:
        return JSONResponse(status_code=404, content={"error": "Job not found"})
    job["status"] = "cancelled"
    return {"success": True, "message": f"Job {job_id} cancelled"}


@app.get("/jobs")
async def list_jobs():
    jobs = []
    for jid, job in _job_registry.items():
        jobs.append({
            "id": job["id"],
            "status": job["status"],
            "total_leads": job["total_leads"],
            "batches_completed": job["batches_completed"],
            "batches_total": job["batches_total"],
        })
    return {"jobs": jobs, "total": len(jobs)}


@app.post("/proxies/refresh")
async def refresh_proxies():
    """Force refresh the proxy pool."""
    from scraper import _PROXY_CACHE, _PROXY_FAIL_COUNT
    _PROXY_CACHE.clear()
    _PROXY_FAIL_COUNT.clear()
    proxies = await fetch_proxies()
    return {
        "success": True,
        "proxy_count": len(proxies),
        "message": "Proxy pool refreshed",
    }


@app.get("/proxies/stats")
async def proxy_stats():
    from scraper import _PROXY_CACHE, _PROXY_FAIL_COUNT
    return {
        "total_proxies": len(_PROXY_CACHE),
        "failed_proxies": len([p for p, c in _PROXY_FAIL_COUNT.items() if c >= 3]),
        "healthy_proxies": len([p for p, c in _PROXY_FAIL_COUNT.items() if c < 3]),
    }


@app.get("/scrape/stream")
async def scrape_stream(request: Request):
    queue: asyncio.Queue = asyncio.Queue()
    _active_log_queues.append(queue)

    async def event_generator():
        try:
            while True:
                if await request.is_disconnected():
                    break
                try:
                    msg = await asyncio.wait_for(queue.get(), timeout=10)
                    yield msg
                except asyncio.TimeoutError:
                    yield "data: {}\n\n"
        finally:
            if queue in _active_log_queues:
                _active_log_queues.remove(queue)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


if __name__ == "__main__":
    port = int(os.environ.get("PYTHON_SCRAPER_PORT", "5051"))
    uvicorn.run("main:app", host="0.0.0.0", port=port, reload=True)
