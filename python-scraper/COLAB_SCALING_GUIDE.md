# How to Run 10,000+ Workers on Google Colab

## Quick Start (5 minutes)

### Step 1: Upload the Notebook
1. Go to https://colab.research.google.com
2. Click **File → Upload notebook**
3. Upload `druvex_colab_worker.ipynb`

### Step 2: Set API Keys
In cell 1, paste your keys:
- `GITHUB_PAT` — your classic PAT (required for 90+ scoring)
- `OPENROUTER_API_KEY` — for Hermes AI enrichment
- `GROQ_API_KEY` — backup AI enrichment

### Step 3: Run One Notebook
1. Click **Runtime → Run all**
2. Wait for it to complete (~5-10 min)
3. Check the output — you should see leads being collected

### Step 4: Scale to 10,000 Workers

**Option A: Manual (Simple)**
- Open 200 Colab tabs in your browser
- Upload the same notebook to each
- Set API keys in each
- Run all cells in each tab
- Each tab = 50 workers = **10,000 total workers**

**Option B: Browser Extension (Faster)**
- Install "Tab Reloader" or "Tab Manager" extension
- Open 200 tabs to colab.research.google.com
- Use extension to auto-upload and run notebook in all tabs

**Option C: Colab API (Automated)**
- Use Google Colab REST API to programmatically create and run notebooks
- Can create 200 notebooks automatically
- Requires Google Cloud credentials

## Performance Expectations

| Workers | Leads/Hour | Time to 100M |
|---------|------------|--------------|
| 50 (1 notebook) | 38,200 | ~109 days |
| 500 (10 notebooks) | 382,000 | ~11 days |
| 5,000 (100 notebooks) | 3,820,000 | ~26 hours |
| 10,000 (200 notebooks) | 7,640,000 | ~13 hours |

## Limits & Warnings

- **Colab free tier**: 12 hours max runtime per notebook
- **Colab Pro**: 24 hours, more RAM, GPU
- **Network**: Colab shares bandwidth across all notebooks on same IP
- **API rate limits**: Each source has its own limits
  - GitHub API: 5,000 req/hr per IP
  - Foursquare: 5,000 req/hr
  - OSM Overpass: varies

## Tips for Maximum Performance

1. **Use Colab Pro** ($10/mo) — 24hr runtime, better hardware
2. **Use different Google accounts** — each gets separate IP/bandwidth
3. **Stagger start times** — don't start all 200 at once
4. **Monitor progress** — check leads_output folder periodically
5. **Download leads regularly** — don't let files grow too large

## Troubleshooting

- **"Runtime disconnected"** — Enable Keep Alive (cell 6)
- **"Too many connections"** — Reduce NUM_WORKERS to 20
- **"Rate limited"** — Wait 1 hour, or add more API keys
- **"No leads found"** — Check API keys are set correctly
