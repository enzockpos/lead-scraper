#!/usr/bin/env python3
"""Generate the production scrape.yml workflow file for 255 workers."""
import json
import os

workers = json.dumps(list(range(1, 256)))

workflow = '''name: Scrape Leads (255 Workers)

on:
  push:
    branches: [main]
  workflow_dispatch:
    inputs:
      iterations:
        description: "Iterations per worker"
        required: true
        default: "3"

jobs:
  scrape:
    runs-on: ubuntu-latest
    strategy:
      matrix:
        worker: WORKERS_PLACEHOLDER
      fail-fast: false
      max-parallel: 255

    steps:
      - uses: actions/checkout@v4

      - name: Setup Python
        uses: actions/setup-python@v5
        with:
          python-version: "3.10"

      - name: Install deps
        run: pip install httpx beautifulsoup4

      - name: Run scraper
        env:
          SCRAPER_PATS: ${{ secrets.SCRAPER_PATS }}
          GROQ_API_KEY: ${{ secrets.GROQ_API_KEY }}
          OPENROUTER_API_KEY: ${{ secrets.OPENROUTER_API_KEY }}
          GEMINI_API_KEY: ${{ secrets.GEMINI_API_KEY }}
          FOURSQUARE_API_KEY: ${{ secrets.FOURSQUARE_API_KEY }}
          TOMTOM_API_KEY: ${{ secrets.TOMTOM_API_KEY }}
        run: |
          cd python-scraper
          WORKER_ID="gh-${{ github.run_id }}-w${{ matrix.worker }}"
          IFS=',' read -ra PATS <<< "$SCRAPER_PATS"
          IDX=$(( (${{ matrix.worker }} - 1) % ${#PATS[@]} ))
          MY_PAT="${PATS[$IDX]}"
          python worker.py --id "$WORKER_ID" --iterations ${{ inputs.iterations || '3' }} --pat "$MY_PAT" --queries 500

      - name: Upload lead files
        uses: actions/upload-artifact@v4
        with:
          name: leads-w${{ matrix.worker }}
          path: python-scraper/leads_output/*.json
          retention-days: 1

  merge:
    if: always()
    needs: scrape
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - name: Download all artifacts
        uses: actions/download-artifact@v4
        with:
          path: artifacts

      - name: Merge and deduplicate
        run: python python-scraper/merge_artifacts.py

      - name: Upload merged
        uses: actions/upload-artifact@v4
        with:
          name: leads-merged-${{ github.run_id }}
          path: merged.json
'''

workflow = workflow.replace('WORKERS_PLACEHOLDER', workers)

out_path = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    '..', '.github', 'workflows', 'scrape.yml'
)
out_path = os.path.normpath(out_path)

with open(out_path, 'w', newline='\n') as f:
    f.write(workflow)

print(f'Written to {out_path}')
print(f'Workers: 255')
print(f'Queries per worker: 500')
