#!/usr/bin/env python3
"""Generate multiple staggered workflow files for GitHub Actions."""
import json
import os

WORKER_RUN_STEP = '''      - name: Run scraper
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
          python worker.py --id "$WORKER_ID" --iterations ${{ inputs.iterations || '3' }} --pat "$MY_PAT" --queries 500'''

def gen_workflow(name, workers_start, workers_end, schedule=None):
    workers = json.dumps(list(range(workers_start, workers_end + 1)))
    
    lines = []
    lines.append('name: ' + name)
    lines.append('')
    lines.append('on:')
    lines.append('  push:')
    lines.append('    branches: [main]')
    lines.append('  workflow_dispatch:')
    lines.append('    inputs:')
    lines.append('      iterations:')
    lines.append('        description: "Iterations per worker"')
    lines.append('        required: true')
    lines.append('        default: "3"')
    
    if schedule:
        lines.append('  schedule:')
        lines.append("    - cron: '" + schedule + "'")
    
    lines.append('')
    lines.append('jobs:')
    lines.append('  scrape:')
    lines.append('    runs-on: ubuntu-latest')
    lines.append('    strategy:')
    lines.append('      matrix:')
    lines.append('        worker: ' + workers)
    lines.append('      fail-fast: false')
    lines.append('      max-parallel: 255')
    lines.append('')
    lines.append('    steps:')
    lines.append('      - uses: actions/checkout@v4')
    lines.append('')
    lines.append('      - name: Setup Python')
    lines.append('        uses: actions/setup-python@v5')
    lines.append('        with:')
    lines.append('          python-version: "3.10"')
    lines.append('')
    lines.append('      - name: Install deps')
    lines.append('        run: pip install httpx beautifulsoup4')
    lines.append('')
    lines.append(WORKER_RUN_STEP)
    lines.append('')
    lines.append('      - name: Upload lead files')
    lines.append('        uses: actions/upload-artifact@v4')
    lines.append('        with:')
    lines.append('          name: leads-w${{ matrix.worker }}')
    lines.append('          path: python-scraper/leads_output/*.json')
    lines.append('          retention-days: 1')
    lines.append('')
    lines.append('  merge:')
    lines.append('    if: always()')
    lines.append('    needs: scrape')
    lines.append('    runs-on: ubuntu-latest')
    lines.append('    steps:')
    lines.append('      - uses: actions/checkout@v4')
    lines.append('      - name: Download all artifacts')
    lines.append('        uses: actions/download-artifact@v4')
    lines.append('        with:')
    lines.append('          path: artifacts')
    lines.append('')
    lines.append('      - name: Merge and deduplicate')
    lines.append('        run: python python-scraper/merge_artifacts.py')
    lines.append('')
    lines.append('      - name: Upload merged')
    lines.append('        uses: actions/upload-artifact@v4')
    lines.append('        with:')
    lines.append('          name: leads-merged-${{ github.run_id }}')
    lines.append('          path: merged.json')
    
    return '\n'.join(lines) + '\n'

# Generate 4 workflows (255 workers each, staggered)
workflows = [
    ("scrape_batch_1.yml", 1, 255, None),        # Manual/push trigger only
    ("scrape_batch_2.yml", 1, 255, "15 * * * *"), # Every hour at :15
    ("scrape_batch_3.yml", 1, 255, "30 * * * *"), # Every hour at :30
    ("scrape_batch_4.yml", 1, 255, "45 * * * *"), # Every hour at :45
]

out_dir = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    '..', '.github', 'workflows'
)
os.makedirs(out_dir, exist_ok=True)

for filename, start, end, schedule in workflows:
    content = gen_workflow(f"Scrape Batch ({start}-{end})", start, end, schedule)
    path = os.path.join(out_dir, filename)
    with open(path, 'w', newline='\n') as f:
        f.write(content)
    print(f"Written: {path}")

print(f"\nTotal: {len(workflows)} workflows x 255 workers = {len(workflows) * 255} workers")
print(f"Each worker does 500 queries x 43 sources = 21,500 tasks")
print(f"Estimated: ~{len(workflows) * 255 * 382:,.0f} leads/hour")
