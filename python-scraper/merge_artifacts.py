#!/usr/bin/env python3
"""Merge and deduplicate lead artifacts from GHA workers."""
import json
import glob
import os

leads_by_email = {}
leads_by_phone = {}
leads_by_company = {}
total_files = 0
total_raw = 0

for f in glob.glob('artifacts/**/*.json', recursive=True):
    try:
        data = json.load(open(f))
        if isinstance(data, list):
            total_files += 1
            total_raw += len(data)
            for lead in data:
                email = (lead.get('email') or '').strip().lower()
                phone = (lead.get('phone') or '').strip()
                company = (lead.get('company') or '').strip().lower()

                if email and email not in leads_by_email:
                    leads_by_email[email] = lead
                elif not email and phone and phone not in leads_by_phone:
                    leads_by_phone[phone] = lead
                elif not email and not phone and company and company not in leads_by_company:
                    leads_by_company[company] = lead
    except Exception:
        pass

all_leads = (
    list(leads_by_email.values())
    + list(leads_by_phone.values())
    + list(leads_by_company.values())
)

json.dump(all_leads, open('merged.json', 'w'), indent=2, ensure_ascii=False)

print(f'Files: {total_files}, Raw: {total_raw}, Unique: {len(all_leads)}')
print(f'  By email: {len(leads_by_email)}')
print(f'  By phone: {len(leads_by_phone)}')
print(f'  By company: {len(leads_by_company)}')

high = [l for l in all_leads if l.get('score', 0) >= 90]
med = [l for l in all_leads if 70 <= l.get('score', 0) < 90]
low = [l for l in all_leads if l.get('score', 0) < 70]
print(f'  Score 90+: {len(high)}')
print(f'  Score 70-89: {len(med)}')
print(f'  Score <70: {len(low)}')
