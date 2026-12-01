#!/usr/bin/env python3
"""CKBA holiday notice: read reviewed local ICS (or optional HTTPS ICS), notify Discord.

Dependencies: requests, python-dotenv (optional for .env).
Events must be all-day events with a country code at the beginning of SUMMARY,
e.g. [JP] New Year's Day. DTEND for all-day ICS is exclusive.
"""
import argparse
import datetime as dt
import os
import re
from collections import defaultdict
from pathlib import Path

import requests

try:
    from dotenv import load_dotenv
    load_dotenv(Path(__file__).resolve().parent / '.env')
except ImportError:
    pass

COUNTRIES = {
    'CN': ('🇨🇳', 'Mainland China'),
    'HK': ('🇭🇰', 'Hong Kong, China'),
    'PH': ('🇵🇭', 'Philippines'),
    'MY': ('🇲🇾', 'Malaysia'),
    'US': ('🇺🇸', 'United States'),
    'JP': ('🇯🇵', 'Japan'),
    'CA': ('🇨🇦', 'Canada'),
    'AU': ('🇦🇺', 'Australia'),
    'UK': ('🇬🇧', 'United Kingdom'),
    'GB': ('🇬🇧', 'United Kingdom'),
    'MK': ('🇲🇰', 'North Macedonia'),
    'CH': ('🇨🇭', 'Switzerland'),
    'MX': ('🇲🇽', 'Mexico City, Mexico'),
}
ORDER = ['CN','HK','PH','MY','US','JP','CA','AU','UK','MK','CH','MX']
COUNTRY_ORDER = {country: i for i, country in enumerate(ORDER)}


def unfold_ics(text):
    """RFC 5545 line unfolding: a CRLF followed by WSP continues previous line."""
    lines = []
    for line in text.replace('\r\n', '\n').replace('\r', '\n').split('\n'):
        if line.startswith((' ', '\t')) and lines:
            lines[-1] += line[1:]
        else:
            lines.append(line)
    return lines


def unescape_ics(text):
    return (text.replace('\\N', '\n').replace('\\n', '\n')
            .replace('\\,', ',').replace('\\;', ';').replace('\\\\', '\\'))


def parse_ics(raw):
    """Parse all-day VEVENTs, avoiding recurring-rule expansion or timezone guessing."""
    events, data, inside = [], {}, False
    for line in unfold_ics(raw):
        if line == 'BEGIN:VEVENT':
            inside, data = True, {}
        elif line == 'END:VEVENT':
            inside = False
            summary = unescape_ics(data.get('SUMMARY', '')).strip()
            m = re.match(r'^\[([A-Za-z]{2})\]\s*(.+)$', summary)
            if not m or not data.get('DTSTART'):
                continue
            code, name = m.group(1).upper(), m.group(2).strip()
            if code not in COUNTRIES or name == '':
                continue
            if code == 'GB':
                code = 'UK'
            start_str = data['DTSTART']
            end_str = data.get('DTEND')
            # Do not treat timed events as all-day holidays.
            if not re.fullmatch(r'\d{8}', start_str):
                continue
            try:
                start = dt.datetime.strptime(start_str, '%Y%m%d').date()
                end_exclusive = (dt.datetime.strptime(end_str, '%Y%m%d').date()
                                 if end_str and re.fullmatch(r'\d{8}', end_str)
                                 else start + dt.timedelta(days=1))
            except ValueError:
                continue
            if end_exclusive <= start:
                continue
            description = unescape_ics(data.get('DESCRIPTION', '')).strip()
            events.append({'code': code, 'name': name, 'start': start,
                           'end': end_exclusive - dt.timedelta(days=1),
                           'description': description,
                           'uid': data.get('UID', '')})
        elif inside and ':' in line:
            key, value = line.split(':', 1)
            key = key.split(';', 1)[0].upper()
            if key not in data:
                data[key] = value
    return events


def month_bounds(year, month):
    start = dt.date(year, month, 1)
    end = dt.date(year + (month == 12), (month % 12) + 1, 1) - dt.timedelta(days=1)
    return start, end


def next_month(today):
    return today.year + (today.month == 12), today.month % 12 + 1


def load_ics(path, url):
    if url:
        if not url.startswith('https://'):
            raise ValueError('HOLIDAY_ICS_URL must use HTTPS')
        response = requests.get(url, timeout=30, headers={'User-Agent': 'CKBA-Holiday-Notice/1.0'})
        response.raise_for_status()
        if len(response.content) > 5_000_000:
            raise ValueError('ICS file exceeds 5 MB')
        raw = response.content.decode('utf-8-sig')
    else:
        file_path = Path(path).expanduser().resolve()
        raw = file_path.read_text(encoding='utf-8-sig')
    if 'BEGIN:VCALENDAR' not in raw or 'END:VCALENDAR' not in raw:
        raise ValueError('Invalid ICS: VCALENDAR boundaries not found')
    return raw


def select_events(events, year, month):
    first, last = month_bounds(year, month)
    picked = [e for e in events if e['start'] <= last and e['end'] >= first]
    picked.sort(key=lambda e: (COUNTRY_ORDER.get(e['code'], 99), e['start'], e['name']))
    # Deduplicate identical events from combined ICS files.
    unique, seen = [], set()
    for e in picked:
        key = (e['code'], e['name'], e['start'], e['end'])
        if key not in seen:
            unique.append(e)
            seen.add(key)
    return unique


def fmt_date(start, end):
    s = f'{start:%b} {start.day}'
    if start == end:
        return s
    if start.year == end.year and start.month == end.month:
        return f'{s} - {end.day}'
    return f'{s} - {end:%b} {end.day}'


def render_message(events, year, month, today):
    month_name = dt.date(year, month, 1).strftime('%B %Y')
    lines = [f'# 📢 Administration Notice [{year}]', '',
             f'## {month_name} Public Holiday Reference (Global)', '',
             'Dear team,', '',
             f'Below is a reference to public holidays observed across countries and regions in {month_name}, including specific holiday arrangements where available.',
             '',
             'As a distributed team, we keep things flexible across regions and time zones. The information below is shared for general awareness.',
             '', '---', '']
    grouped = defaultdict(list)
    for event in events:
        grouped[event['code']].append(event)
    if not events:
        lines.append('No public holidays next month across tracked regions.')
    for code in ORDER:
        if not grouped[code]:
            continue
        flag, country = COUNTRIES[code]
        lines.append(f'### {flag} {country}')
        for e in grouped[code]:
            name = e['name']
            # Distinguish workdays from actual holidays in China.
            prefix = '[Working Day] ' if re.search(r'working day|make.?up work|补班', name, re.I) else ''
            lines.append(f"- {fmt_date(e['start'], e['end'])}: {prefix}{name}")
        lines.append('')
    lines.extend(['---', '', '## 🗒️ Notes', '',
                  '- Please arrange your work accordingly ahead of the holidays.',
                  '- Stay reachable during holidays if urgent matters arise.',
                  '- For countries with **federal, state, provincial, territorial, or canton-based holiday systems** (e.g. Australia, Canada, Malaysia, Switzerland, and the United States), additional public holidays or observances may apply depending on your local jurisdiction. Please refer to your local arrangements where applicable.',
                  '- Holidays depend on the published data file; verify any pending or updated government announcements before relying on the notice for leave planning.',
                  '', '---', '', 'Operations Team', '',
                  f'{today:%B} {today.day}, {today.year}'])
    return '\n'.join(lines)


def discord_chunks(message, limit=1900):
    chunks, buf = [], ''
    for line in message.splitlines():
        piece = line + '\n'
        if len(piece) > limit:
            raise ValueError('Single notice line exceeds Discord message limit')
        if buf and len(buf) + len(piece) > limit:
            chunks.append(buf.rstrip())
            buf = ''
        buf += piece
    if buf.strip():
        chunks.append(buf.rstrip())
    return chunks


def send_discord(message, webhook):
    if not webhook:
        raise ValueError('DISCORD_WEBHOOK must be configured when sending')
    for chunk in discord_chunks(message):
        r = requests.post(webhook, json={'content': chunk}, timeout=30)
        r.raise_for_status()


def main():
    parser = argparse.ArgumentParser(description='Generate next-month holiday notice from ICS')
    parser.add_argument('--ics', default=os.getenv('HOLIDAY_ICS_PATH', str(Path(__file__).with_name('holidays.ics'))))
    parser.add_argument('--url', default=os.getenv('HOLIDAY_ICS_URL', ''), help='HTTPS ICS source (overrides --ics)')
    parser.add_argument('--date', help='Override today for testing, YYYY-MM-DD')
    parser.add_argument('--dry-run', action='store_true', help='Preview without sending to Discord')
    args = parser.parse_args()

    today = dt.date.fromisoformat(args.date) if args.date else dt.date.today()
    year, month = next_month(today)
    events = parse_ics(load_ics(args.ics, args.url))
    selected = select_events(events, year, month)
    if not events:
        raise SystemExit('[error] No supported country-tagged all-day events in ICS')
    # Fail closed: an outdated calendar must not produce a misleading empty month notice.
    if not any(e['start'].year <= year <= e['end'].year for e in events):
        raise SystemExit(f'[error] ICS contains no events spanning target year {year}; update the file')
    message = render_message(selected, year, month, today)
    print(f'[run] source={args.url or args.ics}, events={len(events)}, selected={len(selected)}, target={year}-{month:02d}')
    print(message)
    if args.dry_run:
        print('[dry-run] No Discord message sent')
    else:
        send_discord(message, os.getenv('DISCORD_WEBHOOK', ''))
        print('[done] Discord notice sent')


if __name__ == '__main__':
    main()
