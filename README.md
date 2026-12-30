# Scout Rate Bot

Real-time Telegram marketplace deal scanner built with Python and Pyrofork. Monitors configured groups, filters out buyer requests and casual chatter, extracts exact item prices, and presents sorted seller offers through a fast inline UI.

## Features
- **Smart Offer Filtering** — Separates genuine seller listings from buyer requests and banter.
- **Price-First Ranking** — Sorts priced offers low-to-high and places DM-for-price listings below.
- **Fast Inline Navigation** — Persistent HTTP keep-alive Bot API calls with concurrent callback acknowledgements.
- **Rich Formatting** — Native blockquote, pre, and custom emoji rendering.
- **Multi-Session Scanning** — Userbot session pool with configurable lookback windows and in-memory caching.

## Setup
1. Create a virtual environment and install dependencies:
   `python3 -m venv venv && source venv/bin/activate && pip install -r requirements.txt`
2. Copy `.env.example` to `.env` and fill in your credentials.
3. Run locally with `python3 deal_finder_bot.py` or deploy using `deploy/dealfinder.service.example`.

## Commands
- `/start` — Open Scout Rate home screen
- `/about` — View bot highlights
- `/help` — Search tips and guide
- `/status` — Check active sessions & indexed groups (Admin)
- `/sync` — Re-sync target groups across sessions (Admin)
