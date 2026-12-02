# Polymarket Market Collector

Collects public market metadata from Polymarket Gamma and order-book snapshots
from the CLOB API. The collector writes JSONL files by UTC date and requires no
API keys or wallet credentials.

## Quick start

Use Python 3.12 and network access to the public Gamma and CLOB endpoints.

```bash
git clone https://github.com/peterorbobby/polymarket_market_collector.git
cd polymarket_market_collector
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python collector.py --config config.research.json --subject crypto_noon --once
```

Remove `--once` to run continuously and remove `--subject crypto_noon` to run
the full profile. Repeat `--subject NAME` to select multiple subjects.

## Configuration

| File | Purpose |
| --- | --- |
| `config.research.json` | Research profile used by the Tokyo service |
| `config.json` | Default profile with broader market coverage and its own sampling intervals |
| `config.example.json` | Starting point for a custom profile |

The research profile refreshes its market catalog every 120 seconds and samples
BTC/ETH New York noon price, European big-five soccer moneyline and NBA moneyline
every 60 seconds. The other research subjects use 300-second intervals.
Continuous sampling follows UTC time slots. A failed discovery refresh leaves
the last successful catalog available to the sampler.

Use `interval_seconds` to override the sampling cadence for a subject.
`event_slug_regex` filters event slugs, and `market_filters` maps Gamma market
fields to regular expressions that all must match. Set `collect_outcomes` to
`["yes"]` for the first outcome token, `["yes", "no"]` for the first two,
or `["all"]` for every outcome token.

## Research output

```text
data/research/<subject>/[<group>]/
  latest_markets.json
  markets/YYYY-MM-DD.jsonl
  orderbooks/YYYY-MM-DD.jsonl
state/research/
  sampling/YYYY-MM-DD.jsonl
  run_state.json
```

The optional group separates subjects such as daily high temperatures by city.
`run_state.json` summarizes a one-shot run. Continuous sampling writes audit
rows for complete, partial, no-market and missed slots under `sampling/`.

Order-book rows contain market and outcome token IDs, normalized bids and asks,
scheduled and observed times, and the original CLOB timestamp when available.
Use the outcome token ID with the market or condition ID to join market metadata
to order books. A missed fetch and a returned book with an empty side are recorded
separately.

## Ubuntu systemd deployment

The research units in `deploy/` expect the checkout at
`/home/ubuntu/polymarket-market-collector-research` and run as `ubuntu`.
Clone into that directory and install the virtual environment there as shown
above. Adjust the service units before copying them if the user or path differs.

```bash
sudo install -m 0644 deploy/polymarket-collector-research.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now polymarket-collector-research.service
journalctl -u polymarket-collector-research.service -f
```

### Research data retention

Run the preview from the project root after the first collection has created the
data and sampling directories.

```bash
.venv/bin/python deploy/polymarket-research-retention.py --dry-run
sudo install -D -m 0644 deploy/polymarket-research-retention.py /usr/local/libexec/polymarket-research-retention.py
sudo install -m 0644 deploy/polymarket-research-retention.service deploy/polymarket-research-retention.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now polymarket-research-retention.timer
systemctl list-timers polymarket-research-retention.timer
```

The timer runs at 00:00 UTC (08:00 Beijing time) and deletes dated local market,
order-book and sampling files older than yesterday's UTC date. The preview lists
the dates, file counts and sizes selected for deletion. Run
`sudo systemctl start polymarket-research-retention.service` to apply the rule
immediately.

The research profile sets `retention_days` to `0` so the timer owns research
cleanup. For other profiles, the collector's built-in cleanup deletes dated
JSONL files whose UTC date is more than `retention_days` days old. The default
is seven and zero disables it. Continuous mode runs it on startup and daily.

The Tokyo deployment also uploads `data/research/` to Google Drive via a
separate rclone job. Keep rclone credentials and collected data outside Git.

For the default profile, the root-level `polymarket-collector.service` uses
`config.json` under `/home/ubuntu/polymarket_market_collector`.
