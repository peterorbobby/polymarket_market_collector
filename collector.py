#!/usr/bin/env python3
from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import signal
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

import httpx
from dotenv import load_dotenv


DEFAULT_CONFIG_PATH = "config.json"
DEFAULT_INTERVAL_SECONDS = 300
DEFAULT_DATA_DIR = "data"
DEFAULT_GAMMA_BASE_URL = "https://gamma-api.polymarket.com"
DEFAULT_CLOB_BASE_URL = "https://clob.polymarket.com"
DEFAULT_TIMEOUT_SECONDS = 20.0
DEFAULT_RETENTION_DAYS = 7


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_iso(dt: datetime | None = None) -> str:
    return (dt or utc_now()).astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def utc_day(dt: datetime | None = None) -> str:
    return (dt or utc_now()).astimezone(timezone.utc).strftime("%Y-%m-%d")


def coerce_bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


def coerce_list(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, tuple):
        return list(value)
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            return []
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, list):
                return parsed
        except json.JSONDecodeError:
            pass
        return [raw]
    return [value]


def coerce_float_list(value: Any) -> list[float]:
    out: list[float] = []
    for item in coerce_list(value):
        try:
            out.append(float(item))
        except (TypeError, ValueError):
            continue
    return out


def coerce_str_list(value: Any) -> list[str]:
    return [str(item).strip() for item in coerce_list(value) if str(item or "").strip()]


def parse_dt(value: Any) -> str | None:
    if not value:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    except ValueError:
        return text


def safe_name(value: str) -> str:
    text = "".join(ch if ch.isalnum() or ch in {"-", "_"} else "_" for ch in str(value).strip().lower())
    return "_".join(part for part in text.split("_") if part) or "subject"


def append_jsonl(path: Path, rows: Iterable[dict[str, Any]]) -> int:
    materialized = list(rows)
    if not materialized:
        return 0
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        for row in materialized:
            f.write(json.dumps(row, separators=(",", ":"), sort_keys=True) + "\n")
    return len(materialized)


def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    tmp.replace(path)


def order_book_side(order_book: Any, side: str) -> list[Any]:
    if isinstance(order_book, dict):
        data = order_book.get("data")
        if isinstance(data, dict) and side in data:
            return data.get(side) or []
        return order_book.get(side) or []
    return getattr(order_book, side, []) or []


def order_book_level_value(level: Any, field: str) -> Any:
    if isinstance(level, dict):
        return level.get(field)
    return getattr(level, field)


def extract_order_book_levels(order_book: Any) -> dict[str, Any]:
    asks = sorted(
        [
            [float(order_book_level_value(level, "price")), float(order_book_level_value(level, "size"))]
            for level in order_book_side(order_book, "asks")
        ],
        key=lambda level: level[0],
    )
    bids = sorted(
        [
            [float(order_book_level_value(level, "price")), float(order_book_level_value(level, "size"))]
            for level in order_book_side(order_book, "bids")
        ],
        key=lambda level: level[0],
        reverse=True,
    )
    return {"asks": asks, "bids": bids, "clob_timestamp": order_book.get("timestamp"), "received_at": utc_iso()}


@dataclass
class SubjectConfig:
    name: str
    query: str
    active: bool = True
    interval_seconds: int = DEFAULT_INTERVAL_SECONDS
    search_mode: str = "public_search"
    gamma_params: tuple[tuple[str, str], ...] = ()
    max_pages: int = 1
    include_terms: tuple[str, ...] = ()
    exclude_terms: tuple[str, ...] = ()
    require_tag_slugs: tuple[str, ...] = ()
    title_include_regex: str = ""
    title_exclude_regex: str = ""
    limit_per_type: int = 20
    collect_outcomes: tuple[str, ...] = ("yes",)
    group_by: str = ""
    event_slug_regex: str = ""
    market_filters: dict[str, str] | None = None
    future_only: bool = False
    discovery_tags: tuple[str, ...] = ()

    @classmethod
    def from_dict(cls, data: dict[str, Any], default_interval: int = DEFAULT_INTERVAL_SECONDS) -> "SubjectConfig":
        name = safe_name(str(data.get("name") or data.get("query") or "subject"))
        query = str(data.get("query") or "").strip()
        if not query:
            raise ValueError(f"subject {name!r} is missing query")
        outcomes = tuple(str(x).strip().lower() for x in coerce_str_list(data.get("collect_outcomes") or ["yes"]))
        return cls(
            name=name,
            query=query,
            active=coerce_bool(data.get("active"), True),
            interval_seconds=max(1, int(data.get("interval_seconds") or default_interval)),
            search_mode=str(data.get("search_mode") or "public_search").strip().lower(),
            gamma_params=tuple(
                (str(k), str(v))
                for k, v in dict(data.get("gamma_params") or {}).items()
                if v is not None
            ),
            max_pages=max(1, int(data.get("max_pages") or 1)),
            include_terms=tuple(x.lower() for x in coerce_str_list(data.get("include_terms"))),
            exclude_terms=tuple(x.lower() for x in coerce_str_list(data.get("exclude_terms"))),
            require_tag_slugs=tuple(x.lower() for x in coerce_str_list(data.get("require_tag_slugs"))),
            title_include_regex=str(data.get("title_include_regex") or ""),
            title_exclude_regex=str(data.get("title_exclude_regex") or ""),
            limit_per_type=max(1, int(data.get("limit_per_type") or 20)),
            collect_outcomes=outcomes or ("yes",),
            group_by=str(data.get("group_by") or "").strip().lower(),
            event_slug_regex=str(data.get("event_slug_regex") or ""),
            market_filters=dict(data.get("market_filters") or {}),
            future_only=bool(data.get("future_only")),
            discovery_tags=tuple(coerce_str_list(data.get("discovery_tags"))),
        )

    def matches_event(self, event: dict[str, Any]) -> bool:
        haystack = f"{event.get('title') or ''} {event.get('slug') or ''} {event.get('ticker') or ''}".lower()
        title = str(event.get("title") or "")
        tag_slugs = {
            str(tag.get("slug") or "").strip().lower()
            for tag in list(event.get("tags") or [])
            if isinstance(tag, dict)
        }
        if self.event_slug_regex and not re.search(self.event_slug_regex, str(event.get("slug") or ""), re.I):
            return False
        if self.include_terms and not all(term in haystack for term in self.include_terms):
            return False
        if self.exclude_terms and any(term in haystack for term in self.exclude_terms):
            return False
        if self.require_tag_slugs and not all(tag in tag_slugs for tag in self.require_tag_slugs):
            return False
        if self.title_include_regex and not re.search(self.title_include_regex, title, flags=re.IGNORECASE):
            return False
        if self.title_exclude_regex and re.search(self.title_exclude_regex, title, flags=re.IGNORECASE):
            return False
        if self.active:
            if event.get("closed") is True:
                return False
            if event.get("active") is False:
                return False
        return True


class PolymarketCollector:
    def __init__(self, config: dict[str, Any], *, data_dir_override: str | None = None):
        self.gamma_base_url = str(config.get("gamma_base_url") or DEFAULT_GAMMA_BASE_URL).rstrip("/")
        self.clob_base_url = str(config.get("clob_base_url") or DEFAULT_CLOB_BASE_URL).rstrip("/")
        self.interval_seconds = int(config.get("interval_seconds") or DEFAULT_INTERVAL_SECONDS)
        timeout_seconds = float(config.get("request_timeout_seconds") or DEFAULT_TIMEOUT_SECONDS)
        self.timeout = httpx.Timeout(timeout_seconds)
        self.max_concurrent_orderbook_requests = max(1, int(config.get("max_concurrent_orderbook_requests") or 8))
        self.book_request_slots = asyncio.Semaphore(self.max_concurrent_orderbook_requests)
        self.orderbook_batch_size = max(1, int(config.get("orderbook_batch_size") or 200))
        self.skip_untradable_orderbooks = coerce_bool(config.get("skip_untradable_orderbooks"), True)
        self.data_dir = Path(data_dir_override or os.environ.get("POLY_COLLECTOR_DATA_DIR") or config.get("data_dir") or DEFAULT_DATA_DIR)
        self.discovery_interval = max(1, int(config.get("discovery_interval_seconds", 120)))
        self.state_dir = Path(config.get("state_dir") or "state")
        self.retention_days = int(config.get("retention_days", DEFAULT_RETENTION_DAYS))
        if self.retention_days < 0:
            raise ValueError("retention_days must be zero or greater")
        self.subjects = [SubjectConfig.from_dict(item, self.interval_seconds) for item in list(config.get("subjects") or [])]
        if not self.subjects:
            raise ValueError("config must contain at least one subject")

    def client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(timeout=self.timeout, trust_env=False)

    async def public_search_events(self, client: httpx.AsyncClient, subject: SubjectConfig) -> list[dict[str, Any]]:
        params: list[tuple[str, str]] = [
            ("q", subject.query),
            ("page", "1"),
            ("limit_per_type", str(subject.limit_per_type)),
            ("type", "events"),
            ("events_status", "active" if subject.active else "all"),
            ("presets", "EventsTitle"),
            ("presets", "Events"),
        ]
        resp = await client.get(f"{self.gamma_base_url}/public-search", params=params)
        resp.raise_for_status()
        data = resp.json()
        events = data.get("events", []) if isinstance(data, dict) else []
        return [event for event in events if isinstance(event, dict)]

    async def gamma_search_events(self, client: httpx.AsyncClient, subject: SubjectConfig) -> list[dict[str, Any]]:
        if not subject.discovery_tags:
            return await self.gamma_event_pages(client, subject, dict(subject.gamma_params))
        pages = await asyncio.gather(*(
            self.gamma_event_pages(client, subject, {**dict(subject.gamma_params), "tag_slug": tag})
            for tag in subject.discovery_tags
        ))
        return [event for results in pages for event in results]

    async def gamma_event_pages(self, client, subject, base_params):
        if not base_params and subject.query:
            base_params["query"] = subject.query
        if subject.active:
            base_params.setdefault("active", "true")
            base_params.setdefault("closed", "false")
        if subject.future_only:
            base_params.setdefault("end_date_min", utc_iso(utc_now() - timedelta(days=1)))
        limit = int(base_params.get("limit") or subject.limit_per_type)
        base_params["limit"] = str(limit)

        events: list[dict[str, Any]] = []
        keyset = subject.search_mode == "gamma_keyset"
        cursor = None
        for page in range(subject.max_pages):
            params = dict(base_params)
            if keyset:
                if cursor:
                    params["after_cursor"] = cursor
            else:
                params["offset"] = str(page * limit)
            endpoint = "/events/keyset" if keyset else "/events"
            resp = await client.get(f"{self.gamma_base_url}{endpoint}", params=params)
            resp.raise_for_status()
            data = resp.json()
            page_events = data["events"] if keyset else ([data] if isinstance(data, dict) and not data.get("error") else data)
            if not isinstance(page_events, list):
                raise ValueError("unexpected Gamma event response")
            events.extend(event for event in page_events if isinstance(event, dict))
            if keyset:
                cursor = data.get("next_cursor")
                if not cursor:
                    break
            elif len(page_events) < limit:
                break
        else:
            if keyset and cursor:
                raise RuntimeError(f"{subject.name}: discovery pagination cap reached")
        return events

    async def scan_subject_events(self, client: httpx.AsyncClient, subject: SubjectConfig) -> list[dict[str, Any]]:
        events: list[dict[str, Any]] = []
        if subject.search_mode in {"public_search", "public-search", "search"}:
            try:
                events = await self.public_search_events(client, subject)
            except Exception as e:
                print(f"[warn] {subject.name}: public-search failed: {e}", flush=True)
        if not events:
            try:
                events = await self.gamma_search_events(client, subject)
            except Exception as e:
                print(f"[warn] {subject.name}: gamma /events fallback failed: {e}", flush=True)
                raise
        deduped: dict[str, dict[str, Any]] = {}
        for event in events:
            slug = str(event.get("slug") or event.get("ticker") or event.get("id") or "").strip()
            if not slug or not subject.matches_event(event):
                continue
            deduped[slug] = event
        return list(deduped.values())

    def normalize_market(self, market: dict[str, Any]) -> dict[str, Any]:
        token_ids = coerce_str_list(market.get("clobTokenIds"))
        prices = coerce_float_list(market.get("outcomePrices"))
        return {
            "id": str(market.get("id") or ""),
            "question": market.get("question") or market.get("title") or "",
            "slug": market.get("slug") or "",
            "group_item_title": market.get("groupItemTitle") or "",
            "outcomes": coerce_str_list(market.get("outcomes")),
            "outcome_prices": prices,
            "clob_token_ids": token_ids,
            "active": coerce_bool(market.get("active"), True),
            "closed": coerce_bool(market.get("closed"), False),
            "resolved": coerce_bool(market.get("resolved"), False),
            "accepting_orders": coerce_bool(market.get("acceptingOrders"), True),
            "enable_order_book": coerce_bool(market.get("enableOrderBook"), True),
            "archived": coerce_bool(market.get("archived"), False),
            "condition_id": market.get("conditionId") or "",
            "game_start_time": parse_dt(market.get("gameStartTime")),
            "end_date": parse_dt(market.get("endDate")),
            "sports_market_type": market.get("sportsMarketType"),
            "description": market.get("description"),
            "fee_rate": (market.get("feeSchedule") or {}).get("rate"),
        }

    def normalize_event(self, subject: SubjectConfig, event: dict[str, Any]) -> dict[str, Any]:
        markets = [
            self.normalize_market(market)
            for market in list(event.get("markets") or [])
            if isinstance(market, dict) and all(
                re.search(pattern, str(market.get(field) or ""), re.I)
                for field, pattern in (subject.market_filters or {}).items()
            )
        ]
        return {
            "subject": subject.name,
            "id": str(event.get("id") or ""),
            "ticker": event.get("ticker") or "",
            "slug": event.get("slug") or event.get("ticker") or "",
            "title": event.get("title") or "",
            "description": event.get("description") or "",
            "resolution_source": event.get("resolutionSource") or "",
            "start_date": parse_dt(event.get("startDate")),
            "end_date": parse_dt(event.get("endDate")),
            "active": coerce_bool(event.get("active"), True),
            "closed": coerce_bool(event.get("closed"), False),
            "markets": markets,
        }

    def selected_tokens(self, subject: SubjectConfig, market: dict[str, Any]) -> list[tuple[str, str]]:
        token_ids = list(market.get("clob_token_ids") or [])
        if not token_ids:
            return []
        modes = set(subject.collect_outcomes)
        if "all" in modes:
            return [(f"outcome_{idx}", token_id) for idx, token_id in enumerate(token_ids)]
        selected: list[tuple[str, str]] = []
        if "yes" in modes and len(token_ids) >= 1:
            selected.append(("yes", token_ids[0]))
        if "no" in modes and len(token_ids) >= 2:
            selected.append(("no", token_ids[1]))
        return selected

    def orderbook_skip_reason(self, market: dict[str, Any]) -> str:
        if not self.skip_untradable_orderbooks:
            return ""
        if market.get("closed"):
            return "market_closed"
        if market.get("resolved"):
            return "market_resolved"
        if market.get("archived"):
            return "market_archived"
        if market.get("accepting_orders") is False:
            return "not_accepting_orders"
        if market.get("enable_order_book") is False:
            return "orderbook_disabled"
        return ""

    async def fetch_orderbook(self, client: httpx.AsyncClient, token_id: str) -> tuple[dict[str, Any] | None, str]:
        try:
            async with self.book_request_slots:
                resp = await client.get(f"{self.clob_base_url}/book", params={"token_id": token_id})
            if resp.status_code == 404:
                return None, ""
            resp.raise_for_status()
            return extract_order_book_levels(resp.json()), ""
        except Exception as e:
            return None, str(e)

    async def fetch_orderbooks_batch(
        self,
        client: httpx.AsyncClient,
        token_ids: list[str],
    ) -> dict[str, tuple[dict[str, Any] | None, str]]:
        if not token_ids:
            return {}
        try:
            payload = [{"token_id": token_id} for token_id in token_ids]
            async with self.book_request_slots:
                resp = await client.post(f"{self.clob_base_url}/books", json=payload)
            resp.raise_for_status()
            data = resp.json()
            if not isinstance(data, list):
                raise ValueError(f"unexpected /books response: {data!r}")
            out: dict[str, tuple[dict[str, Any] | None, str]] = {}
            for item in data:
                if not isinstance(item, dict):
                    continue
                token_id = str(item.get("asset_id") or item.get("token_id") or item.get("asset") or "")
                if not token_id:
                    continue
                out[token_id] = (extract_order_book_levels(item), "")
            missing = [token_id for token_id in token_ids if token_id not in out]
            if missing:
                semaphore = asyncio.Semaphore(self.max_concurrent_orderbook_requests)

                async def fetch_missing(token_id: str) -> tuple[str, tuple[dict[str, Any] | None, str]]:
                    async with semaphore:
                        return token_id, await self.fetch_orderbook(client, token_id)

                out.update(dict(await asyncio.gather(*(fetch_missing(token_id) for token_id in missing))))
            return out
        except Exception as e:
            print(f"[warn] batch /books failed for {len(token_ids)} tokens: {e}; falling back to /book", flush=True)
            semaphore = asyncio.Semaphore(self.max_concurrent_orderbook_requests)

            async def fetch_one(token_id: str) -> tuple[str, tuple[dict[str, Any] | None, str]]:
                async with semaphore:
                    return token_id, await self.fetch_orderbook(client, token_id)

            pairs = await asyncio.gather(*(fetch_one(token_id) for token_id in token_ids))
            return dict(pairs)

    async def fetch_orderbooks_for_jobs(
        self,
        client: httpx.AsyncClient,
        jobs: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        pending: list[dict[str, Any]] = []
        for job in jobs:
            if job.get("skip_reason"):
                rows.append(
                    {
                        "captured_at": utc_iso(),
                        **job,
                        "order_book": None,
                        "source": "market_not_orderbook_eligible",
                        "error": "",
                    }
                )
            else:
                pending.append(job)

        for start in range(0, len(pending), self.orderbook_batch_size):
            chunk = pending[start : start + self.orderbook_batch_size]
            token_ids = [str(job["token_id"]) for job in chunk]
            batch_result = await self.fetch_orderbooks_batch(client, token_ids)
            for job in chunk:
                book, error = batch_result.get(str(job["token_id"]), (None, "missing_from_batch_response"))
                rows.append(
                    {
                        "captured_at": utc_iso(),
                        **job,
                        "order_book": book,
                        "source": "clob_public_books" if book is not None else ("clob_no_orderbook" if not error else "clob_fetch_error"),
                        "error": error,
                    }
                )
        return rows

    def event_folder_name(self, subject: SubjectConfig, event: dict[str, Any]) -> str:
        title = str(event.get("title") or "")
        slug = str(event.get("slug") or "")
        if subject.group_by == "city_from_temperature_title":
            match = re.search(r"\b(?:highest|lowest)\s+temperature\s+in\s+(.+?)\s+on\s+", title, flags=re.IGNORECASE)
            if match:
                return safe_name(match.group(1))
            match = re.search(r"^(?:highest|lowest)-temperature-in-(.+?)-on-", slug)
            if match:
                return safe_name(match.group(1))
            return "unknown_city"
        if subject.group_by == "persona_from_tweets_slug":
            match = re.search(r"^(.+?)-of-(?:tweets|truth-social-posts|posts)-", slug, flags=re.IGNORECASE)
            if match:
                return safe_name(match.group(1))
            match = re.search(r"^(.+?)\s+#\s+(?:tweets|posts|truth social posts)\b", title, flags=re.IGNORECASE)
            if match:
                return safe_name(match.group(1))
            return "unknown_person"
        if subject.group_by == "event_slug":
            return safe_name(slug or title)
        if subject.group_by == "asset_from_hit_title":
            match = re.search(r"\(([^)]+)\)", title)
            if match:
                return safe_name(match.group(1))
            match = re.search(r"(?:what\s+(?:price|level)?\s*will|will)\s+(.+?)\s+hit", title, flags=re.IGNORECASE)
            if match:
                return safe_name(match.group(1))
            return safe_name(slug or title)
        if subject.group_by == "asset_from_above_or_hit_title":
            match = re.search(r"\(([^)]+)\)", title)
            if match:
                return safe_name(match.group(1))
            match = re.search(r"^(?:what\s+(?:price|level)?\s*will|will)\s+(.+?)\s+hit", title, flags=re.IGNORECASE)
            if match:
                return safe_name(match.group(1))
            match = re.search(r"^(.+?)\s+(?:closes\s+)?above\b", title, flags=re.IGNORECASE)
            if match:
                return safe_name(match.group(1))
            return safe_name(slug or title)
        if subject.group_by == "crypto_asset_from_title":
            patterns = [
                r"^what\s+price\s+will\s+(.+?)\s+hit\b",
                r"^what\s+will\s+the\s+(.+?)\s+implied\b",
                r"^will\s+(.+?)\s+hit\b",
                r"^(.+?)\s+above\b",
                r"^(.+?)\s+price\s+on\b",
                r"^(.+?)\s+up\s+or\s+down\b",
                r"^(.+?)\s+etf\s+flows\b",
            ]
            for pattern in patterns:
                match = re.search(pattern, title, flags=re.IGNORECASE)
                if match:
                    name = safe_name(match.group(1))
                    return "hyperliquid" if name == "hype" else name
            fallback = safe_name(slug.split("-")[0] if slug else title)
            return "hyperliquid" if fallback == "hype" else fallback
        if subject.group_by == "forex_pair_from_title":
            match = re.search(r"\b([A-Z]{3}/[A-Z]{3})\b", title)
            if match:
                return safe_name(match.group(1))
            match = re.search(r"\b([A-Z]{6})\b", title)
            if match:
                return safe_name(match.group(1))
            return safe_name(slug or title)
        return ""

    def subject_output_dir(self, subject: SubjectConfig, folder_name: str) -> Path:
        root = self.data_dir / subject.name
        return root / folder_name if folder_name else root

    def market_rows(self, captured_at: str, event: dict[str, Any]) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        base = {k: event.get(k) for k in ("subject", "id", "ticker", "slug", "title", "start_date", "end_date", "active", "closed")}
        for market in event.get("markets") or []:
            rows.append(
                {
                    "captured_at": captured_at,
                    "event": base,
                    "market": market,
                }
            )
        return rows

    async def discover_subject(self, client: httpx.AsyncClient, subject: SubjectConfig) -> dict[str, Any]:
        captured_at = utc_iso()
        raw_events = await self.scan_subject_events(client, subject)
        events = []
        for raw in raw_events:
            event = self.normalize_event(subject, raw)
            if subject.future_only:
                event["markets"] = [
                    market for market in event["markets"]
                    if not (deadline := market["game_start_time"] or market["end_date"] or event["end_date"])
                    or deadline > captured_at
                ]
            if event["markets"]:
                events.append(event)
        day = utc_day()
        grouped_events: dict[str, list[dict[str, Any]]] = {}
        for event in events:
            grouped_events.setdefault(self.event_folder_name(subject, event), []).append(event)

        market_row_count = 0
        for folder_name, folder_events in grouped_events.items():
            subject_dir = self.subject_output_dir(subject, folder_name)
            market_row_count += append_jsonl(
                subject_dir / "markets" / f"{day}.jsonl",
                [row for event in folder_events for row in self.market_rows(captured_at, event)],
            )
            write_json(
                subject_dir / "latest_markets.json",
                {
                    "captured_at": captured_at,
                    "subject": subject.name,
                    "folder": folder_name,
                    "events": folder_events,
                },
            )

        orderbook_jobs_by_folder: dict[str, list[dict[str, Any]]] = {}
        for folder_name, folder_events in grouped_events.items():
            orderbook_jobs_by_folder.setdefault(folder_name, [])
            for event in folder_events:
                event_ref = {
                    "subject": subject.name,
                    "folder": folder_name,
                    "event_id": event.get("id"),
                    "event_slug": event.get("slug"),
                    "event_title": event.get("title"),
                    "event_start_date": event.get("start_date"),
                    "event_end_date": event.get("end_date"),
                }
                for market in event.get("markets") or []:
                    skip_reason = self.orderbook_skip_reason(market)
                    for outcome_name, token_id in self.selected_tokens(subject, market):
                        index = market["clob_token_ids"].index(token_id)
                        labels = market["outcomes"]
                        prices = market["outcome_prices"]
                        orderbook_jobs_by_folder[folder_name].append(
                            {
                                **event_ref,
                                "market_id": market.get("id"),
                                "market_slug": market.get("slug"),
                                "bucket_label": market.get("group_item_title"),
                                "question": market.get("question"),
                                "outcome": outcome_name,
                                "token_id": token_id,
                                "outcome_name": labels[index] if index < len(labels) else None,
                                "condition_id": market["condition_id"],
                                "game_start_time": market["game_start_time"],
                                "market_end_date": market["end_date"],
                                "gamma_price": prices[index] if index < len(prices) else None,
                                "skip_reason": skip_reason,
                            }
                        )

        return {
            "events": len(events), "folders": len(grouped_events), "markets": market_row_count,
            "jobs": orderbook_jobs_by_folder, "discovered_at": captured_at,
        }

    async def collect_subject(self, client: httpx.AsyncClient, subject: SubjectConfig) -> dict[str, Any]:
        catalog = await self.discover_subject(client, subject)
        return await self.sample_subject(client, subject, catalog, time.time())

    async def sample_subject(self, client, subject, catalog, scheduled):
        started = utc_iso()
        planned = datetime.fromtimestamp(scheduled, timezone.utc)
        scheduled_at = utc_iso(planned)
        day = utc_day(planned)
        orderbook_jobs_by_folder = catalog["jobs"]
        orderbook_row_count = 0
        orderbook_error_count = 0
        orderbook_skip_count = 0
        missed = 0
        for folder_name, orderbook_jobs in orderbook_jobs_by_folder.items():
            subject_dir = self.subject_output_dir(subject, folder_name)
            if subject.future_only:
                orderbook_jobs = [
                    job for job in orderbook_jobs
                    if not (deadline := job["game_start_time"] or job["market_end_date"] or job["event_end_date"])
                    or deadline > started
                ]
            orderbook_rows = await self.fetch_orderbooks_for_jobs(client, orderbook_jobs)
            for row in orderbook_rows:
                book = row["order_book"] or {}
                row.update(scheduled_at=scheduled_at, clob_timestamp=book.get("clob_timestamp"),
                           collected_at=book.get("received_at") or row["captured_at"],
                           missed=not book and not row.get("skip_reason"))
            orderbook_row_count += append_jsonl(subject_dir / "orderbooks" / f"{day}.jsonl", orderbook_rows)
            orderbook_error_count += sum(1 for row in orderbook_rows if row.get("error"))
            missed += sum(bool(row["missed"]) for row in orderbook_rows)
            orderbook_skip_count += sum(1 for row in orderbook_rows if row.get("skip_reason"))
        return {
            "subject": subject.name,
            "captured_at": started,
            "scheduled_at": scheduled_at,
            "discovered_at": catalog["discovered_at"],
            **{key: catalog[key] for key in ("events", "folders", "markets")},
            "orderbooks": orderbook_row_count,
            "orderbook_errors": orderbook_error_count,
            "orderbook_skips": orderbook_skip_count,
            "missed_tokens": missed,
        }

    def cleanup_old_data(self) -> None:
        if self.retention_days == 0:
            return
        try:
            now_dt = utc_now()
            current_date = now_dt.date()
            deleted_count = 0
            print(f"[cleanup] Starting data cleanup in {self.data_dir}...", flush=True)

            # Search for all jsonl files in the data directory
            for path in self.data_dir.rglob("*.jsonl"):
                if not path.is_file():
                    continue
                # Check if file name matches YYYY-MM-DD.jsonl
                match = re.match(r"^(\d{4})-(\d{2})-(\d{2})\.jsonl$", path.name)
                if not match:
                    continue

                try:
                    file_date = datetime(int(match.group(1)), int(match.group(2)), int(match.group(3)), tzinfo=timezone.utc).date()
                    age_days = (current_date - file_date).days
                    if age_days > self.retention_days:
                        path.unlink()
                        deleted_count += 1
                        print(f"[cleanup] Deleted old data file: {path.relative_to(self.data_dir)} ({age_days} days old)", flush=True)
                except Exception as e:
                    print(f"[warn] Failed to process or delete {path}: {e}", flush=True)

            # Bottom-up clean up of empty directories
            for dirpath, dirnames, filenames in os.walk(self.data_dir, topdown=False):
                if Path(dirpath) == self.data_dir:
                    continue
                try:
                    p = Path(dirpath)
                    if p.is_dir() and not any(p.iterdir()):
                        p.rmdir()
                        print(f"[cleanup] Removed empty directory: {p.relative_to(self.data_dir)}", flush=True)
                except Exception:
                    pass

            if deleted_count > 0:
                print(f"[cleanup] Finished cleanup. Deleted {deleted_count} file(s).", flush=True)
            else:
                print("[cleanup] Finished cleanup. No files deleted.", flush=True)
        except Exception as e:
            print(f"[error] Data cleanup failed: {e}", file=sys.stderr, flush=True)

    async def run_once(self, selected_subjects: set[str] | None = None) -> list[dict[str, Any]]:
        started_at = utc_iso()
        subjects = [subject for subject in self.subjects if not selected_subjects or subject.name in selected_subjects]
        if not subjects:
            raise ValueError(f"no configured subjects match: {sorted(selected_subjects or [])}")
        async with self.client() as client:
            summaries = []
            for subject in subjects:
                print(f"[scan] {subject.name}: {subject.query}", flush=True)
                summaries.append(await self.collect_subject(client, subject))
                summary = summaries[-1]
                print(
                    f"[done] {subject.name}: events={summary['events']} folders={summary['folders']} "
                    f"markets={summary['markets']} "
                    f"orderbooks={summary['orderbooks']} skips={summary['orderbook_skips']} "
                    f"errors={summary['orderbook_errors']}",
                    flush=True,
                )
        self.cleanup_old_data()
        state = {"started_at": started_at, "finished_at": utc_iso(), "summaries": summaries}
        write_json(self.state_dir / "run_state.json", state)
        return summaries

    async def run_forever(self, selected_subjects: set[str] | None = None) -> None:
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop.set)
            except NotImplementedError:
                pass
        subjects = [subject for subject in self.subjects if not selected_subjects or subject.name in selected_subjects]
        if not subjects:
            raise ValueError(f"no configured subjects match: {sorted(selected_subjects or [])}")
        catalogs = {}

        def audit(subject, scheduled, **fields):
            planned = datetime.fromtimestamp(scheduled, timezone.utc)
            row = {"subject": subject.name, "scheduled_at": utc_iso(planned),
                   "recorded_at": utc_iso(), **fields}
            append_jsonl(self.state_dir / "sampling" / f"{utc_day(planned)}.jsonl", [row])
            print(json.dumps(row), flush=True)

        async def discover(client, subject):
            while True:
                try:
                    catalogs[subject.name] = await self.discover_subject(client, subject)
                except Exception as exc:
                    print(f"[error] discovery {subject.name}: {exc}", file=sys.stderr, flush=True)
                await asyncio.sleep(self.discovery_interval)

        async def sample(client, subject):
            interval = subject.interval_seconds
            scheduled = (int(time.time()) // interval + 1) * interval
            while True:
                await asyncio.sleep(max(0, scheduled - time.time()))
                catalog = catalogs.get(subject.name)
                if time.time() >= scheduled + interval:
                    audit(subject, scheduled, status="missed", reason="sampler_overrun")
                elif catalog is None:
                    audit(subject, scheduled, status="missed", reason="catalog_unavailable")
                elif not catalog["markets"]:
                    audit(subject, scheduled, status="no_markets", discovered_at=catalog["discovered_at"])
                else:
                    try:
                        summary = await self.sample_subject(client, subject, catalog, scheduled)
                        audit(subject, scheduled, status="partial" if summary["missed_tokens"] else "complete",
                              **{key: value for key, value in summary.items() if key not in {"subject", "scheduled_at"}})
                    except asyncio.CancelledError:
                        audit(subject, scheduled, status="missed", reason="shutdown_during_sample")
                        raise
                    except Exception as exc:
                        audit(subject, scheduled, status="missed", reason=str(exc))
                scheduled += interval

        async def cleanup_daily():
            while True:
                self.cleanup_old_data()
                now = utc_now()
                next_cleanup = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
                await asyncio.sleep((next_cleanup - now).total_seconds())

        async with self.client() as discovery_client, self.client() as book_client:
            tasks = [asyncio.create_task(worker(client, subject))
                     for subject in subjects
                     for worker, client in ((discover, discovery_client), (sample, book_client))]
            if self.retention_days:
                tasks.append(asyncio.create_task(cleanup_daily()))
            try:
                await stop.wait()
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)


def load_config(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(f"config file not found: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Read-only Polymarket market/orderbook collector")
    parser.add_argument("--config", default=DEFAULT_CONFIG_PATH, help="Path to collector config JSON")
    parser.add_argument("--data-dir", default=None, help="Override output data directory")
    parser.add_argument("--subject", action="append", default=[], help="Run only this configured subject name; repeatable")
    parser.add_argument("--once", action="store_true", help="Run one collection cycle and exit")
    return parser.parse_args(argv)


async def async_main(argv: list[str] | None = None) -> None:
    load_dotenv()
    args = parse_args(argv)
    config = load_config(Path(args.config))
    collector = PolymarketCollector(config, data_dir_override=args.data_dir)
    selected_subjects = {safe_name(name) for name in args.subject} if args.subject else None
    if args.once:
        await collector.run_once(selected_subjects=selected_subjects)
    else:
        await collector.run_forever(selected_subjects=selected_subjects)


def main() -> None:
    asyncio.run(async_main())


if __name__ == "__main__":
    main()
