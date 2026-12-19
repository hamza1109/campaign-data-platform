"""Synthetic ad-platform data generator.

Creates API-style JSON files for four marketing platforms (Google Ads, Meta,
LinkedIn, Marketo). Each platform uses its own field names and formats, like
the real APIs do, so the pipeline has to harmonise them later.

A small share of rows is broken on purpose (bad UTM parameters, missing URLs,
impossible metrics, duplicates). Those are what the data quality stage
(DQX) has to catch.

All data is fake. Domains use example.com, which is reserved for examples.

Usage:
    uv run python data_generator/generate.py --days 30
"""

from __future__ import annotations

import argparse
import json
import random
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode

PLATFORMS = ["google_ads", "meta", "linkedin", "marketo"]

COUNTRIES = ["DE", "FR", "ES", "IT", "PL", "NL"]
PRODUCTS = ["BondPro", "ShinePlus", "FreshCare", "FixIt"]
OBJECTIVES = ["Awareness", "Leads", "Traffic", "Conversions"]

# Settings that differ per platform: UTM source/medium and channel name.
PLATFORM_SETTINGS = {
    "google_ads": {"utm_source": "google", "utm_medium": "cpc", "channel": "Search"},
    "meta": {"utm_source": "facebook", "utm_medium": "paid_social", "channel": "Social"},
    "linkedin": {"utm_source": "linkedin", "utm_medium": "paid_social", "channel": "Social"},
    "marketo": {"utm_source": "marketo", "utm_medium": "email", "channel": "Email"},
}

# Ways a URL can be broken. Each one mirrors a real tracking problem.
URL_ERRORS = [
    "missing_utm_source",  # utm_source parameter dropped
    "invalid_campaign",  # utm_campaign = "Invalid" (placeholder never replaced)
    "empty_url",  # no landing page at all
    "null_url",  # field missing / null
    "dirty_source",  # "Google " with capital letter and trailing space
    "no_https",  # http:// instead of https://
    "no_scheme",  # "www.example.com/..." without http(s)://
]

# Ways the numbers can be broken.
METRIC_ERRORS = [
    "clicks_gt_impressions",  # more clicks than impressions: impossible
    "negative_cost",  # cost below zero
    "null_clicks",  # clicks missing
]


@dataclass
class Campaign:
    platform: str
    campaign_id: str
    name: str
    country: str
    product: str
    base_impressions: int
    ctr: float  # click-through rate: clicks / impressions
    cpc: float  # cost per click in EUR


def make_campaigns(rng: random.Random, per_platform: int) -> list[Campaign]:
    """Create a fixed list of campaigns for every platform."""
    campaigns = []
    for platform in PLATFORMS:
        channel = PLATFORM_SETTINGS[platform]["channel"]
        for _ in range(per_platform):
            country = rng.choice(COUNTRIES)
            product = rng.choice(PRODUCTS)
            objective = rng.choice(OBJECTIVES)
            month = rng.choice(["202610", "202611", "202612"])
            # Naming convention: COUNTRY_PRODUCT_CHANNEL_OBJECTIVE_YYYYMM
            name = f"{country}_{product}_{channel}_{objective}_{month}"
            # A few campaigns break the naming convention (useful for the AI stage).
            if rng.random() < 0.15:
                name = rng.choice(
                    [
                        f"{product} {country} test campaign",
                        f"{name.lower()}_copy",
                        f"{country}-{product}-{objective}",
                    ]
                )
            campaigns.append(
                Campaign(
                    platform=platform,
                    campaign_id=str(rng.randint(10_000_000, 99_999_999)),
                    name=name,
                    country=country,
                    product=product,
                    base_impressions=rng.randint(500, 20_000),
                    ctr=rng.uniform(0.005, 0.06),
                    cpc=rng.uniform(0.3, 4.0),
                )
            )
    return campaigns


def build_url(rng: random.Random, campaign: Campaign, error: str | None) -> str | None:
    """Landing page URL with UTM parameters, sometimes broken on purpose."""
    settings = PLATFORM_SETTINGS[campaign.platform]
    params = {
        "utm_source": settings["utm_source"],
        "utm_medium": settings["utm_medium"],
        "utm_campaign": campaign.name.lower().replace(" ", "_"),
        "utm_content": f"ad_{rng.randint(1, 5)}",
    }
    base = f"https://www.example.com/{campaign.country.lower()}/{campaign.product.lower()}"

    if error == "null_url":
        return None
    if error == "empty_url":
        return ""
    if error == "missing_utm_source":
        params.pop("utm_source")
    if error == "invalid_campaign":
        params["utm_campaign"] = "Invalid"
    if error == "dirty_source":
        params["utm_source"] = settings["utm_source"].capitalize() + " "

    url = f"{base}?{urlencode(params)}"
    if error == "no_https":
        url = url.replace("https://", "http://", 1)
    if error == "no_scheme":
        url = url.replace("https://", "", 1)
    return url


def make_metrics(rng: random.Random, campaign: Campaign, day: date, error: str | None) -> dict:
    """Daily impressions, clicks and cost, sometimes broken on purpose."""
    weekend = day.weekday() >= 5
    impressions = int(campaign.base_impressions * rng.uniform(0.6, 1.4) * (0.7 if weekend else 1.0))
    clicks = int(impressions * campaign.ctr * rng.uniform(0.7, 1.3))
    cost = round(clicks * campaign.cpc * rng.uniform(0.8, 1.2), 2)

    if error == "clicks_gt_impressions":
        clicks = impressions + rng.randint(1, 50)
    if error == "negative_cost":
        cost = -cost if cost else -1.0
    if error == "null_clicks":
        clicks = None
    return {"impressions": impressions, "clicks": clicks, "cost": cost}


# --- One formatter per platform: same facts, different API shape ---------


def format_google_ads(c: Campaign, day: date, m: dict, url: str | None) -> dict:
    # Google Ads API: nested objects, camelCase, cost in micros (1 EUR = 1,000,000)
    # and large integers sent as strings.
    return {
        "campaign": {"id": c.campaign_id, "name": c.name, "status": "ENABLED"},
        "segments": {"date": day.isoformat()},
        "metrics": {
            "impressions": str(m["impressions"]),
            "clicks": None if m["clicks"] is None else str(m["clicks"]),
            "costMicros": str(int(m["cost"] * 1_000_000)),
        },
        "adGroupAd": {"ad": {"finalUrls": [] if url is None else [url]}},
    }


def format_meta(c: Campaign, day: date, m: dict, url: str | None) -> dict:
    # Meta Marketing API: flat snake_case, numbers returned as strings.
    return {
        "campaign_id": c.campaign_id,
        "campaign_name": c.name,
        "date_start": day.isoformat(),
        "date_stop": day.isoformat(),
        "impressions": str(m["impressions"]),
        "clicks": None if m["clicks"] is None else str(m["clicks"]),
        "spend": f"{m['cost']:.2f}",
        "website_url": url,
    }


def format_linkedin(c: Campaign, day: date, m: dict, url: str | None) -> dict:
    # LinkedIn Ads API: URNs as IDs and dates split into year/month/day.
    d = {"year": day.year, "month": day.month, "day": day.day}
    return {
        "pivotValues": [f"urn:li:sponsoredCampaign:{c.campaign_id}"],
        "campaignName": c.name,
        "dateRange": {"start": d, "end": d},
        "impressions": m["impressions"],
        "clicks": m["clicks"],
        "costInLocalCurrency": f"{m['cost']:.2f}",
        "landingPageUrl": url,
    }


def format_marketo(c: Campaign, day: date, m: dict, url: str | None) -> dict:
    # Marketo (email): programs instead of campaigns, emails sent instead of
    # impressions, timestamps instead of dates.
    return {
        "programId": int(c.campaign_id),
        "programName": c.name,
        "activityDate": f"{day.isoformat()}T00:00:00Z",
        "emailsSent": m["impressions"],
        "clicks": m["clicks"],
        "cost": m["cost"],
        "linkUrl": url,
    }


FORMATTERS = {
    "google_ads": format_google_ads,
    "meta": format_meta,
    "linkedin": format_linkedin,
    "marketo": format_marketo,
}


# Business anomalies: the numbers are *possible* (they pass the quality checks)
# but unusual. Only injected from this date on, so November stays a clean baseline.
ANOMALY_START = date(2026, 12, 1)
ANOMALY_RATE = 0.06


def apply_anomaly(metrics: dict, kind: str) -> dict:
    if kind == "spend_spike":  # e.g. a bidding mistake: same clicks, 5x the cost
        return {**metrics, "cost": round(metrics["cost"] * 5, 2)}
    # "traffic_drop": e.g. tracking broke, almost nothing is counted
    return {
        "impressions": int(metrics["impressions"] * 0.05),
        "clicks": int((metrics["clicks"] or 0) * 0.05),
        "cost": round(metrics["cost"] * 0.05, 2),
    }


def generate(start: date, days: int, output_dir: Path, seed: int, error_rate: float) -> dict:
    """Write one JSON file per platform per day. Returns row counts."""
    rng = random.Random(seed)  # same seed -> exactly the same data every time
    # Separate generator for anomalies, so adding them doesn't change the other data.
    anomaly_rng = random.Random(seed + 1)
    campaigns = make_campaigns(rng, per_platform=8)
    counts = {p: 0 for p in PLATFORMS}
    ground_truth = []  # which rows we made anomalous, to evaluate detection later

    for offset in range(days):
        day = start + timedelta(days=offset)
        for platform in PLATFORMS:
            records = []
            for c in (c for c in campaigns if c.platform == platform):
                # Decide whether this row gets a URL error and/or a metric error.
                url_error = rng.choice(URL_ERRORS) if rng.random() < error_rate else None
                metric_error = rng.choice(METRIC_ERRORS) if rng.random() < error_rate / 2 else None
                metrics = make_metrics(rng, c, day, metric_error)
                url = build_url(rng, c, url_error)

                roll, kind = anomaly_rng.random(), anomaly_rng.choice(["spend_spike", "traffic_drop"])
                if day >= ANOMALY_START and roll < ANOMALY_RATE and metric_error is None:
                    metrics = apply_anomaly(metrics, kind)
                    ground_truth.append(
                        {
                            "platform": platform,
                            "campaign_id": c.campaign_id,
                            "report_date": day.isoformat(),
                            "anomaly_type": kind,
                        }
                    )
                record = FORMATTERS[platform](c, day, metrics, url)
                records.append(record)
                # Occasionally the API sends the same row twice.
                if rng.random() < error_rate / 4:
                    records.append(record)

            envelope = {
                "platform": platform,
                "report_date": day.isoformat(),
                "extracted_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "record_count": len(records),
                "records": records,
            }
            path = output_dir / platform / f"{day.isoformat()}.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(envelope, indent=2))
            counts[platform] += len(records)

    # Ground truth as JSON Lines (one object per line), easy to load with Spark.
    truth_path = output_dir / "_ground_truth" / "anomalies.jsonl"
    truth_path.parent.mkdir(parents=True, exist_ok=True)
    truth_path.write_text("".join(json.dumps(row) + "\n" for row in ground_truth))
    counts["anomalies"] = len(ground_truth)
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic ad platform data.")
    parser.add_argument("--start-date", type=date.fromisoformat, default=date(2026, 11, 1))
    parser.add_argument("--days", type=int, default=44)  # Nov 1 - Dec 14
    parser.add_argument("--output-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--error-rate", type=float, default=0.08)
    args = parser.parse_args()

    counts = generate(args.start_date, args.days, args.output_dir, args.seed, args.error_rate)
    anomalies = counts.pop("anomalies")
    for platform, n in counts.items():
        print(f"{platform:<11} {n:>5} rows -> {args.output_dir / platform}")
    print(f"{'anomalies':<11} {anomalies:>5} rows -> {args.output_dir / '_ground_truth'}")


if __name__ == "__main__":
    main()
