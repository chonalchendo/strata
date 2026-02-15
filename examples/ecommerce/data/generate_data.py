#!/usr/bin/env python3
"""Generate synthetic e-commerce data for the recommendations feature store.

Creates CSV files for the entity model:
    users.csv     -- 200 users with demographics
    products.csv  -- 50 products across categories
    events.csv    -- 5000 browsing/purchase events with session grouping

Event patterns:
    - Sessions: 3-8 events per session (same user, same session_id, within 30 min)
    - Funnel: views > add_to_cart > purchase > return (decreasing probability)
    - Power users: some users have many sessions, most are occasional
    - Purchases have amount = product price; views/carts have no amount

Uses only Python stdlib (random + csv). No external dependencies.

Usage:
    python data/generate_data.py
"""

from __future__ import annotations

import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

# Seed for reproducibility
SEED = 42
random.seed(SEED)

# Output directory: data/ (relative to this script)
DATA_DIR = Path(__file__).parent

# --- Constants ---

COUNTRIES = ["US", "UK", "DE", "FR", "JP"]
AGE_GROUPS = ["18-24", "25-34", "35-44", "45-54", "55+"]
ACCOUNT_TYPES = ["free", "premium"]

CATEGORIES = ["electronics", "clothing", "books", "home", "food"]
BRANDS = [
    "TechCorp",
    "StyleHouse",
    "ReadMore",
    "HomeBase",
    "FreshCo",
    "NovaTech",
    "UrbanWear",
    "PageTurner",
    "ComfortLiving",
    "GreenBite",
]

DEVICES = ["mobile", "desktop", "tablet"]

EVENT_TYPES = ["view", "add_to_cart", "purchase", "return"]

# Funnel probabilities (given the user is in a session)
# After a view: 40% view another, 30% add to cart, 25% leave, 5% skip to purchase
# After add_to_cart: 40% purchase, 30% view more, 20% leave, 10% add another
# After purchase: 10% return, 50% view, 40% leave
FUNNEL_TRANSITIONS = {
    "view": ["view", "view", "view", "view", "add_to_cart", "add_to_cart", "add_to_cart", "purchase", None, None],
    "add_to_cart": ["purchase", "purchase", "purchase", "purchase", "view", "view", "view", "add_to_cart", None, None],
    "purchase": ["view", "view", "view", "view", "view", "return", None, None, None, None],
    "return": ["view", "view", None, None, None, None, None, None, None, None],
}


def _uuid(prefix: str, idx: int) -> str:
    """Generate a deterministic UUID-like string."""
    return f"{prefix}{idx:08d}"


def generate_users(n: int = 200) -> list[dict]:
    """Generate user records with demographics."""
    users = []
    base_date = datetime(2023, 1, 1)

    for i in range(n):
        signup_offset = random.randint(0, 365 * 2)  # Up to 2 years back
        signup_date = base_date + timedelta(days=signup_offset)

        users.append({
            "user_id": _uuid("U", i + 1),
            "signup_date": signup_date.strftime("%Y-%m-%d %H:%M:%S"),
            "country": random.choice(COUNTRIES),
            "age_group": random.choice(AGE_GROUPS),
            "account_type": random.choice(ACCOUNT_TYPES),
        })
    return users


def generate_products(n: int = 50) -> list[dict]:
    """Generate product records across categories."""
    products = []
    base_date = datetime(2023, 6, 1)

    for i in range(n):
        category = CATEGORIES[i % len(CATEGORIES)]
        # Price varies by category
        if category == "electronics":
            price = round(random.uniform(50.0, 500.0), 2)
        elif category == "clothing":
            price = round(random.uniform(15.0, 200.0), 2)
        elif category == "books":
            price = round(random.uniform(5.0, 50.0), 2)
        elif category == "home":
            price = round(random.uniform(20.0, 300.0), 2)
        else:  # food
            price = round(random.uniform(5.0, 80.0), 2)

        created_offset = random.randint(0, 365)
        created_at = base_date + timedelta(days=created_offset)

        products.append({
            "product_id": _uuid("P", i + 1),
            "category": category,
            "price": price,
            "brand": random.choice(BRANDS),
            "created_at": created_at.strftime("%Y-%m-%d %H:%M:%S"),
        })
    return products


def generate_events(
    n: int = 5000,
    users: list[dict] | None = None,
    products: list[dict] | None = None,
) -> list[dict]:
    """Generate browsing/purchase events with realistic session grouping.

    Creates sessions of 3-8 events per user, with funnel-style transitions
    (view -> add_to_cart -> purchase -> return) at decreasing probabilities.
    Some users are power users with many sessions.
    """
    if users is None:
        users = generate_users()
    if products is None:
        products = generate_products()

    user_ids = [u["user_id"] for u in users]
    product_lookup = {p["product_id"]: p for p in products}
    product_ids = list(product_lookup.keys())

    # Assign activity levels: 20% power users (many sessions), 80% occasional
    power_user_count = max(1, len(user_ids) // 5)
    power_users = set(random.sample(user_ids, power_user_count))

    # Build weighted user pool (power users appear 5x more often)
    weighted_users = []
    for uid in user_ids:
        weight = 5 if uid in power_users else 1
        weighted_users.extend([uid] * weight)

    # Date range: 90 days ending "today" (fixed for reproducibility)
    end_date = datetime(2025, 1, 15)
    start_date = end_date - timedelta(days=90)
    date_range_seconds = int((end_date - start_date).total_seconds())

    events = []
    session_counter = 0
    event_counter = 0

    while event_counter < n:
        # Pick a user for this session
        user_id = random.choice(weighted_users)

        # Session parameters
        session_counter += 1
        session_id = _uuid("S", session_counter)
        session_size = random.randint(3, 8)
        device = random.choice(DEVICES)

        # Session start time
        session_start_offset = random.randint(0, date_range_seconds)
        session_time = start_date + timedelta(seconds=session_start_offset)

        # Generate events within this session
        current_event_type = "view"  # Sessions always start with a view
        for _ in range(session_size):
            if event_counter >= n:
                break

            event_counter += 1
            product_id = random.choice(product_ids)
            product = product_lookup[product_id]

            # Amount: only for purchases (= product price); None for others
            amount = ""
            if current_event_type == "purchase":
                amount = str(product["price"])
            elif current_event_type == "return":
                amount = str(product["price"])

            page_dwell = random.randint(1, 300)

            events.append({
                "event_id": _uuid("E", event_counter),
                "user_id": user_id,
                "product_id": product_id,
                "session_id": session_id,
                "event_type": current_event_type,
                "event_ts": session_time.strftime("%Y-%m-%d %H:%M:%S"),
                "amount": amount,
                "device": device,
                "page_dwell_seconds": page_dwell,
            })

            # Advance time within session (1-30 minutes between events)
            session_time += timedelta(seconds=random.randint(60, 1800))

            # Transition to next event type via funnel
            transitions = FUNNEL_TRANSITIONS[current_event_type]
            next_event = random.choice(transitions)
            if next_event is None:
                break  # User leaves the session
            current_event_type = next_event

    # Sort by timestamp for realistic ordering
    events.sort(key=lambda e: e["event_ts"])
    return events


def write_csv(filepath: Path, rows: list[dict]) -> None:
    """Write a list of dicts to a CSV file."""
    if not rows:
        return
    filepath.parent.mkdir(parents=True, exist_ok=True)
    with open(filepath, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    print(f"  Wrote {len(rows)} rows to {filepath}")


def main() -> None:
    """Generate all CSV data files."""
    print("Generating e-commerce synthetic data...")
    print(f"Output directory: {DATA_DIR}\n")

    users = generate_users(200)
    write_csv(DATA_DIR / "users.csv", users)

    products = generate_products(50)
    write_csv(DATA_DIR / "products.csv", products)

    events = generate_events(5000, users=users, products=products)
    write_csv(DATA_DIR / "events.csv", events)

    # Summary
    purchase_count = sum(1 for e in events if e["event_type"] == "purchase")
    session_ids = {e["session_id"] for e in events}
    print("\nGeneration complete:")
    print(f"  Users:      {len(users)}")
    print(f"  Products:   {len(products)}")
    print(f"  Events:     {len(events)} ({len(session_ids)} sessions, {purchase_count} purchases)")


if __name__ == "__main__":
    main()
