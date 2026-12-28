#!/usr/bin/env python3
import argparse
import csv
import random
from pathlib import Path


REGIONS = {
    "Africa": ["Tunisia", "Morocco", "Egypt", "Senegal"],
    "Europe": ["France", "Germany", "Spain", "Italy"],
    "America": ["USA", "Canada", "Brazil", "Mexico"],
    "Asia": ["Japan", "India", "UAE", "Singapore"],
}

SEGMENTS = ["standard", "silver", "gold", "premium"]


def age_group(age):
    lower = (age // 10) * 10
    upper = lower + 9
    return f"{lower}_{upper}"


def salary_band(salary):
    if salary < 30000:
        return "low"
    if salary < 70000:
        return "medium"
    if salary < 120000:
        return "high"
    return "very_high"


def generate(output_path, rows, seed):
    random.seed(seed)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    with output_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow([
            "customer_id",
            "region",
            "country",
            "age",
            "age_group",
            "salary",
            "salary_band",
            "purchase_amount",
            "segment",
        ])

        for idx in range(rows):
            region = random.choice(list(REGIONS.keys()))
            country = random.choice(REGIONS[region])
            age = random.randint(18, 79)
            salary = round(random.lognormvariate(10.85, 0.45), 2)
            purchase = round(random.expovariate(1 / 180.0) + random.uniform(5.0, 75.0), 2)
            segment = random.choices(SEGMENTS, weights=[45, 30, 18, 7], k=1)[0]

            writer.writerow([
                f"C{idx + 1:09d}",
                region,
                country,
                age,
                age_group(age),
                f"{salary:.2f}",
                salary_band(salary),
                f"{purchase:.2f}",
                segment,
            ])


def parse_args():
    parser = argparse.ArgumentParser(description="Generate synthetic customer records.")
    parser.add_argument("--output", default="/tmp/customers_synthetic.csv")
    parser.add_argument("--rows", type=int, default=100000)
    parser.add_argument("--seed", type=int, default=20260421)
    return parser.parse_args()


def main():
    args = parse_args()
    output_path = Path(args.output).expanduser().resolve()
    generate(output_path, args.rows, args.seed)
    print(f"[RESULT] wrote {args.rows} rows to {output_path}")


if __name__ == "__main__":
    main()
