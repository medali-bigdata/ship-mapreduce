#!/usr/bin/env python3
import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path


HEADER = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "airport_fee",
    "cbd_congestion_fee",
]


def random_datetime(year, month):
    start = datetime(year, month, 1)
    if month == 12:
        end = datetime(year + 1, 1, 1)
    else:
        end = datetime(year, month + 1, 1)
    delta_seconds = int((end - start).total_seconds())
    pickup = start + timedelta(seconds=random.randrange(delta_seconds))
    dropoff = pickup + timedelta(minutes=random.randint(3, 75))
    return pickup, dropoff


def generate_rows(output_path, rows, year, month, seed):
    random.seed(seed)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    with output_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(HEADER)

        for _ in range(rows):
            pickup, dropoff = random_datetime(year, month)
            vendor = random.choice(["1", "2"])
            passenger_count = random.randint(1, 5)
            trip_distance = round(random.uniform(0.4, 28.0), 2)
            pickup_zone = random.randint(1, 263)
            dropoff_zone = random.randint(1, 263)
            fare = round(3.0 + trip_distance * random.uniform(2.2, 4.1), 2)
            tip = round(fare * random.choice([0.0, 0.1, 0.15, 0.2, 0.25]), 2)
            tolls = round(random.choice([0.0, 0.0, 0.0, 6.94]), 2)
            extra = random.choice([0.0, 1.0, 2.5, 3.5])
            mta_tax = 0.5
            improvement = 1.0
            congestion = random.choice([0.0, 2.5])
            airport_fee = random.choice([0.0, 1.75])
            cbd_fee = random.choice([0.0, 0.75])
            total = round(fare + tip + tolls + extra + mta_tax + improvement + congestion + airport_fee + cbd_fee, 2)

            writer.writerow([
                vendor,
                pickup.strftime("%Y-%m-%d %H:%M:%S"),
                dropoff.strftime("%Y-%m-%d %H:%M:%S"),
                passenger_count,
                f"{trip_distance:.2f}",
                random.randint(1, 6),
                "N",
                pickup_zone,
                dropoff_zone,
                random.randint(1, 4),
                f"{fare:.2f}",
                f"{extra:.2f}",
                f"{mta_tax:.2f}",
                f"{tip:.2f}",
                f"{tolls:.2f}",
                f"{improvement:.2f}",
                f"{total:.2f}",
                f"{congestion:.2f}",
                f"{airport_fee:.2f}",
                f"{cbd_fee:.2f}",
            ])


def parse_args():
    parser = argparse.ArgumentParser(description="Generate synthetic TLC-like yellow taxi CSV data.")
    parser.add_argument("--output", default="/tmp/yellow_tripdata_2025-04_synthetic.csv")
    parser.add_argument("--rows", type=int, default=100000)
    parser.add_argument("--year", type=int, default=2025)
    parser.add_argument("--month", type=int, default=4)
    parser.add_argument("--seed", type=int, default=202504)
    return parser.parse_args()


def main():
    args = parse_args()
    output_path = Path(args.output).expanduser().resolve()
    generate_rows(output_path, args.rows, args.year, args.month, args.seed)
    print(f"[RESULT] wrote {args.rows} rows to {output_path}")


if __name__ == "__main__":
    main()
