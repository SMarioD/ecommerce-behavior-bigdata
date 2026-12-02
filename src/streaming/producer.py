import argparse
import json
import time

import pandas as pd
from kafka import KafkaProducer

from src.common.spark import SAMPLE, SILVER

COLUMNS = ["event_ts", "event_type", "product_id", "category_l1", "brand", "price", "user_id", "session_id"]


def load_day(date: str) -> pd.DataFrame:
    part = SILVER / "events" / f"event_date={date}"
    if part.exists():
        df = pd.read_parquet(part, columns=COLUMNS)
    else:
        df = pd.read_parquet(SAMPLE / "events", columns=COLUMNS + ["event_date"])
        df = df[df["event_date"].astype(str) == date].drop(columns="event_date")
    if df.empty:
        raise SystemExit(f"No events for {date}")
    df["event_ts"] = pd.to_datetime(df["event_ts"], utc=True)
    return df.sort_values("event_ts", kind="stable").reset_index(drop=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", default="2019-10-01")
    parser.add_argument("--speed", type=float, default=60.0)
    parser.add_argument("--from-time", default=None)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--topic", default="events")
    parser.add_argument("--bootstrap", default="kafka:9092")
    args = parser.parse_args()

    df = load_day(args.date)
    if args.from_time:
        df = df[df["event_ts"] >= pd.Timestamp(f"{args.date} {args.from_time}", tz="UTC")]
    if args.limit:
        df = df.head(args.limit)
    df = df.reset_index(drop=True)

    secs = ((df["event_ts"] - pd.Timestamp("1970-01-01", tz="UTC")) // pd.Timedelta(seconds=1)).to_numpy()
    ts_text = df["event_ts"].dt.strftime("%Y-%m-%d %H:%M:%S").to_numpy()
    print(f"{len(df):,} events from {ts_text[0]} to {ts_text[-1]}, speed x{args.speed:g}, topic {args.topic}")

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=str.encode,
        value_serializer=lambda v: json.dumps(v).encode(),
        linger_ms=20,
        acks=1,
    )

    t0 = secs[0]
    wall0 = time.time()
    next_report = wall0 + 10
    sent = 0
    try:
        for i, row in enumerate(df.itertuples(index=False)):
            delay = wall0 + (secs[i] - t0) / args.speed - time.time()
            if delay > 0:
                time.sleep(delay)
            producer.send(args.topic, key=row.session_id, value={
                "event_ts": ts_text[i],
                "event_type": row.event_type,
                "product_id": int(row.product_id),
                "category_l1": row.category_l1,
                "brand": row.brand,
                "price": float(row.price),
                "user_id": int(row.user_id),
                "session_id": row.session_id,
            })
            sent += 1
            now = time.time()
            if now >= next_report:
                print(f"  {sent:>10,} sent, event time {ts_text[i]}")
                next_report = now + 10
    except KeyboardInterrupt:
        print("Stopped")
    finally:
        producer.flush()
        producer.close()
    print(f"Done: {sent:,} events in {time.time() - wall0:.0f}s")


if __name__ == "__main__":
    main()
