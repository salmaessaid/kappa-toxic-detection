"""Generateur de messages : exemples integres ou rejeu d'un CSV (ex. Jigsaw test.csv)."""
import argparse, csv, json, random, time, uuid
from datetime import datetime, timezone
from kafka import KafkaProducer

SAMPLES = ["Thank you for your help, great article!", "I think we should add a source here.",
           "Have a wonderful day everyone.", "You are a stupid idiot.",
           "Shut up, nobody wants your garbage opinion, moron.", "I will find you and hurt you."]
INVALID = ["this is not json", '{"event_id": "x1"}',
           '{"event_id":"x2","timestamp":"2026-01-01T00:00:00Z","user_id":"u","source":"s","lang":"en","text":"   "}']

def event(text, event_id=None, *, source="simulator", user_id=None):
    return {"event_id": event_id or str(uuid.uuid4()),
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "user_id": user_id or f"u{random.randint(1, 50)}", "source": source, "lang": "en", "text": text[:5000]}

def producer():
    return KafkaProducer(bootstrap_servers="kafka:9092", acks="all", retries=5)

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--count", type=int, default=50, help="0 = en continu")
    p.add_argument("--delay", type=float, default=0.5)
    p.add_argument("--csv", help="fichier CSV avec une colonne comment_text")
    p.add_argument("--text", help="envoyer un seul message")
    p.add_argument("--invalid-rate", type=float, default=0.05)
    a = p.parse_args()
    texts = SAMPLES
    if a.csv:
        with open(a.csv, encoding="utf-8", newline="") as f:
            texts = [r["comment_text"] for _, r in zip(range(5000), csv.DictReader(f))]
    kp, sent = producer(), 0
    try:
        while a.count == 0 or sent < a.count:
            if a.text:
                payload = json.dumps(event(a.text))
            elif random.random() < a.invalid_rate:
                payload = random.choice(INVALID)
            else:
                payload = json.dumps(event(random.choice(texts)))
            kp.send("messages_raw", payload.encode()).get(timeout=30)
            sent += 1
            print(f"[{sent}] {payload[:140]}")
            if a.text:
                break
            time.sleep(a.delay)
    except KeyboardInterrupt:
        pass
    finally:
        kp.close()

if __name__ == "__main__":
    main()
