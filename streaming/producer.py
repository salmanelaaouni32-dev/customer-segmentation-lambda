import argparse
import csv
import json
import signal
import sys
import time
from typing import Any, Dict, Optional

from kafka import KafkaProducer

RUNNING = True


def handle_sigint(signum: int, frame: Any) -> None:
    global RUNNING
    RUNNING = False


def parse_int(val: Optional[str]) -> Optional[int]:
    if val is None or val.strip() == "":
        return None
    try:
        return int(float(val.strip()))
    except ValueError:
        return None


def parse_float(val: Optional[str]) -> Optional[float]:
    if val is None or val.strip() == "":
        return None
    try:
        num = float(val.strip())
        if num != num:  # NaN
            return None
        return num
    except ValueError:
        return None


def clean_str(val: Optional[str]) -> Optional[str]:
    if val is None:
        return None
    s = val.strip()
    return s if s != "" else None


def row_to_event(row: Dict[str, str]) -> Optional[Dict[str, Any]]:
    user_id = parse_int(row.get("user_id"))
    if user_id is None:
        return None

    return {
        "event_time": clean_str(row.get("event_time")),
        "event_type": clean_str(row.get("event_type")),
        "product_id": parse_int(row.get("product_id")),
        "category_id": parse_int(row.get("category_id")),
        "category_code": clean_str(row.get("category_code")),
        "brand": clean_str(row.get("brand")),
        "price": parse_float(row.get("price")),
        "user_id": user_id,
        "user_session": clean_str(row.get("user_session")),
    }


def create_producer(bootstrap_servers: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=[s.strip() for s in bootstrap_servers.split(",") if s.strip()],
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        linger_ms=10,
    )


def run_producer(
csv_path: str,
    bootstrap_servers: str,
    topic: str,
    rate: Optional[float],
    delay: float,
    max_events: Optional[int],
    loop: bool,
    log_every: int,
) -> None:
    global RUNNING
    producer = create_producer(bootstrap_servers)
    sent_count = 0
    skipped_count = 0
    start_time = time.monotonic()

    interval = (1.0 / rate) if (rate is not None and rate > 0) else delay

    try:
        while RUNNING:
            with open(csv_path, mode="r", encoding="utf-8", newline="") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    if not RUNNING:
                        break
                    if max_events is not None and sent_count >= max_events:
                        RUNNING = False
                        break

                    event = row_to_event(row)
                    if event is None:
                        skipped_count += 1
                        continue

                    key = str(event["user_id"])
                    producer.send(topic, key=key, value=event)
                    sent_count += 1

                    if sent_count % log_every == 0:
                        elapsed = max(time.monotonic() - start_time, 1e-6)
                        actual_rate = sent_count / elapsed
                        print(
                            f"[Producer] Envoyés: {sent_count} | Ignorés: {skipped_count} | "
                            f"Débit moyen: {actual_rate:.1f} msg/s | Dernier user_id: {key}"
                        )

                    if interval > 0:
                        time.sleep(interval)

            if not loop or not RUNNING:
                break
            print("[Producer] Fin du fichier atteinte, redémarrage (--loop activé)...")
    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)
        elapsed = max(time.monotonic() - start_time, 1e-6)
        print(
            f"[Producer] Arrêt propre. Total envoyés: {sent_count}, ignorés: {skipped_count}, "
            f"durée: {elapsed:.1f}s."
        )


def main() -> None:
    signal.signal(signal.SIGINT, handle_sigint)

    parser = argparse.ArgumentParser(description="Kafka Producer pour événements e-commerce.")
    parser.add_argument("--csv", required=True, help="Chemin vers le fichier CSV d'événements")
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092",
        help="Adresse(s) du broker Kafka (défaut: localhost:9092)",
    )
    parser.add_argument("--topic", default="events", help="Nom du topic Kafka (défaut: events)")
    parser.add_argument(
        "--rate",
        type=float,
        default=None,
        help="Cadence cible en messages par seconde (ex: 50). Prioritaire sur --delay.",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.05,
        help="Pause en secondes entre deux messages si --rate n'est pas défini (défaut: 0.05)",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=None,
        help="Nombre maximum d'événements à envoyer (utile pour les tests)",
    )
    parser.add_argument(
        "--loop",
        action="store_true",
        help="Rejouer le fichier en boucle jusqu'à arrêt manuel",
    )
    parser.add_argument(
        "--log-every",
        type=int,
        default=200,
        help="Fréquence d'affichage des logs (défaut: tous les 200 messages)",
    )

    args = parser.parse_args()
    run_producer(
        csv_path=args.csv,
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        rate=args.rate,
        delay=args.delay,
        max_events=args.max_events,
        loop=args.loop,
        log_every=args.log_every,
    )


if __name__ == "__main__":
    main()