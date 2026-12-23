"""
Movie Magic: Movie Ticket Booking Platform
Single-file Flask backend supporting Amazon DynamoDB, Amazon SNS, and Local Demo Mode.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from dotenv import load_dotenv
from flask import Flask, jsonify, render_template, request

# Load non-secret configuration from .env if present
load_dotenv()

# ---------------------------------------------------------------------------
# Logging & Flask App Configuration
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("movie_magic")

BASE_DIR = Path(__file__).resolve().parent
INSTANCE_DIR = BASE_DIR / "instance"
INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
DEMO_DATA_PATH = INSTANCE_DIR / "demo_data.json"

app = Flask(
    __name__,
    template_folder=str(BASE_DIR / "templates"),
    static_folder=str(BASE_DIR / "static"),
)
app.config["JSON_SORT_KEYS"] = False

# Non-secret AWS configuration via environment variables
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
MOVIES_TABLE_NAME = os.getenv("DYNAMODB_MOVIES_TABLE", "MovieMagic_Movies")
SHOWTIMES_TABLE_NAME = os.getenv("DYNAMODB_SHOWTIMES_TABLE", "MovieMagic_Showtimes")
BOOKINGS_TABLE_NAME = os.getenv("DYNAMODB_BOOKINGS_TABLE", "MovieMagic_Bookings")
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "").strip()
REQUESTED_MODE = os.getenv("APP_MODE", "auto").strip().lower()
USE_AWS_FLAG = os.getenv("USE_AWS", "false").strip().lower() in {"1", "true", "yes"}

CONVENIENCE_FEE_PER_TICKET = 1.50
SEAT_ROWS = ["A", "B", "C", "D", "E", "F", "G", "H"]
SEATS_PER_ROW = 10

_demo_lock = threading.Lock()


# ---------------------------------------------------------------------------
# Helper Utilities
# ---------------------------------------------------------------------------
def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def today_str(offset_days: int = 0) -> str:
    """Return YYYY-MM-DD date string for today + offset_days."""
    return (datetime.now() + timedelta(days=offset_days)).strftime("%Y-%m-%d")


def to_decimal(value: Any) -> Decimal:
    """Convert numeric values safely to Decimal for DynamoDB."""
    return Decimal(str(round(float(value), 2)))


def from_dynamodb(obj: Any) -> Any:
    """Recursively convert DynamoDB Decimal values to int/float for JSON serialization."""
    if isinstance(obj, list):
        return [from_dynamodb(item) for item in obj]
    if isinstance(obj, dict):
        return {k: from_dynamodb(v) for k, v in obj.items()}
    if isinstance(obj, Decimal):
        if obj % 1 == 0:
            return int(obj)
        return float(obj)
    return obj


def get_seat_tier(row_letter: str) -> str:
    """Determine seat tier from row letter."""
    if row_letter in {"G", "H"}:
        return "VIP"
    if row_letter in {"D", "E", "F"}:
        return "Premium"
    return "Standard"


def get_seat_price(showtime: dict[str, Any], seat_id: str) -> float:
    """Calculate price of a single seat based on its row tier."""
    row = seat_id[0].upper()
    tier = get_seat_tier(row)
    if tier == "VIP":
        return float(showtime.get("price_vip", 22.0))
    if tier == "Premium":
        return float(showtime.get("price_premium", 16.0))
    return float(showtime.get("price_standard", 12.0))


def is_valid_seat_id(seat_id: str) -> bool:
    """Validate seat ID format (A1..H10)."""
    if not isinstance(seat_id, str) or len(seat_id) < 2 or len(seat_id) > 3:
        return False
    row = seat_id[0].upper()
    if row not in SEAT_ROWS:
        return False
    try:
        col = int(seat_id[1:])
    except ValueError:
        return False
    return 1 <= col <= SEATS_PER_ROW


# ---------------------------------------------------------------------------
# AWS / Local Demo Mode Initialization
# ---------------------------------------------------------------------------
class BackendContext:
    """Holds active storage mode ('aws' or 'demo') and Boto3 clients when in AWS mode."""

    def __init__(self) -> None:
        self.mode = "demo"
        self.status_reason = "Running in Local Demo Mode (persistent JSON storage)."
        self.dynamodb = None
        self.sns = None
        self.movies_table = None
        self.showtimes_table = None
        self.bookings_table = None
        self._initialize()

    def _initialize(self) -> None:
        should_try_aws = REQUESTED_MODE == "aws" or (
            REQUESTED_MODE == "auto" and (USE_AWS_FLAG or bool(SNS_TOPIC_ARN))
        )
        if not should_try_aws:
            logger.info("Starting in Local Demo Mode (APP_MODE=%s).", REQUESTED_MODE)
            return

        try:
            # Uses Boto3 default credential provider chain (IAM instance profile on EC2)
            dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
            movies_table = dynamodb.Table(MOVIES_TABLE_NAME)
            showtimes_table = dynamodb.Table(SHOWTIMES_TABLE_NAME)
            bookings_table = dynamodb.Table(BOOKINGS_TABLE_NAME)

            # Verify table accessibility
            movies_table.load()
            showtimes_table.load()
            bookings_table.load()

            sns_client = boto3.client("sns", region_name=AWS_REGION)

            self.dynamodb = dynamodb
            self.movies_table = movies_table
            self.showtimes_table = showtimes_table
            self.bookings_table = bookings_table
            self.sns = sns_client
            self.mode = "aws"
            self.status_reason = (
                f"Connected to Amazon DynamoDB ({AWS_REGION}) and Amazon SNS."
            )
            logger.info(self.status_reason)
        except (NoCredentialsError, ClientError, BotoCoreError) as exc:
            if REQUESTED_MODE == "aws":
                logger.warning(
                    "APP_MODE=aws requested, but AWS connection failed (%s). "
                    "Falling back to Local Demo Mode.",
                    exc,
                )
            else:
                logger.info(
                    "AWS resources unavailable (%s). Using Local Demo Mode.", exc
                )
            self.mode = "demo"
            self.status_reason = (
                f"Local Demo Mode active (AWS fallback: {type(exc).__name__})."
            )


ctx = BackendContext()


# ---------------------------------------------------------------------------
# Local Demo Data Store (JSON Persistence in instance/demo_data.json)
# ---------------------------------------------------------------------------
def build_default_demo_data() -> dict[str, Any]:
    """Generate realistic initial seed data for Movie Magic."""
    d0 = today_str(0)
    d1 = today_str(1)
    d2 = today_str(2)

    movies = [
        {
            "movie_id": "MOV-001",
            "title": "Galactic Odyssey",
            "genre": "Sci-Fi",
            "language": "English",
            "duration_mins": 148,
            "rating": "PG-13",
            "score": 8.8,
            "release_date": today_str(-14),
            "status": "now_showing",
            "director": "Elena Vance",
            "cast": "Liam Mercer, Aria Chen, Marcus Cole",
            "synopsis": (
                "When a deep-space relay picks up a centuries-old distress signal from "
                "beyond the Kuiper Belt, a crew of explorers embarks on a one-way voyage "
                "that challenges everything humanity knows about time."
            ),
            "poster_url": "/static/images/poster_galactic.svg",
            "created_at": utc_now_iso(),
        },
        {
            "movie_id": "MOV-002",
            "title": "Midnight in Kyoto",
            "genre": "Mystery",
            "language": "Japanese",
            "duration_mins": 124,
            "rating": "R",
            "score": 8.5,
            "release_date": today_str(-7),
            "status": "now_showing",
            "director": "Kenji Takahashi",
            "cast": "Haruto Sato, Mei Watanabe, Julian Brooks",
            "synopsis": (
                "A forensic archivist uncovers a series of coded letters hidden inside "
                "antique temple lanterns, pulling him into a neon-lit conspiracy across "
                "rain-soaked Kyoto."
            ),
            "poster_url": "/static/images/poster_kyoto.svg",
            "created_at": utc_now_iso(),
        },
        {
            "movie_id": "MOV-003",
            "title": "The Crimson Stage",
            "genre": "Drama",
            "language": "English",
            "duration_mins": 132,
            "rating": "PG",
            "score": 8.2,
            "release_date": today_str(-21),
            "status": "now_showing",
            "director": "Clara Moreau",
            "cast": "Sophia Bennett, Noah Alvarez, Evelyn Grant",
            "synopsis": (
                "On the eve of a historic opera house's final season, an ambitious "
                "young conductor and a retiring prima donna risk everything to stage "
                "an unperformed masterpiece."
            ),
            "poster_url": "/static/images/poster_crimson.svg",
            "created_at": utc_now_iso(),
        },
        {
            "movie_id": "MOV-004",
            "title": "Velocity: Apex",
            "genre": "Action",
            "language": "English",
            "duration_mins": 138,
            "rating": "PG-13",
            "score": 8.6,
            "release_date": today_str(-3),
            "status": "now_showing",
            "director": "Devon Cross",
            "cast": "Zane Carter, Priya Nair, Viktor Krol",
            "synopsis": (
                "Two rival endurance racing teams must form an uneasy alliance during "
                "a 24-hour desert circuit when corporate sabotage threatens to end both "
                "their careers."
            ),
            "poster_url": "/static/images/poster_velocity.svg",
            "created_at": utc_now_iso(),
        },
        {
            "movie_id": "MOV-005",
            "title": "Echoes of Tomorrow",
            "genre": "Sci-Fi",
            "language": "English",
            "duration_mins": 142,
            "rating": "PG-13",
            "score": 0.0,
            "release_date": today_str(18),
            "status": "coming_soon",
            "director": "Soren Lindqvist",
            "cast": "Maya Lin, Theo Vance, Claire Sterling",
            "synopsis": (
                "In a city where memories can be archived and replayed like cinema, "
                "a memory restorationist discovers an erased chapter of her own past."
            ),
            "poster_url": "/static/images/poster_echoes.svg",
            "created_at": utc_now_iso(),
        },
        {
            "movie_id": "MOV-006",
            "title": "Shadow Protocol",
            "genre": "Thriller",
            "language": "Hindi",
            "duration_mins": 129,
            "rating": "R",
            "score": 0.0,
            "release_date": today_str(28),
            "status": "coming_soon",
            "director": "Rohan Kapoor",
            "cast": "Aarav Mehta, Tara Sen, Kabir Malhotra",
            "synopsis": (
                "An encrypted satellite key goes missing in transit, triggering a "
                "48-hour race across three continents before global financial networks "
                "go dark."
            ),
            "poster_url": "/static/images/poster_shadow.svg",
            "created_at": utc_now_iso(),
        },
    ]

    showtimes = [
        {
            "showtime_id": "SHW-101",
            "movie_id": "MOV-001",
            "theatre_name": "Grand Cineplex IMAX",
            "city": "New York",
            "screen_name": "IMAX Laser 1",
            "show_date": d0,
            "show_time": "18:30",
            "price_standard": 14.0,
            "price_premium": 19.0,
            "price_vip": 26.0,
            "total_seats": 80,
            "booked_seats": ["D5", "D6", "E4", "E5", "G5", "G6"],
            "created_at": utc_now_iso(),
        },
        {
            "showtime_id": "SHW-102",
            "movie_id": "MOV-001",
            "theatre_name": "Starlight Multiplex",
            "city": "Los Angeles",
            "screen_name": "Dolby Atmos 2",
            "show_date": d0,
            "show_time": "21:15",
            "price_standard": 13.0,
            "price_premium": 18.0,
            "price_vip": 24.0,
            "total_seats": 80,
            "booked_seats": ["C3", "C4", "F5", "F6"],
            "created_at": utc_now_iso(),
        },
        {
            "showtime_id": "SHW-103",
            "movie_id": "MOV-001",
            "theatre_name": "Grand Cineplex IMAX",
            "city": "New York",
            "screen_name": "IMAX Laser 1",
            "show_date": d1,
            "show_time": "15:00",
            "price_standard": 14.0,
            "price_premium": 19.0,
            "price_vip": 26.0,
            "total_seats": 80,
            "booked_seats": ["E5", "E6"],
            "created_at": utc_now_iso(),
        },
        {
            "showtime_id": "SHW-104",
            "movie_id": "MOV-002",
            "theatre_name": "Royal Velvet Cinemas",
            "city": "Chicago",
            "screen_name": "Screen 3",
            "show_date": d0,
            "show_time": "19:45",
            "price_standard": 12.0,
            "price_premium": 16.0,
            "price_vip": 22.0,
            "total_seats": 80,
            "booked_seats": ["B5", "B6", "D4", "D5"],
            "created_at": utc_now_iso(),
        },
        {
            "showtime_id": "SHW-105",
            "movie_id": "MOV-002",
            "theatre_name": "Grand Cineplex IMAX",
            "city": "New York",
            "screen_name": "Screen 4",
            "show_date": d1,
            "show_time": "20:30",
            "price_standard": 12.5,
            "price_premium": 16.5,
            "price_vip": 22.5,
            "total_seats": 80,
            "booked_seats": ["G3", "G4"],
            "created_at": utc_now_iso(),
        },
        {
            "showtime_id": "SHW-106",
            "movie_id": "MOV-003",
            "theatre_name": "Royal Velvet Cinemas",
            "city": "Chicago",
            "screen_name": "Velvet Lounge 1",
            "show_date": d0,
            "show_time": "17:00",
            "price_standard": 12.0,
            "price_premium": 16.0,
            "price_vip": 22.0,
            "total_seats": 80,
            "booked_seats": ["H5", "H6"],
            "created_at": utc_now_iso(),
        },
        {
            "showtime_id": "SHW-107",
            "movie_id": "MOV-004",
            "theatre_name": "Starlight Multiplex",
            "city": "Los Angeles",
            "screen_name": "4DX Arena",
            "show_date": d0,
            "show_time": "20:00",
            "price_standard": 15.0,
            "price_premium": 20.0,
            "price_vip": 28.0,
            "total_seats": 80,
            "booked_seats": ["D5", "D6", "D7", "F4", "F5"],
            "created_at": utc_now_iso(),
        },
        {
            "showtime_id": "SHW-108",
            "movie_id": "MOV-004",
            "theatre_name": "Grand Cineplex IMAX",
            "city": "New York",
            "screen_name": "Screen 2",
            "show_date": d2,
            "show_time": "19:00",
            "price_standard": 13.0,
            "price_premium": 17.5,
            "price_vip": 24.0,
            "total_seats": 80,
            "booked_seats": ["E3", "E4"],
            "created_at": utc_now_iso(),
        },
    ]

    bookings = [
        {
            "booking_id": "MM-BKG-1001",
            "movie_id": "MOV-001",
            "movie_title": "Galactic Odyssey",
            "showtime_id": "SHW-101",
            "theatre_name": "Grand Cineplex IMAX",
            "city": "New York",
            "screen_name": "IMAX Laser 1",
            "show_date": d0,
            "show_time": "18:30",
            "customer_name": "Alex Rivera",
            "customer_email": "alex.rivera@example.com",
            "customer_phone": "+1-555-0142",
            "seats": ["G5", "G6"],
            "ticket_subtotal": 52.0,
            "convenience_fee": 3.0,
            "total_amount": 55.0,
            "status": "CONFIRMED",
            "booked_at": utc_now_iso(),
            "cancelled_at": None,
        }
    ]

    notifications = [
        {
            "notification_id": "SNS-SIM-1001",
            "event_type": "BOOKING_CONFIRMED",
            "subject": "Movie Magic Booking Confirmed - MM-BKG-1001",
            "message": (
                "Booking MM-BKG-1001 confirmed for Alex Rivera: Galactic Odyssey "
                "at Grand Cineplex IMAX (IMAX Laser 1) on "
                f"{d0} 18:30. Seats: G5, G6. Total: $55.00."
            ),
            "channel": "LOCAL_SIMULATION",
            "status": "DELIVERED",
            "timestamp": utc_now_iso(),
        }
    ]

    return {
        "movies": movies,
        "showtimes": showtimes,
        "bookings": bookings,
        "notifications": notifications,
    }


def load_demo_data() -> dict[str, Any]:
    """Load persistent demo data from instance/demo_data.json, seeding if missing."""
    with _demo_lock:
        if not DEMO_DATA_PATH.exists():
            data = build_default_demo_data()
            DEMO_DATA_PATH.write_text(json.dumps(data, indent=2), encoding="utf-8")
            return data
        try:
            raw = DEMO_DATA_PATH.read_text(encoding="utf-8")
            data = json.loads(raw)
            for key in ("movies", "showtimes", "bookings", "notifications"):
                data.setdefault(key, [])
            return data
        except (json.JSONDecodeError, OSError) as exc:
            logger.error("Failed to read demo_data.json (%s). Re-seeding.", exc)
            data = build_default_demo_data()
            DEMO_DATA_PATH.write_text(json.dumps(data, indent=2), encoding="utf-8")
            return data


def save_demo_data(data: dict[str, Any]) -> None:
    """Persist demo data atomically to instance/demo_data.json."""
    with _demo_lock:
        tmp_path = DEMO_DATA_PATH.with_suffix(".tmp")
        tmp_path.write_text(json.dumps(data, indent=2), encoding="utf-8")
        tmp_path.replace(DEMO_DATA_PATH)


# Ensure demo_data.json exists on startup in demo mode
if ctx.mode == "demo":
    load_demo_data()


# ---------------------------------------------------------------------------
# SNS Notification Service (AWS SNS + Local Simulation)
# ---------------------------------------------------------------------------
def publish_notification(event_type: str, subject: str, message: str) -> dict[str, Any]:
    """Publish notification to Amazon SNS in AWS mode, or simulate & persist locally."""
    record = {
        "notification_id": f"SNS-{uuid.uuid4().hex[:8].upper()}",
        "event_type": event_type,
        "subject": subject[:100],
        "message": message,
        "channel": "AMAZON_SNS" if (ctx.mode == "aws" and SNS_TOPIC_ARN) else "LOCAL_SIMULATION",
        "status": "DELIVERED",
        "timestamp": utc_now_iso(),
    }

    if ctx.mode == "aws" and ctx.sns and SNS_TOPIC_ARN:
        try:
            resp = ctx.sns.publish(
                TopicArn=SNS_TOPIC_ARN,
                Subject=subject[:100],
                Message=message,
                MessageAttributes={
                    "event_type": {
                        "DataType": "String",
                        "StringValue": event_type,
                    }
                },
            )
            record["aws_message_id"] = resp.get("MessageId")
            logger.info("Published SNS message %s: %s", record["aws_message_id"], subject)
        except (ClientError, BotoCoreError) as exc:
            logger.error("SNS publish failed: %s", exc)
            record["status"] = "FAILED"
            record["error"] = str(exc)
    else:
        logger.info("[SNS SIMULATION] [%s] %s | %s", event_type, subject, message)
        if ctx.mode == "demo":
            data = load_demo_data()
            data["notifications"].insert(0, record)
            data["notifications"] = data["notifications"][:50]
            save_demo_data(data)

    return record


# ---------------------------------------------------------------------------
# Data Access Layer (Unified Interface for DynamoDB & Local Demo Mode)
# ---------------------------------------------------------------------------
def db_list_movies() -> list[dict[str, Any]]:
    if ctx.mode == "aws":
        resp = ctx.movies_table.scan()
        items = from_dynamodb(resp.get("Items", []))
        return sorted(items, key=lambda m: m.get("created_at", ""), reverse=True)
    return load_demo_data()["movies"]


def db_get_movie(movie_id: str) -> dict[str, Any] | None:
    if ctx.mode == "aws":
        resp = ctx.movies_table.get_item(Key={"movie_id": movie_id})
        item = resp.get("Item")
        return from_dynamodb(item) if item else None
    data = load_demo_data()
    return next((m for m in data["movies"] if m["movie_id"] == movie_id), None)


def db_put_movie(movie: dict[str, Any]) -> dict[str, Any]:
    if ctx.mode == "aws":
        item = dict(movie)
        item["score"] = to_decimal(item.get("score", 0.0))
        ctx.movies_table.put_item(Item=item)
        return movie
    data = load_demo_data()
    data["movies"] = [m for m in data["movies"] if m["movie_id"] != movie["movie_id"]]
    data["movies"].insert(0, movie)
    save_demo_data(data)
    return movie


def db_delete_movie(movie_id: str) -> bool:
    if ctx.mode == "aws":
        ctx.movies_table.delete_item(Key={"movie_id": movie_id})
        showtimes = db_list_showtimes(movie_id=movie_id)
        for sh in showtimes:
            ctx.showtimes_table.delete_item(
                Key={"movie_id": movie_id, "showtime_id": sh["showtime_id"]}
            )
        return True
    data = load_demo_data()
    before = len(data["movies"])
    data["movies"] = [m for m in data["movies"] if m["movie_id"] != movie_id]
    data["showtimes"] = [s for s in data["showtimes"] if s["movie_id"] != movie_id]
    save_demo_data(data)
    return len(data["movies"]) < before


def db_list_showtimes(movie_id: str | None = None) -> list[dict[str, Any]]:
    if ctx.mode == "aws":
        if movie_id:
            resp = ctx.showtimes_table.query(
                KeyConditionExpression=boto3.dynamodb.conditions.Key("movie_id").eq(movie_id)
            )
        else:
            resp = ctx.showtimes_table.scan()
        items = from_dynamodb(resp.get("Items", []))
        return sorted(items, key=lambda s: (s.get("show_date", ""), s.get("show_time", "")))
    data = load_demo_data()
    items = data["showtimes"]
    if movie_id:
        items = [s for s in items if s["movie_id"] == movie_id]
    return sorted(items, key=lambda s: (s.get("show_date", ""), s.get("show_time", "")))


def db_get_showtime(showtime_id: str) -> dict[str, Any] | None:
    if ctx.mode == "aws":
        resp = ctx.showtimes_table.scan(
            FilterExpression=boto3.dynamodb.conditions.Attr("showtime_id").eq(showtime_id)
        )
        items = resp.get("Items", [])
        return from_dynamodb(items[0]) if items else None
    data = load_demo_data()
    return next((s for s in data["showtimes"] if s["showtime_id"] == showtime_id), None)


def db_put_showtime(showtime: dict[str, Any]) -> dict[str, Any]:
    if ctx.mode == "aws":
        item = dict(showtime)
        item["price_standard"] = to_decimal(item["price_standard"])
        item["price_premium"] = to_decimal(item["price_premium"])
        item["price_vip"] = to_decimal(item["price_vip"])
        ctx.showtimes_table.put_item(Item=item)
        return showtime
    data = load_demo_data()
    data["showtimes"] = [
        s for s in data["showtimes"] if s["showtime_id"] != showtime["showtime_id"]
    ]
    data["showtimes"].append(showtime)
    save_demo_data(data)
    return showtime


def db_delete_showtime(showtime_id: str) -> bool:
    sh = db_get_showtime(showtime_id)
    if not sh:
        return False
    if ctx.mode == "aws":
        ctx.showtimes_table.delete_item(
            Key={"movie_id": sh["movie_id"], "showtime_id": showtime_id}
        )
        return True
    data = load_demo_data()
    data["showtimes"] = [s for s in data["showtimes"] if s["showtime_id"] != showtime_id]
    save_demo_data(data)
    return True


def db_list_bookings() -> list[dict[str, Any]]:
    if ctx.mode == "aws":
        resp = ctx.bookings_table.scan()
        items = from_dynamodb(resp.get("Items", []))
        return sorted(items, key=lambda b: b.get("booked_at", ""), reverse=True)
    return sorted(
        load_demo_data()["bookings"],
        key=lambda b: b.get("booked_at", ""),
        reverse=True,
    )


def db_get_booking(booking_id: str) -> dict[str, Any] | None:
    if ctx.mode == "aws":
        resp = ctx.bookings_table.get_item(Key={"booking_id": booking_id})
        item = resp.get("Item")
        return from_dynamodb(item) if item else None
    data = load_demo_data()
    return next((b for b in data["bookings"] if b["booking_id"] == booking_id), None)


def db_create_booking(
    showtime: dict[str, Any], booking: dict[str, Any], seats: list[str]
) -> dict[str, Any]:
    """Reserve seats and save booking."""
    if ctx.mode == "aws":
        existing_booked = set(showtime.get("booked_seats", []))
        if existing_booked.intersection(seats):
            raise ValueError("One or more selected seats are already booked.")
        updated_seats = sorted(existing_booked.union(seats))
        ctx.showtimes_table.update_item(
            Key={
                "movie_id": showtime["movie_id"],
                "showtime_id": showtime["showtime_id"],
            },
            UpdateExpression="SET booked_seats = :bs",
            ExpressionAttributeValues={":bs": updated_seats},
        )
        item = dict(booking)
        item["ticket_subtotal"] = to_decimal(item["ticket_subtotal"])
        item["convenience_fee"] = to_decimal(item["convenience_fee"])
        item["total_amount"] = to_decimal(item["total_amount"])
        ctx.bookings_table.put_item(Item=item)
        return booking

    data = load_demo_data()
    target_sh = next(
        (s for s in data["showtimes"] if s["showtime_id"] == showtime["showtime_id"]),
        None,
    )
    if not target_sh:
        raise KeyError("Showtime not found.")
    existing_booked = set(target_sh.get("booked_seats", []))
    overlap = existing_booked.intersection(seats)
    if overlap:
        raise ValueError(f"Seats already booked: {', '.join(sorted(overlap))}")
    target_sh["booked_seats"] = sorted(existing_booked.union(seats))
    data["bookings"].insert(0, booking)
    save_demo_data(data)
    return booking


def db_cancel_booking(booking_id: str) -> dict[str, Any]:
    """Cancel a confirmed booking and release its seats."""
    booking = db_get_booking(booking_id)
    if not booking:
        raise KeyError("Booking not found.")
    if booking.get("status") == "CANCELLED":
        raise ValueError("Booking is already cancelled.")

    cancelled_at = utc_now_iso()
    seats_to_release = set(booking.get("seats", []))

    if ctx.mode == "aws":
        sh = db_get_showtime(booking["showtime_id"])
        if sh:
            remaining = sorted(set(sh.get("booked_seats", [])) - seats_to_release)
            ctx.showtimes_table.update_item(
                Key={"movie_id": sh["movie_id"], "showtime_id": sh["showtime_id"]},
                UpdateExpression="SET booked_seats = :bs",
                ExpressionAttributeValues={":bs": remaining},
            )
        ctx.bookings_table.update_item(
            Key={"booking_id": booking_id},
            UpdateExpression="SET #st = :st, cancelled_at = :ca",
            ExpressionAttributeNames={"#st": "status"},
            ExpressionAttributeValues={":st": "CANCELLED", ":ca": cancelled_at},
        )
        booking["status"] = "CANCELLED"
        booking["cancelled_at"] = cancelled_at
        return booking

    data = load_demo_data()
    target_bkg = next(
        (b for b in data["bookings"] if b["booking_id"] == booking_id), None
    )
    if not target_bkg:
        raise KeyError("Booking not found.")
    target_bkg["status"] = "CANCELLED"
    target_bkg["cancelled_at"] = cancelled_at

    target_sh = next(
        (s for s in data["showtimes"] if s["showtime_id"] == target_bkg["showtime_id"]),
        None,
    )
    if target_sh:
        target_sh["booked_seats"] = sorted(
            set(target_sh.get("booked_seats", [])) - seats_to_release
        )

    save_demo_data(data)
    return target_bkg


# ---------------------------------------------------------------------------
# HTML Page Routes
# ---------------------------------------------------------------------------
@app.route("/")
def home_page():
    return render_template("index.html", app_mode=ctx.mode)


@app.route("/movie/<movie_id>")
def movie_detail_page(movie_id: str):
    return render_template("movie_detail.html", movie_id=movie_id, app_mode=ctx.mode)


@app.route("/seats/<showtime_id>")
def seats_page(showtime_id: str):
    return render_template("seats.html", showtime_id=showtime_id, app_mode=ctx.mode)


@app.route("/bookings")
def bookings_page():
    return render_template("bookings.html", app_mode=ctx.mode)


@app.route("/admin")
def admin_page():
    return render_template("admin.html", app_mode=ctx.mode)


# ---------------------------------------------------------------------------
# REST API Routes
# ---------------------------------------------------------------------------
@app.route("/api/health", methods=["GET"])
def api_health():
    movies = db_list_movies()
    showtimes = db_list_showtimes()
    bookings = db_list_bookings()
    return jsonify(
        {
            "status": "ok",
            "app": "Movie Magic",
            "mode": ctx.mode,
            "mode_description": ctx.status_reason,
            "aws": {
                "region": AWS_REGION,
                "movies_table": MOVIES_TABLE_NAME,
                "showtimes_table": SHOWTIMES_TABLE_NAME,
                "bookings_table": BOOKINGS_TABLE_NAME,
                "sns_configured": bool(SNS_TOPIC_ARN),
            },
            "counts": {
                "movies": len(movies),
                "showtimes": len(showtimes),
                "bookings": len(bookings),
            },
        }
    )


@app.route("/api/movies", methods=["GET"])
def api_get_movies():
    try:
        movies = db_list_movies()
        status = request.args.get("status", "").strip().lower()
        genre = request.args.get("genre", "").strip().lower()
        language = request.args.get("language", "").strip().lower()
        query = request.args.get("q", "").strip().lower()

        if status:
            movies = [m for m in movies if m.get("status", "").lower() == status]
        if genre:
            movies = [m for m in movies if genre in m.get("genre", "").lower()]
        if language:
            movies = [m for m in movies if language in m.get("language", "").lower()]
        if query:
            movies = [
                m
                for m in movies
                if query in m.get("title", "").lower()
                or query in m.get("genre", "").lower()
                or query in m.get("cast", "").lower()
                or query in m.get("director", "").lower()
            ]
        return jsonify({"movies": movies, "count": len(movies)})
    except Exception as exc:
        logger.exception("Error listing movies")
        return jsonify({"error": f"Failed to load movies: {exc}"}), 500


@app.route("/api/movies", methods=["POST"])
def api_create_movie():
    payload = request.get_json(silent=True) or {}
    required = ["title", "genre", "language", "duration_mins", "rating"]
    missing = [f for f in required if not str(payload.get(f, "")).strip()]
    if missing:
        return jsonify({"error": f"Missing required fields: {', '.join(missing)}"}), 400

    try:
        duration = int(payload["duration_mins"])
        if duration <= 0 or duration > 600:
            return jsonify({"error": "duration_mins must be between 1 and 600."}), 400
    except (TypeError, ValueError):
        return jsonify({"error": "duration_mins must be a valid integer."}), 400

    movie_id = payload.get("movie_id") or f"MOV-{uuid.uuid4().hex[:6].upper()}"
    status = payload.get("status", "now_showing")
    if status not in {"now_showing", "coming_soon"}:
        status = "now_showing"

    movie = {
        "movie_id": movie_id,
        "title": str(payload["title"]).strip(),
        "genre": str(payload["genre"]).strip(),
        "language": str(payload["language"]).strip(),
        "duration_mins": duration,
        "rating": str(payload["rating"]).strip(),
        "score": float(payload.get("score") or 8.0),
        "release_date": str(payload.get("release_date") or today_str(0)),
        "status": status,
        "director": str(payload.get("director") or "TBA").strip(),
        "cast": str(payload.get("cast") or "TBA").strip(),
        "synopsis": str(
            payload.get("synopsis") or "A thrilling new theatrical release at Movie Magic."
        ).strip(),
        "poster_url": str(
            payload.get("poster_url") or "/static/images/poster_galactic.svg"
        ).strip(),
        "created_at": utc_now_iso(),
    }

    try:
        created = db_put_movie(movie)
        notif = publish_notification(
            event_type="NEW_MOVIE_ADDED",
            subject=f"New Movie Added: {movie['title']}",
            message=(
                f"{movie['title']} ({movie['genre']}, {movie['language']}, "
                f"{movie['duration_mins']} mins) is now listed as {movie['status']}."
            ),
        )
        return jsonify({"movie": created, "notification": notif}), 201
    except Exception as exc:
        logger.exception("Error creating movie")
        return jsonify({"error": f"Failed to create movie: {exc}"}), 500


@app.route("/api/movies/<movie_id>", methods=["GET"])
def api_get_movie(movie_id: str):
    try:
        movie = db_get_movie(movie_id)
        if not movie:
            return jsonify({"error": "Movie not found."}), 404
        showtimes = db_list_showtimes(movie_id=movie_id)
        return jsonify({"movie": movie, "showtimes": showtimes})
    except Exception as exc:
        logger.exception("Error getting movie %s", movie_id)
        return jsonify({"error": f"Failed to load movie: {exc}"}), 500


@app.route("/api/movies/<movie_id>", methods=["PUT"])
def api_update_movie(movie_id: str):
    movie = db_get_movie(movie_id)
    if not movie:
        return jsonify({"error": "Movie not found."}), 404

    payload = request.get_json(silent=True) or {}
    editable_fields = [
        "title",
        "genre",
        "language",
        "rating",
        "release_date",
        "status",
        "director",
        "cast",
        "synopsis",
        "poster_url",
    ]
    for field in editable_fields:
        if field in payload and str(payload[field]).strip():
            movie[field] = str(payload[field]).strip()

    if "duration_mins" in payload:
        try:
            movie["duration_mins"] = int(payload["duration_mins"])
        except (TypeError, ValueError):
            return jsonify({"error": "duration_mins must be an integer."}), 400

    if "score" in payload:
        try:
            movie["score"] = float(payload["score"])
        except (TypeError, ValueError):
            return jsonify({"error": "score must be numeric."}), 400

    try:
        updated = db_put_movie(movie)
        return jsonify({"movie": updated})
    except Exception as exc:
        logger.exception("Error updating movie %s", movie_id)
        return jsonify({"error": f"Failed to update movie: {exc}"}), 500


@app.route("/api/movies/<movie_id>", methods=["DELETE"])
def api_delete_movie(movie_id: str):
    try:
        if not db_get_movie(movie_id):
            return jsonify({"error": "Movie not found."}), 404
        db_delete_movie(movie_id)
        return jsonify({"message": f"Movie {movie_id} deleted successfully."})
    except Exception as exc:
        logger.exception("Error deleting movie %s", movie_id)
        return jsonify({"error": f"Failed to delete movie: {exc}"}), 500


@app.route("/api/showtimes", methods=["GET"])
def api_get_showtimes():
    try:
        movie_id = request.args.get("movie_id", "").strip() or None
        city = request.args.get("city", "").strip().lower()
        show_date = request.args.get("date", "").strip()

        showtimes = db_list_showtimes(movie_id=movie_id)
        if city:
            showtimes = [s for s in showtimes if s.get("city", "").lower() == city]
        if show_date:
            showtimes = [s for s in showtimes if s.get("show_date") == show_date]

        movies_map = {m["movie_id"]: m for m in db_list_movies()}
        enriched = []
        for s in showtimes:
            m = movies_map.get(s["movie_id"], {})
            item = dict(s)
            item["movie_title"] = m.get("title", "Unknown Movie")
            item["available_seats"] = int(s.get("total_seats", 80)) - len(
                s.get("booked_seats", [])
            )
            enriched.append(item)
        return jsonify({"showtimes": enriched, "count": len(enriched)})
    except Exception as exc:
        logger.exception("Error listing showtimes")
        return jsonify({"error": f"Failed to load showtimes: {exc}"}), 500


@app.route("/api/showtimes", methods=["POST"])
def api_create_showtime():
    payload = request.get_json(silent=True) or {}
    required = ["movie_id", "theatre_name", "city", "screen_name", "show_date", "show_time"]
    missing = [f for f in required if not str(payload.get(f, "")).strip()]
    if missing:
        return jsonify({"error": f"Missing required fields: {', '.join(missing)}"}), 400

    movie = db_get_movie(str(payload["movie_id"]).strip())
    if not movie:
        return jsonify({"error": "Referenced movie_id does not exist."}), 404

    try:
        price_std = float(payload.get("price_standard", 12.0))
        price_prem = float(payload.get("price_premium", 16.0))
        price_vip = float(payload.get("price_vip", 22.0))
    except (TypeError, ValueError):
        return jsonify({"error": "Prices must be valid numbers."}), 400

    showtime = {
        "showtime_id": f"SHW-{uuid.uuid4().hex[:6].upper()}",
        "movie_id": movie["movie_id"],
        "theatre_name": str(payload["theatre_name"]).strip(),
        "city": str(payload["city"]).strip(),
        "screen_name": str(payload["screen_name"]).strip(),
        "show_date": str(payload["show_date"]).strip(),
        "show_time": str(payload["show_time"]).strip(),
        "price_standard": price_std,
        "price_premium": price_prem,
        "price_vip": price_vip,
        "total_seats": len(SEAT_ROWS) * SEATS_PER_ROW,
        "booked_seats": [],
        "created_at": utc_now_iso(),
    }

    try:
        created = db_put_showtime(showtime)
        notif = publish_notification(
            event_type="NEW_SHOWTIME_ADDED",
            subject=f"New Showtime: {movie['title']} ({showtime['city']})",
            message=(
                f"Tickets now open for {movie['title']} at {showtime['theatre_name']} "
                f"({showtime['screen_name']}) on {showtime['show_date']} at {showtime['show_time']}."
            ),
        )
        return jsonify({"showtime": created, "notification": notif}), 201
    except Exception as exc:
        logger.exception("Error creating showtime")
        return jsonify({"error": f"Failed to create showtime: {exc}"}), 500


@app.route("/api/showtimes/<showtime_id>", methods=["GET"])
def api_get_showtime(showtime_id: str):
    try:
        showtime = db_get_showtime(showtime_id)
        if not showtime:
            return jsonify({"error": "Showtime not found."}), 404
        movie = db_get_movie(showtime["movie_id"])
        booked_set = set(showtime.get("booked_seats", []))
        seat_map = []
        for row in SEAT_ROWS:
            row_seats = []
            for num in range(1, SEATS_PER_ROW + 1):
                sid = f"{row}{num}"
                row_seats.append(
                    {
                        "seat_id": sid,
                        "row": row,
                        "number": num,
                        "tier": get_seat_tier(row),
                        "price": get_seat_price(showtime, sid),
                        "is_booked": sid in booked_set,
                    }
                )
            seat_map.append({"row": row, "tier": get_seat_tier(row), "seats": row_seats})

        return jsonify(
            {
                "showtime": showtime,
                "movie": movie,
                "seat_map": seat_map,
                "convenience_fee_per_ticket": CONVENIENCE_FEE_PER_TICKET,
            }
        )
    except Exception as exc:
        logger.exception("Error getting showtime %s", showtime_id)
        return jsonify({"error": f"Failed to load showtime: {exc}"}), 500


@app.route("/api/showtimes/<showtime_id>", methods=["DELETE"])
def api_delete_showtime(showtime_id: str):
    try:
        if not db_delete_showtime(showtime_id):
            return jsonify({"error": "Showtime not found."}), 404
        return jsonify({"message": f"Showtime {showtime_id} deleted."})
    except Exception as exc:
        logger.exception("Error deleting showtime %s", showtime_id)
        return jsonify({"error": f"Failed to delete showtime: {exc}"}), 500


@app.route("/api/bookings", methods=["GET"])
def api_get_bookings():
    try:
        bookings = db_list_bookings()
        email = request.args.get("email", "").strip().lower()
        booking_id = request.args.get("booking_id", "").strip().upper()
        if email:
            bookings = [
                b for b in bookings if b.get("customer_email", "").lower() == email
            ]
        if booking_id:
            bookings = [
                b for b in bookings if b.get("booking_id", "").upper() == booking_id
            ]
        return jsonify({"bookings": bookings, "count": len(bookings)})
    except Exception as exc:
        logger.exception("Error listing bookings")
        return jsonify({"error": f"Failed to load bookings: {exc}"}), 500


@app.route("/api/bookings", methods=["POST"])
def api_create_booking():
    payload = request.get_json(silent=True) or {}
    showtime_id = str(payload.get("showtime_id", "")).strip()
    customer_name = str(payload.get("customer_name", "")).strip()
    customer_email = str(payload.get("customer_email", "")).strip()
    customer_phone = str(payload.get("customer_phone", "")).strip()
    raw_seats = payload.get("seats", [])

    if not showtime_id or not customer_name or not customer_email:
        return (
            jsonify(
                {
                    "error": "showtime_id, customer_name, and customer_email are required."
                }
            ),
            400,
        )
    if "@" not in customer_email or "." not in customer_email:
        return jsonify({"error": "Please provide a valid email address."}), 400
    if not isinstance(raw_seats, list) or len(raw_seats) == 0:
        return jsonify({"error": "Please select at least one seat."}), 400
    if len(raw_seats) > 10:
        return jsonify({"error": "Maximum 10 seats allowed per booking."}), 400

    seats = sorted({str(s).strip().upper() for s in raw_seats})
    invalid = [s for s in seats if not is_valid_seat_id(s)]
    if invalid:
        return jsonify({"error": f"Invalid seat IDs: {', '.join(invalid)}"}), 400

    showtime = db_get_showtime(showtime_id)
    if not showtime:
        return jsonify({"error": "Showtime not found."}), 404
    movie = db_get_movie(showtime["movie_id"])
    movie_title = movie["title"] if movie else showtime["movie_id"]

    ticket_subtotal = round(sum(get_seat_price(showtime, s) for s in seats), 2)
    convenience_fee = round(CONVENIENCE_FEE_PER_TICKET * len(seats), 2)
    total_amount = round(ticket_subtotal + convenience_fee, 2)

    booking = {
        "booking_id": f"MM-BKG-{uuid.uuid4().hex[:6].upper()}",
        "movie_id": showtime["movie_id"],
        "movie_title": movie_title,
        "showtime_id": showtime_id,
        "theatre_name": showtime["theatre_name"],
        "city": showtime["city"],
        "screen_name": showtime["screen_name"],
        "show_date": showtime["show_date"],
        "show_time": showtime["show_time"],
        "customer_name": customer_name,
        "customer_email": customer_email,
        "customer_phone": customer_phone or "N/A",
        "seats": seats,
        "ticket_subtotal": ticket_subtotal,
        "convenience_fee": convenience_fee,
        "total_amount": total_amount,
        "status": "CONFIRMED",
        "booked_at": utc_now_iso(),
        "cancelled_at": None,
    }

    try:
        saved_booking = db_create_booking(showtime, booking, seats)
        notif = publish_notification(
            event_type="BOOKING_CONFIRMED",
            subject=f"Movie Magic Booking Confirmed - {saved_booking['booking_id']}",
            message=(
                f"Booking {saved_booking['booking_id']} confirmed for {customer_name} "
                f"({customer_email}): {movie_title} at {showtime['theatre_name']} "
                f"({showtime['screen_name']}) on {showtime['show_date']} {showtime['show_time']}. "
                f"Seats: {', '.join(seats)}. Total Paid: ${total_amount:.2f}."
            ),
        )
        return jsonify({"booking": saved_booking, "notification": notif}), 201
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 409
    except Exception as exc:
        logger.exception("Error creating booking")
        return jsonify({"error": f"Failed to complete booking: {exc}"}), 500


@app.route("/api/bookings/<booking_id>/cancel", methods=["POST"])
def api_cancel_booking(booking_id: str):
    try:
        updated = db_cancel_booking(booking_id)
        notif = publish_notification(
            event_type="BOOKING_CANCELLED",
            subject=f"Movie Magic Booking Cancelled - {booking_id}",
            message=(
                f"Booking {booking_id} for {updated['movie_title']} on "
                f"{updated['show_date']} {updated['show_time']} has been cancelled. "
                f"Released seats: {', '.join(updated.get('seats', []))}."
            ),
        )
        return jsonify({"booking": updated, "notification": notif})
    except KeyError:
        return jsonify({"error": "Booking not found."}), 404
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    except Exception as exc:
        logger.exception("Error cancelling booking %s", booking_id)
        return jsonify({"error": f"Failed to cancel booking: {exc}"}), 500


@app.route("/api/notifications", methods=["GET"])
def api_get_notifications():
    if ctx.mode == "demo":
        data = load_demo_data()
        return jsonify(
            {"notifications": data.get("notifications", []), "mode": ctx.mode}
        )
    return jsonify(
        {
            "notifications": [],
            "mode": ctx.mode,
            "info": "In AWS mode, notifications are published directly to Amazon SNS.",
        }
    )


@app.route("/api/notifications/test", methods=["POST"])
def api_test_notification():
    payload = request.get_json(silent=True) or {}
    msg = str(
        payload.get("message")
        or "Test notification from Movie Magic platform."
    ).strip()
    notif = publish_notification(
        event_type="SYSTEM_TEST",
        subject="Movie Magic SNS Test Alert",
        message=msg,
    )
    return jsonify({"notification": notif})


if __name__ == "__main__":
    port = int(os.getenv("PORT", "5000"))
    debug_mode = os.getenv("FLASK_DEBUG", "false").lower() == "true"
    app.run(host="0.0.0.0", port=port, debug=debug_mode)
