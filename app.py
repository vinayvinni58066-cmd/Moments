"""
MOVIE MAGIC: Smart Movie Ticket Booking System
Single-file Flask backend supporting Amazon DynamoDB + Amazon SNS (via IAM Role)
and a persistent Local Demo Mode backed by instance/demo_data.json.
"""

from __future__ import annotations

import json
import logging
import os
import re
import secrets
import threading
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from functools import wraps
from pathlib import Path
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from dotenv import load_dotenv
from flask import (
    Flask,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

# Load non-secret environment variables from .env if present
load_dotenv()

BASE_DIR = Path(__file__).resolve().parent
INSTANCE_DIR = BASE_DIR / "instance"
DEMO_DATA_PATH = INSTANCE_DIR / "demo_data.json"

# ---------------------------------------------------------------------------
# Configuration (non-secret env vars only; AWS auth uses IAM / default chain)
# ---------------------------------------------------------------------------
APP_MODE = os.getenv("APP_MODE", "auto").strip().lower()  # auto | aws | local
AWS_REGION = os.getenv("AWS_REGION", "ap-south-1").strip()
USERS_TABLE = os.getenv("DYNAMODB_USERS_TABLE", "MovieMagic_Users").strip()
MOVIES_TABLE = os.getenv("DYNAMODB_MOVIES_TABLE", "MovieMagic_Movies").strip()
SHOWS_TABLE = os.getenv("DYNAMODB_SHOWS_TABLE", "MovieMagic_Shows").strip()
BOOKINGS_TABLE = os.getenv("DYNAMODB_BOOKINGS_TABLE", "MovieMagic_Bookings").strip()
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "").strip()

CONVENIENCE_FEE_PER_TICKET = 30
SEAT_ROWS = ["A", "B", "C", "D", "E", "F", "G", "H"]
SEATS_PER_ROW = 12
VALID_SEATS = {f"{r}{c}" for r in SEAT_ROWS for c in range(1, SEATS_PER_ROW + 1)}
SUPPORTED_CITIES = ["Mumbai", "Bengaluru", "Delhi", "Hyderabad", "Chennai"]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("movie_magic")

app = Flask(__name__, instance_path=str(INSTANCE_DIR))
app.secret_key = os.getenv("FLASK_SECRET_KEY") or secrets.token_hex(32)
app.config["JSON_SORT_KEYS"] = False


# ---------------------------------------------------------------------------
# Utility helpers
# ---------------------------------------------------------------------------
def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def seat_tier(seat_id: str) -> str:
    row = seat_id[0].upper()
    if row in ("A", "B"):
        return "vip"
    if row in ("C", "D", "E"):
        return "premium"
    return "regular"


def calculate_booking_total(show: dict[str, Any], seats: list[str]) -> dict[str, int]:
    ticket_subtotal = 0
    for s in seats:
        tier = seat_tier(s)
        if tier == "vip":
            ticket_subtotal += int(show["price_vip"])
        elif tier == "premium":
            ticket_subtotal += int(show["price_premium"])
        else:
            ticket_subtotal += int(show["price_regular"])
    convenience_fee = CONVENIENCE_FEE_PER_TICKET * len(seats)
    return {
        "ticket_subtotal": ticket_subtotal,
        "convenience_fee": convenience_fee,
        "total_amount": ticket_subtotal + convenience_fee,
    }


def _to_python(obj: Any) -> Any:
    """Recursively convert DynamoDB Decimal values to int/float."""
    if isinstance(obj, list):
        return [_to_python(v) for v in obj]
    if isinstance(obj, dict):
        return {k: _to_python(v) for k, v in obj.items()}
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    return obj


def _to_dynamodb(obj: Any) -> Any:
    """Recursively convert float values to Decimal for DynamoDB."""
    if isinstance(obj, list):
        return [_to_dynamodb(v) for v in obj]
    if isinstance(obj, dict):
        return {k: _to_dynamodb(v) for k, v in obj.items()}
    if isinstance(obj, float):
        return Decimal(str(obj))
    return obj


def _seed_demo_data() -> dict[str, Any]:
    """Generate realistic Movie Magic sample data for local demo mode."""
    today = datetime.now().date()
    d0 = today.strftime("%Y-%m-%d")
    d1 = (today + timedelta(days=1)).strftime("%Y-%m-%d")
    d2 = (today + timedelta(days=2)).strftime("%Y-%m-%d")

    users = [
        {
            "user_id": "usr-demo-user",
            "name": "Alex Rivera",
            "email": "alex@moviemagic.io",
            "phone": "+91-9876543210",
            "city": "Bengaluru",
            "role": "user",
            "password_hash": generate_password_hash("Movie@123"),
            "created_at": utc_now_iso(),
        },
        {
            "user_id": "usr-demo-admin",
            "name": "Priya Nair (Admin)",
            "email": "admin@moviemagic.io",
            "phone": "+91-9811122233",
            "city": "Mumbai",
            "role": "admin",
            "password_hash": generate_password_hash("Admin@123"),
            "created_at": utc_now_iso(),
        },
    ]

    movies = [
        {
            "movie_id": "mov-interstellar-odyssey",
            "title": "Interstellar Odyssey",
            "genre": "Sci-Fi",
            "language": "English",
            "duration_mins": 164,
            "rating": 9.1,
            "certificate": "UA",
            "release_date": "2026-12-11",
            "poster_url": "/static/images/poster_scifi.svg",
            "synopsis": "When Earth's orbital relay begins to fail, a crew of astrophysicists pilots an experimental wormhole craft across uncharted galaxies to secure humanity's next home.",
            "cast": "Aarav Mehta, Elena Vance, Marcus Sterling, Mei Lin",
            "cities": ["Mumbai", "Bengaluru", "Delhi", "Hyderabad", "Chennai"],
            "featured": True,
        },
        {
            "movie_id": "mov-neon-horizon",
            "title": "Neon Horizon",
            "genre": "Action",
            "language": "English",
            "duration_mins": 138,
            "rating": 8.6,
            "certificate": "UA",
            "release_date": "2026-12-18",
            "poster_url": "/static/images/poster_action.svg",
            "synopsis": "An ex-cybersecurity operative races through rain-soaked Neo-Mumbai to stop a rogue syndicate from hijacking the city's autonomous transit grid.",
            "cast": "Kabir Kapoor, Zoe Saldana-Cruz, Vikram Rao",
            "cities": ["Mumbai", "Bengaluru", "Delhi", "Hyderabad"],
            "featured": True,
        },
        {
            "movie_id": "mov-echoes-monsoon",
            "title": "Echoes of Monsoon",
            "genre": "Drama",
            "language": "Hindi",
            "duration_mins": 145,
            "rating": 8.8,
            "certificate": "U",
            "release_date": "2026-12-04",
            "poster_url": "/static/images/poster_drama.svg",
            "synopsis": "Across three rainy seasons in coastal Konkan, a classically trained violinist and an architect rebuild a heritage theatre and rediscover their shared past.",
            "cast": "Rohan Deshmukh, Ananya Sen, Naseer Khan",
            "cities": ["Mumbai", "Delhi", "Bengaluru"],
            "featured": False,
        },
        {
            "movie_id": "mov-midnight-heist",
            "title": "The Midnight Heist",
            "genre": "Thriller",
            "language": "Hindi",
            "duration_mins": 132,
            "rating": 8.4,
            "certificate": "UA",
            "release_date": "2026-12-15",
            "poster_url": "/static/images/poster_thriller.svg",
            "synopsis": "Inside a locked reserve vault during a city-wide blackout, four strangers realize their flawless heist was orchestrated by someone already inside the room.",
            "cast": "Siddharth Verma, Tara Malhotra, Arjun Bose",
            "cities": ["Mumbai", "Bengaluru", "Delhi", "Hyderabad", "Chennai"],
            "featured": True,
        },
        {
            "movie_id": "mov-cybernetic-dawn",
            "title": "Cybernetic Dawn",
            "genre": "Animation",
            "language": "Tamil",
            "duration_mins": 118,
            "rating": 8.9,
            "certificate": "U",
            "release_date": "2026-12-20",
            "poster_url": "/static/images/poster_animation.svg",
            "synopsis": "A curious maintenance bot in a floating solar city teams up with a young inventor to restore the lost melody that powers their skyward turbines.",
            "cast": "Karthik Subramanian, Nithya Menon, Prakash Raj",
            "cities": ["Chennai", "Bengaluru", "Hyderabad"],
            "featured": False,
        },
        {
            "movie_id": "mov-laugh-track",
            "title": "Laugh Track",
            "genre": "Comedy",
            "language": "Telugu",
            "duration_mins": 126,
            "rating": 8.2,
            "certificate": "U",
            "release_date": "2026-12-12",
            "poster_url": "/static/images/poster_comedy.svg",
            "synopsis": "Two rival wedding planners accidentally book the exact same palace for two rival families, sparking a weekend of hilarious disguises and chaos.",
            "cast": "Vijay Krishna, Rashmika Rao, Vennela Kishore",
            "cities": ["Hyderabad", "Bengaluru", "Chennai"],
            "featured": False,
        },
    ]

    shows = [
        {
            "show_id": "shw-101",
            "movie_id": "mov-interstellar-odyssey",
            "theatre_name": "PVR IMAX Vega City",
            "city": "Bengaluru",
            "screen_name": "IMAX Laser 1",
            "show_date": d0,
            "show_time": "18:30",
            "price_regular": 260,
            "price_premium": 380,
            "price_vip": 550,
            "booked_seats": ["A5", "A6", "C4", "C5", "D7", "D8", "F1"],
            "total_seats": 96,
        },
        {
            "show_id": "shw-102",
            "movie_id": "mov-interstellar-odyssey",
            "theatre_name": "INOX Garuda Mall",
            "city": "Bengaluru",
            "screen_name": "Insignia 2",
            "show_date": d0,
            "show_time": "21:15",
            "price_regular": 240,
            "price_premium": 350,
            "price_vip": 500,
            "booked_seats": ["B3", "B4", "E6", "E7"],
            "total_seats": 96,
        },
        {
            "show_id": "shw-103",
            "movie_id": "mov-interstellar-odyssey",
            "theatre_name": "PVR ICON Phoenix",
            "city": "Mumbai",
            "screen_name": "IMAX 1",
            "show_date": d0,
            "show_time": "19:00",
            "price_regular": 290,
            "price_premium": 420,
            "price_vip": 600,
            "booked_seats": ["A1", "A2", "D5", "D6"],
            "total_seats": 96,
        },
        {
            "show_id": "shw-104",
            "movie_id": "mov-interstellar-odyssey",
            "theatre_name": "PVR Director's Cut",
            "city": "Delhi",
            "screen_name": "Audi 1",
            "show_date": d1,
            "show_time": "20:00",
            "price_regular": 280,
            "price_premium": 400,
            "price_vip": 580,
            "booked_seats": ["C6", "C7"],
            "total_seats": 96,
        },
        {
            "show_id": "shw-201",
            "movie_id": "mov-neon-horizon",
            "theatre_name": "Cinepolis Orion",
            "city": "Bengaluru",
            "screen_name": "4DX Screen",
            "show_date": d0,
            "show_time": "17:45",
            "price_regular": 250,
            "price_premium": 360,
            "price_vip": 520,
            "booked_seats": ["C3", "C4", "F5", "F6"],
            "total_seats": 96,
        },
        {
            "show_id": "shw-202",
            "movie_id": "mov-neon-horizon",
            "theatre_name": "INOX Nariman Point",
            "city": "Mumbai",
            "screen_name": "Laserplex 3",
            "show_date": d1,
            "show_time": "20:30",
            "price_regular": 270,
            "price_premium": 390,
            "price_vip": 560,
            "booked_seats": ["B5", "B6"],
            "total_seats": 96,
        },
        {
            "show_id": "shw-301",
            "movie_id": "mov-echoes-monsoon",
            "theatre_name": "PVR Juhu",
            "city": "Mumbai",
            "screen_name": "Audi 2",
            "show_date": d0,
            "show_time": "16:15",
            "price_regular": 220,
            "price_premium": 320,
            "price_vip": 460,
            "booked_seats": ["D4", "D5"],
            "total_seats": 96,
        },
        {
            "show_id": "shw-401",
            "movie_id": "mov-midnight-heist",
            "theatre_name": "PVR Forum Nexus",
            "city": "Bengaluru",
            "screen_name": "Gold Class",
            "show_date": d1,
            "show_time": "21:45",
            "price_regular": 240,
            "price_premium": 350,
            "price_vip": 510,
            "booked_seats": ["A4", "A5", "E8"],
            "total_seats": 96,
        },
        {
            "show_id": "shw-402",
            "movie_id": "mov-midnight-heist",
            "theatre_name": "AMB Cinemas",
            "city": "Hyderabad",
            "screen_name": "Screen 1",
            "show_date": d0,
            "show_time": "19:30",
            "price_regular": 210,
            "price_premium": 310,
            "price_vip": 450,
            "booked_seats": ["C8", "C9"],
            "total_seats": 96,
        },
        {
            "show_id": "shw-501",
            "movie_id": "mov-cybernetic-dawn",
            "theatre_name": "Sathyam Cinemas",
            "city": "Chennai",
            "screen_name": "Main Screen",
            "show_date": d0,
            "show_time": "15:30",
            "price_regular": 190,
            "price_premium": 280,
            "price_vip": 420,
            "booked_seats": ["B1", "B2", "D3"],
            "total_seats": 96,
        },
        {
            "show_id": "shw-601",
            "movie_id": "mov-laugh-track",
            "theatre_name": "Prasads Multiplex",
            "city": "Hyderabad",
            "screen_name": "Audi 4",
            "show_date": d2,
            "show_time": "18:00",
            "price_regular": 200,
            "price_premium": 290,
            "price_vip": 430,
            "booked_seats": ["F3", "F4"],
            "total_seats": 96,
        },
    ]

    bookings = [
        {
            "booking_id": "MM-842910",
            "user_id": "usr-demo-user",
            "user_email": "alex@moviemagic.io",
            "user_name": "Alex Rivera",
            "show_id": "shw-101",
            "movie_id": "mov-interstellar-odyssey",
            "movie_title": "Interstellar Odyssey",
            "theatre_name": "PVR IMAX Vega City",
            "screen_name": "IMAX Laser 1",
            "city": "Bengaluru",
            "show_date": d0,
            "show_time": "18:30",
            "seats": ["C4", "C5"],
            "ticket_subtotal": 760,
            "convenience_fee": 60,
            "total_amount": 820,
            "status": "CONFIRMED",
            "sns_message_id": "sim-sns-init-842910",
            "created_at": utc_now_iso(),
            "updated_at": utc_now_iso(),
        }
    ]

    notifications = [
        {
            "notification_id": "sim-sns-init-842910",
            "event_type": "BOOKING_CONFIRMED",
            "recipient_email": "alex@moviemagic.io",
            "subject": "Movie Magic Booking Confirmed: Interstellar Odyssey (MM-842910)",
            "message": "Hi Alex Rivera, your booking MM-842910 for Interstellar Odyssey at PVR IMAX Vega City (Bengaluru) on "
            + d0
            + " at 18:30 is CONFIRMED. Seats: C4, C5. Total Paid: Rs. 820.",
            "channel": "LOCAL_SNS_SIMULATION",
            "status": "DELIVERED",
            "timestamp": utc_now_iso(),
        }
    ]

    return {
        "users": users,
        "movies": movies,
        "shows": shows,
        "bookings": bookings,
        "notifications": notifications,
    }


# ---------------------------------------------------------------------------
# Local Demo Storage Backend (instance/demo_data.json)
# ---------------------------------------------------------------------------
class LocalDemoStore:
    mode = "local_demo"

    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = threading.RLock()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if not self.path.exists():
            self._write(_seed_demo_data())

    def _read(self) -> dict[str, Any]:
        with self._lock:
            if not self.path.exists():
                data = _seed_demo_data()
                self._write(data)
                return data
            with self.path.open("r", encoding="utf-8") as fh:
                return json.load(fh)

    def _write(self, data: dict[str, Any]) -> None:
        with self._lock:
            tmp_path = self.path.with_suffix(".tmp")
            with tmp_path.open("w", encoding="utf-8") as fh:
                json.dump(data, fh, indent=2)
            os.replace(tmp_path, self.path)

    # Users
    def get_user_by_email(self, email: str) -> dict[str, Any] | None:
        data = self._read()
        email_lower = email.strip().lower()
        for u in data["users"]:
            if u["email"].lower() == email_lower:
                return u
        return None

    def get_user_by_id(self, user_id: str) -> dict[str, Any] | None:
        data = self._read()
        for u in data["users"]:
            if u["user_id"] == user_id:
                return u
        return None

    def create_user(self, user: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            data = self._read()
            data["users"].append(user)
            self._write(data)
            return user

    # Movies
    def list_movies(self) -> list[dict[str, Any]]:
        return self._read()["movies"]

    def get_movie(self, movie_id: str) -> dict[str, Any] | None:
        for m in self._read()["movies"]:
            if m["movie_id"] == movie_id:
                return m
        return None

    def create_movie(self, movie: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            data = self._read()
            data["movies"].append(movie)
            self._write(data)
            return movie

    def update_movie(self, movie_id: str, updates: dict[str, Any]) -> dict[str, Any] | None:
        with self._lock:
            data = self._read()
            for idx, m in enumerate(data["movies"]):
                if m["movie_id"] == movie_id:
                    data["movies"][idx] = {**m, **updates, "movie_id": movie_id}
                    self._write(data)
                    return data["movies"][idx]
            return None

    def delete_movie(self, movie_id: str) -> bool:
        with self._lock:
            data = self._read()
            before = len(data["movies"])
            data["movies"] = [m for m in data["movies"] if m["movie_id"] != movie_id]
            if len(data["movies"]) == before:
                return False
            data["shows"] = [s for s in data["shows"] if s["movie_id"] != movie_id]
            self._write(data)
            return True

    # Shows
    def list_shows(self) -> list[dict[str, Any]]:
        return self._read()["shows"]

    def get_show(self, show_id: str) -> dict[str, Any] | None:
        for s in self._read()["shows"]:
            if s["show_id"] == show_id:
                return s
        return None

    def create_show(self, show: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            data = self._read()
            data["shows"].append(show)
            self._write(data)
            return show

    def delete_show(self, show_id: str) -> bool:
        with self._lock:
            data = self._read()
            before = len(data["shows"])
            data["shows"] = [s for s in data["shows"] if s["show_id"] != show_id]
            if len(data["shows"]) == before:
                return False
            self._write(data)
            return True

    # Bookings + Seat Locking
    def create_booking(
        self, show_id: str, seats: list[str], booking: dict[str, Any]
    ) -> dict[str, Any]:
        with self._lock:
            data = self._read()
            target_show = None
            for s in data["shows"]:
                if s["show_id"] == show_id:
                    target_show = s
                    break
            if not target_show:
                raise LookupError("Show not found.")
            already_booked = set(target_show.get("booked_seats", []))
            conflicts = sorted(already_booked.intersection(seats))
            if conflicts:
                raise ValueError(
                    f"Seats already booked: {', '.join(conflicts)}. Please pick other seats."
                )
            target_show["booked_seats"] = sorted(already_booked.union(seats))
            data["bookings"].insert(0, booking)
            self._write(data)
            return booking

    def list_bookings(self, user_id: str | None = None) -> list[dict[str, Any]]:
        bookings = self._read()["bookings"]
        if user_id:
            return [b for b in bookings if b["user_id"] == user_id]
        return bookings

    def get_booking(self, booking_id: str) -> dict[str, Any] | None:
        for b in self._read()["bookings"]:
            if b["booking_id"] == booking_id:
                return b
        return None

    def cancel_booking(self, booking_id: str) -> dict[str, Any]:
        with self._lock:
            data = self._read()
            target_booking = None
            for b in data["bookings"]:
                if b["booking_id"] == booking_id:
                    target_booking = b
                    break
            if not target_booking:
                raise LookupError("Booking not found.")
            if target_booking["status"] == "CANCELLED":
                raise ValueError("Booking is already cancelled.")

            target_booking["status"] = "CANCELLED"
            target_booking["updated_at"] = utc_now_iso()

            for s in data["shows"]:
                if s["show_id"] == target_booking["show_id"]:
                    released = set(target_booking["seats"])
                    s["booked_seats"] = [
                        seat for seat in s.get("booked_seats", []) if seat not in released
                    ]
                    break

            self._write(data)
            return target_booking

    # SNS Notification Simulation
    def send_notification(
        self, event_type: str, recipient_email: str, subject: str, message: str
    ) -> str:
        msg_id = f"sim-sns-{uuid.uuid4().hex[:10]}"
        entry = {
            "notification_id": msg_id,
            "event_type": event_type,
            "recipient_email": recipient_email,
            "subject": subject,
            "message": message,
            "channel": "LOCAL_SNS_SIMULATION",
            "status": "DELIVERED",
            "timestamp": utc_now_iso(),
        }
        with self._lock:
            data = self._read()
            data.setdefault("notifications", []).insert(0, entry)
            data["notifications"] = data["notifications"][:50]
            self._write(data)
        logger.info("[LOCAL SNS SIMULATION] %s -> %s | %s", event_type, recipient_email, subject)
        return msg_id

    def list_notifications(self, recipient_email: str | None = None) -> list[dict[str, Any]]:
        notes = self._read().get("notifications", [])
        if recipient_email:
            return [n for n in notes if n["recipient_email"].lower() == recipient_email.lower()]
        return notes


# ---------------------------------------------------------------------------
# AWS DynamoDB + SNS Storage Backend (IAM Role / Default Credential Chain)
# ---------------------------------------------------------------------------
class AWSDataStore:
    mode = "aws"

    def __init__(self) -> None:
        session_boto = boto3.Session(region_name=AWS_REGION)
        self.dynamodb = session_boto.resource("dynamodb")
        self.sns = session_boto.client("sns")
        self.users_table = self.dynamodb.Table(USERS_TABLE)
        self.movies_table = self.dynamodb.Table(MOVIES_TABLE)
        self.shows_table = self.dynamodb.Table(SHOWS_TABLE)
        self.bookings_table = self.dynamodb.Table(BOOKINGS_TABLE)
        self._recent_notifications: list[dict[str, Any]] = []

    def verify_connectivity(self) -> None:
        # Lightweight check using IAM credentials; raises if unavailable
        self.movies_table.load()

    # Users
    def get_user_by_email(self, email: str) -> dict[str, Any] | None:
        resp = self.users_table.scan(
            FilterExpression="email = :e",
            ExpressionAttributeValues={":e": email.strip().lower()},
        )
        items = resp.get("Items", [])
        return _to_python(items[0]) if items else None

    def get_user_by_id(self, user_id: str) -> dict[str, Any] | None:
        resp = self.users_table.get_item(Key={"user_id": user_id})
        item = resp.get("Item")
        return _to_python(item) if item else None

    def create_user(self, user: dict[str, Any]) -> dict[str, Any]:
        self.users_table.put_item(Item=_to_dynamodb(user))
        return user

    # Movies
    def list_movies(self) -> list[dict[str, Any]]:
        resp = self.movies_table.scan()
        return _to_python(resp.get("Items", []))

    def get_movie(self, movie_id: str) -> dict[str, Any] | None:
        resp = self.movies_table.get_item(Key={"movie_id": movie_id})
        item = resp.get("Item")
        return _to_python(item) if item else None

    def create_movie(self, movie: dict[str, Any]) -> dict[str, Any]:
        self.movies_table.put_item(Item=_to_dynamodb(movie))
        return movie

    def update_movie(self, movie_id: str, updates: dict[str, Any]) -> dict[str, Any] | None:
        existing = self.get_movie(movie_id)
        if not existing:
            return None
        merged = {**existing, **updates, "movie_id": movie_id}
        self.movies_table.put_item(Item=_to_dynamodb(merged))
        return merged

    def delete_movie(self, movie_id: str) -> bool:
        existing = self.get_movie(movie_id)
        if not existing:
            return False
        self.movies_table.delete_item(Key={"movie_id": movie_id})
        return True

    # Shows
    def list_shows(self) -> list[dict[str, Any]]:
        resp = self.shows_table.scan()
        return _to_python(resp.get("Items", []))

    def get_show(self, show_id: str) -> dict[str, Any] | None:
        resp = self.shows_table.get_item(Key={"show_id": show_id})
        item = resp.get("Item")
        return _to_python(item) if item else None

    def create_show(self, show: dict[str, Any]) -> dict[str, Any]:
        self.shows_table.put_item(Item=_to_dynamodb(show))
        return show

    def delete_show(self, show_id: str) -> bool:
        existing = self.get_show(show_id)
        if not existing:
            return False
        self.shows_table.delete_item(Key={"show_id": show_id})
        return True

    # Bookings
    def create_booking(
        self, show_id: str, seats: list[str], booking: dict[str, Any]
    ) -> dict[str, Any]:
        show = self.get_show(show_id)
        if not show:
            raise LookupError("Show not found.")
        already_booked = set(show.get("booked_seats", []))
        conflicts = sorted(already_booked.intersection(seats))
        if conflicts:
            raise ValueError(
                f"Seats already booked: {', '.join(conflicts)}. Please pick other seats."
            )
        updated_seats = sorted(already_booked.union(seats))
        self.shows_table.update_item(
            Key={"show_id": show_id},
            UpdateExpression="SET booked_seats = :bs",
            ExpressionAttributeValues={":bs": updated_seats},
        )
        self.bookings_table.put_item(Item=_to_dynamodb(booking))
        return booking

    def list_bookings(self, user_id: str | None = None) -> list[dict[str, Any]]:
        if user_id:
            resp = self.bookings_table.scan(
                FilterExpression="user_id = :uid",
                ExpressionAttributeValues={":uid": user_id},
            )
        else:
            resp = self.bookings_table.scan()
        items = _to_python(resp.get("Items", []))
        items.sort(key=lambda b: b.get("created_at", ""), reverse=True)
        return items

    def get_booking(self, booking_id: str) -> dict[str, Any] | None:
        resp = self.bookings_table.get_item(Key={"booking_id": booking_id})
        item = resp.get("Item")
        return _to_python(item) if item else None

    def cancel_booking(self, booking_id: str) -> dict[str, Any]:
        booking = self.get_booking(booking_id)
        if not booking:
            raise LookupError("Booking not found.")
        if booking["status"] == "CANCELLED":
            raise ValueError("Booking is already cancelled.")

        now = utc_now_iso()
        self.bookings_table.update_item(
            Key={"booking_id": booking_id},
            UpdateExpression="SET #st = :st, updated_at = :u",
            ExpressionAttributeNames={"#st": "status"},
            ExpressionAttributeValues={":st": "CANCELLED", ":u": now},
        )
        show = self.get_show(booking["show_id"])
        if show:
            released = set(booking["seats"])
            remaining = [s for s in show.get("booked_seats", []) if s not in released]
            self.shows_table.update_item(
                Key={"show_id": booking["show_id"]},
                UpdateExpression="SET booked_seats = :bs",
                ExpressionAttributeValues={":bs": remaining},
            )
        booking["status"] = "CANCELLED"
        booking["updated_at"] = now
        return booking

    # SNS Notifications
    def send_notification(
        self, event_type: str, recipient_email: str, subject: str, message: str
    ) -> str:
        if not SNS_TOPIC_ARN:
            logger.warning("SNS_TOPIC_ARN not set; skipping real SNS publish.")
            return "sns-topic-not-configured"
        resp = self.sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject[:100],
            Message=message,
            MessageAttributes={
                "event_type": {"DataType": "String", "StringValue": event_type},
                "recipient_email": {"DataType": "String", "StringValue": recipient_email},
            },
        )
        msg_id = resp.get("MessageId", "sns-published")
        self._recent_notifications.insert(
            0,
            {
                "notification_id": msg_id,
                "event_type": event_type,
                "recipient_email": recipient_email,
                "subject": subject,
                "message": message,
                "channel": "AMAZON_SNS",
                "status": "PUBLISHED",
                "timestamp": utc_now_iso(),
            },
        )
        self._recent_notifications = self._recent_notifications[:50]
        return msg_id

    def list_notifications(self, recipient_email: str | None = None) -> list[dict[str, Any]]:
        if recipient_email:
            return [
                n
                for n in self._recent_notifications
                if n["recipient_email"].lower() == recipient_email.lower()
            ]
        return self._recent_notifications


def init_store() -> LocalDemoStore | AWSDataStore:
    if APP_MODE == "local":
        logger.info("Starting Movie Magic in LOCAL DEMO mode (APP_MODE=local).")
        return LocalDemoStore(DEMO_DATA_PATH)

    if APP_MODE == "aws":
        aws_store = AWSDataStore()
        aws_store.verify_connectivity()
        logger.info("Starting Movie Magic in AWS mode (DynamoDB + SNS).")
        return aws_store

    # auto mode: try AWS IAM / DynamoDB first, fall back cleanly to local demo
    try:
        aws_store = AWSDataStore()
        aws_store.verify_connectivity()
        logger.info("AWS DynamoDB verified via IAM/default chain. Running in AWS mode.")
        return aws_store
    except (NoCredentialsError, ClientError, BotoCoreError, Exception) as exc:
        logger.info("AWS unavailable (%s). Using Local Demo Mode (%s).", exc, DEMO_DATA_PATH)
        return LocalDemoStore(DEMO_DATA_PATH)


store = init_store()


# ---------------------------------------------------------------------------
# Auth helpers & decorators
# ---------------------------------------------------------------------------
def current_user() -> dict[str, Any] | None:
    uid = session.get("user_id")
    if not uid:
        return None
    user = store.get_user_by_id(uid)
    if not user:
        session.clear()
        return None
    return {k: v for k, v in user.items() if k != "password_hash"}


def login_required_api(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = current_user()
        if not user:
            return jsonify({"error": "Authentication required. Please sign in."}), 401
        return fn(*args, **kwargs)

    return wrapper


def admin_required_api(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = current_user()
        if not user:
            return jsonify({"error": "Authentication required."}), 401
        if user.get("role") != "admin":
            return jsonify({"error": "Admin privileges required."}), 403
        return fn(*args, **kwargs)

    return wrapper


# ---------------------------------------------------------------------------
# Page Routes (HTML Templates)
# ---------------------------------------------------------------------------
@app.route("/")
def index():
    return render_template("index.html", user=current_user(), app_mode=store.mode)


@app.route("/movie/<movie_id>")
def movie_detail_page(movie_id: str):
    movie = store.get_movie(movie_id)
    if not movie:
        return render_template("index.html", user=current_user(), app_mode=store.mode, error="Movie not found."), 404
    return render_template("movie_detail.html", movie=movie, user=current_user(), app_mode=store.mode)


@app.route("/book/<show_id>")
def seat_selection_page(show_id: str):
    show = store.get_show(show_id)
    if not show:
        return redirect(url_for("index"))
    movie = store.get_movie(show["movie_id"])
    return render_template(
        "seat_selection.html",
        show=show,
        movie=movie,
        user=current_user(),
        app_mode=store.mode,
        convenience_fee=CONVENIENCE_FEE_PER_TICKET,
    )


@app.route("/bookings")
def bookings_page():
    return render_template("bookings.html", user=current_user(), app_mode=store.mode)


@app.route("/login")
def login_page():
    if current_user():
        return redirect(url_for("index"))
    return render_template("auth.html", mode="login", user=None, app_mode=store.mode)


@app.route("/register")
def register_page():
    if current_user():
        return redirect(url_for("index"))
    return render_template("auth.html", mode="register", user=None, app_mode=store.mode)


@app.route("/logout")
def logout_page():
    session.clear()
    return redirect(url_for("index"))


@app.route("/admin")
def admin_page():
    return render_template("admin.html", user=current_user(), app_mode=store.mode)


# ---------------------------------------------------------------------------
# REST API Endpoints
# ---------------------------------------------------------------------------
@app.route("/api/health", methods=["GET"])
def api_health():
    return jsonify(
        {
            "status": "ok",
            "service": "Movie Magic Booking API",
            "mode": store.mode,
            "region": AWS_REGION,
            "timestamp": utc_now_iso(),
        }
    )


@app.route("/api/cities", methods=["GET"])
def api_cities():
    return jsonify({"cities": SUPPORTED_CITIES})


# --- Authentication ---
@app.route("/api/auth/register", methods=["POST"])
def api_register():
    payload = request.get_json(silent=True) or {}
    name = (payload.get("name") or "").strip()
    email = (payload.get("email") or "").strip().lower()
    password = payload.get("password") or ""
    phone = (payload.get("phone") or "").strip()
    city = (payload.get("city") or "Bengaluru").strip()

    if len(name) < 2:
        return jsonify({"error": "Full name must be at least 2 characters."}), 400
    if not re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", email):
        return jsonify({"error": "Please enter a valid email address."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters."}), 400

    if store.get_user_by_email(email):
        return jsonify({"error": "An account with this email already exists."}), 409

    user = {
        "user_id": f"usr-{uuid.uuid4().hex[:10]}",
        "name": name,
        "email": email,
        "phone": phone,
        "city": city if city in SUPPORTED_CITIES else "Bengaluru",
        "role": "user",
        "password_hash": generate_password_hash(password),
        "created_at": utc_now_iso(),
    }
    store.create_user(user)
    session["user_id"] = user["user_id"]
    safe_user = {k: v for k, v in user.items() if k != "password_hash"}
    return jsonify({"message": "Account created successfully.", "user": safe_user}), 201


@app.route("/api/auth/login", methods=["POST"])
def api_login():
    payload = request.get_json(silent=True) or {}
    email = (payload.get("email") or "").strip().lower()
    password = payload.get("password") or ""

    if not email or not password:
        return jsonify({"error": "Email and password are required."}), 400

    user = store.get_user_by_email(email)
    if not user or not check_password_hash(user["password_hash"], password):
        return jsonify({"error": "Invalid email or password."}), 401

    session["user_id"] = user["user_id"]
    safe_user = {k: v for k, v in user.items() if k != "password_hash"}
    return jsonify({"message": "Signed in successfully.", "user": safe_user})


@app.route("/api/auth/logout", methods=["POST"])
def api_logout():
    session.clear()
    return jsonify({"message": "Signed out."})


@app.route("/api/auth/me", methods=["GET"])
def api_me():
    user = current_user()
    if not user:
        return jsonify({"authenticated": False, "user": None})
    return jsonify({"authenticated": True, "user": user})


# --- Movies ---
@app.route("/api/movies", methods=["GET"])
def api_list_movies():
    city = (request.args.get("city") or "").strip()
    genre = (request.args.get("genre") or "").strip()
    language = (request.args.get("language") or "").strip()
    query = (request.args.get("q") or "").strip().lower()

    movies = store.list_movies()
    if city and city.lower() != "all":
        movies = [m for m in movies if city in m.get("cities", [])]
    if genre and genre.lower() != "all":
        movies = [m for m in movies if m.get("genre", "").lower() == genre.lower()]
    if language and language.lower() != "all":
        movies = [m for m in movies if m.get("language", "").lower() == language.lower()]
    if query:
        movies = [
            m
            for m in movies
            if query in m.get("title", "").lower()
            or query in m.get("genre", "").lower()
            or query in m.get("cast", "").lower()
        ]
    return jsonify({"movies": movies, "count": len(movies)})


@app.route("/api/movies/<movie_id>", methods=["GET"])
def api_get_movie(movie_id: str):
    movie = store.get_movie(movie_id)
    if not movie:
        return jsonify({"error": "Movie not found."}), 404
    shows = [s for s in store.list_shows() if s["movie_id"] == movie_id]
    return jsonify({"movie": movie, "shows": shows})


@app.route("/api/movies", methods=["POST"])
@admin_required_api
def api_create_movie():
    payload = request.get_json(silent=True) or {}
    title = (payload.get("title") or "").strip()
    genre = (payload.get("genre") or "").strip()
    language = (payload.get("language") or "").strip()
    if not title or not genre or not language:
        return jsonify({"error": "Title, genre, and language are required."}), 400

    try:
        duration_mins = int(payload.get("duration_mins") or 120)
        rating = float(payload.get("rating") or 8.0)
    except (TypeError, ValueError):
        return jsonify({"error": "Duration and rating must be numeric."}), 400

    cities = payload.get("cities") or SUPPORTED_CITIES
    if isinstance(cities, str):
        cities = [c.strip() for c in cities.split(",") if c.strip()]

    poster_map = {
        "sci-fi": "/static/images/poster_scifi.svg",
        "action": "/static/images/poster_action.svg",
        "drama": "/static/images/poster_drama.svg",
        "thriller": "/static/images/poster_thriller.svg",
        "animation": "/static/images/poster_animation.svg",
        "comedy": "/static/images/poster_comedy.svg",
    }
    movie = {
        "movie_id": f"mov-{uuid.uuid4().hex[:8]}",
        "title": title,
        "genre": genre,
        "language": language,
        "duration_mins": duration_mins,
        "rating": round(rating, 1),
        "certificate": (payload.get("certificate") or "UA").strip(),
        "release_date": (payload.get("release_date") or datetime.now().strftime("%Y-%m-%d")).strip(),
        "poster_url": (payload.get("poster_url") or poster_map.get(genre.lower(), "/static/images/poster_scifi.svg")).strip(),
        "synopsis": (payload.get("synopsis") or "Now showing in theatres near you.").strip(),
        "cast": (payload.get("cast") or "Featured Ensemble Cast").strip(),
        "cities": cities,
        "featured": bool(payload.get("featured", False)),
    }
    store.create_movie(movie)
    return jsonify({"message": "Movie added successfully.", "movie": movie}), 201


@app.route("/api/movies/<movie_id>", methods=["PUT"])
@admin_required_api
def api_update_movie(movie_id: str):
    payload = request.get_json(silent=True) or {}
    updated = store.update_movie(movie_id, payload)
    if not updated:
        return jsonify({"error": "Movie not found."}), 404
    return jsonify({"message": "Movie updated.", "movie": updated})


@app.route("/api/movies/<movie_id>", methods=["DELETE"])
@admin_required_api
def api_delete_movie(movie_id: str):
    if not store.delete_movie(movie_id):
        return jsonify({"error": "Movie not found."}), 404
    return jsonify({"message": "Movie deleted."})


# --- Shows ---
@app.route("/api/shows", methods=["GET"])
def api_list_shows():
    movie_id = (request.args.get("movie_id") or "").strip()
    city = (request.args.get("city") or "").strip()
    date = (request.args.get("date") or "").strip()

    shows = store.list_shows()
    if movie_id:
        shows = [s for s in shows if s["movie_id"] == movie_id]
    if city and city.lower() != "all":
        shows = [s for s in shows if s["city"].lower() == city.lower()]
    if date:
        shows = [s for s in shows if s["show_date"] == date]
    return jsonify({"shows": shows})


@app.route("/api/shows/<show_id>", methods=["GET"])
def api_get_show(show_id: str):
    show = store.get_show(show_id)
    if not show:
        return jsonify({"error": "Show not found."}), 404
    movie = store.get_movie(show["movie_id"])
    return jsonify(
        {
            "show": show,
            "movie": movie,
            "rows": SEAT_ROWS,
            "seats_per_row": SEATS_PER_ROW,
            "convenience_fee": CONVENIENCE_FEE_PER_TICKET,
        }
    )


@app.route("/api/shows", methods=["POST"])
@admin_required_api
def api_create_show():
    payload = request.get_json(silent=True) or {}
    movie_id = (payload.get("movie_id") or "").strip()
    theatre_name = (payload.get("theatre_name") or "").strip()
    city = (payload.get("city") or "").strip()
    show_date = (payload.get("show_date") or "").strip()
    show_time = (payload.get("show_time") or "").strip()

    if not all([movie_id, theatre_name, city, show_date, show_time]):
        return jsonify({"error": "movie_id, theatre_name, city, show_date, and show_time are required."}), 400
    if not store.get_movie(movie_id):
        return jsonify({"error": "Referenced movie_id does not exist."}), 404

    show = {
        "show_id": f"shw-{uuid.uuid4().hex[:8]}",
        "movie_id": movie_id,
        "theatre_name": theatre_name,
        "city": city,
        "screen_name": (payload.get("screen_name") or "Screen 1").strip(),
        "show_date": show_date,
        "show_time": show_time,
        "price_regular": int(payload.get("price_regular") or 220),
        "price_premium": int(payload.get("price_premium") or 340),
        "price_vip": int(payload.get("price_vip") or 500),
        "booked_seats": [],
        "total_seats": len(VALID_SEATS),
    }
    store.create_show(show)
    return jsonify({"message": "Show scheduled successfully.", "show": show}), 201


@app.route("/api/shows/<show_id>", methods=["DELETE"])
@admin_required_api
def api_delete_show(show_id: str):
    if not store.delete_show(show_id):
        return jsonify({"error": "Show not found."}), 404
    return jsonify({"message": "Show deleted."})


# --- Bookings + SNS Confirmation ---
@app.route("/api/bookings", methods=["GET"])
@login_required_api
def api_list_bookings():
    user = current_user()
    if user["role"] == "admin" and request.args.get("all") == "1":
        bookings = store.list_bookings()
    else:
        bookings = store.list_bookings(user_id=user["user_id"])
    return jsonify({"bookings": bookings})


@app.route("/api/bookings", methods=["POST"])
@login_required_api
def api_create_booking():
    user = current_user()
    payload = request.get_json(silent=True) or {}
    show_id = (payload.get("show_id") or "").strip()
    raw_seats = payload.get("seats") or []
    notify_email = (payload.get("email") or user["email"]).strip().lower()

    if not show_id:
        return jsonify({"error": "show_id is required."}), 400
    if not isinstance(raw_seats, list) or not raw_seats:
        return jsonify({"error": "Please select at least one seat."}), 400
    if len(raw_seats) > 10:
        return jsonify({"error": "You can book up to 10 seats per transaction."}), 400

    seats = sorted({str(s).strip().upper() for s in raw_seats})
    invalid = [s for s in seats if s not in VALID_SEATS]
    if invalid:
        return jsonify({"error": f"Invalid seat selection: {', '.join(invalid)}"}), 400

    show = store.get_show(show_id)
    if not show:
        return jsonify({"error": "Show not found."}), 404
    movie = store.get_movie(show["movie_id"])
    movie_title = movie["title"] if movie else "Featured Movie"

    pricing = calculate_booking_total(show, seats)
    booking_id = f"MM-{secrets.randbelow(900000) + 100000}"
    now = utc_now_iso()

    booking = {
        "booking_id": booking_id,
        "user_id": user["user_id"],
        "user_email": notify_email,
        "user_name": user["name"],
        "show_id": show_id,
        "movie_id": show["movie_id"],
        "movie_title": movie_title,
        "theatre_name": show["theatre_name"],
        "screen_name": show["screen_name"],
        "city": show["city"],
        "show_date": show["show_date"],
        "show_time": show["show_time"],
        "seats": seats,
        "ticket_subtotal": pricing["ticket_subtotal"],
        "convenience_fee": pricing["convenience_fee"],
        "total_amount": pricing["total_amount"],
        "status": "CONFIRMED",
        "sns_message_id": "",
        "created_at": now,
        "updated_at": now,
    }

    try:
        store.create_booking(show_id, seats, booking)
    except LookupError as exc:
        return jsonify({"error": str(exc)}), 404
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 409
    except (ClientError, BotoCoreError) as exc:
        logger.exception("AWS DynamoDB error during booking: %s", exc)
        return jsonify({"error": "Failed to persist booking in DynamoDB."}), 502

    subject = f"Movie Magic Booking Confirmed: {movie_title} ({booking_id})"
    message = (
        f"Hi {user['name']}, your booking {booking_id} for {movie_title} at "
        f"{show['theatre_name']} ({show['city']}) on {show['show_date']} at "
        f"{show['show_time']} is CONFIRMED. Seats: {', '.join(seats)}. "
        f"Total Paid: Rs. {pricing['total_amount']}."
    )
    try:
        sns_msg_id = store.send_notification("BOOKING_CONFIRMED", notify_email, subject, message)
        booking["sns_message_id"] = sns_msg_id
    except (ClientError, BotoCoreError) as exc:
        logger.warning("Booking saved, but SNS publish failed: %s", exc)
        booking["sns_message_id"] = "sns-error"

    return (
        jsonify(
            {
                "message": "Tickets booked successfully! Confirmation sent via SNS.",
                "booking": booking,
            }
        ),
        201,
    )


@app.route("/api/bookings/<booking_id>/cancel", methods=["POST"])
@login_required_api
def api_cancel_booking(booking_id: str):
    user = current_user()
    existing = store.get_booking(booking_id)
    if not existing:
        return jsonify({"error": "Booking not found."}), 404
    if existing["user_id"] != user["user_id"] and user["role"] != "admin":
        return jsonify({"error": "You are not authorized to cancel this booking."}), 403

    try:
        updated = store.cancel_booking(booking_id)
    except LookupError as exc:
        return jsonify({"error": str(exc)}), 404
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400

    subject = f"Movie Magic Booking Cancelled: {updated['movie_title']} ({booking_id})"
    message = (
        f"Hi {updated['user_name']}, your booking {booking_id} for {updated['movie_title']} "
        f"({', '.join(updated['seats'])}) has been CANCELLED and seats have been released."
    )
    try:
        sns_msg_id = store.send_notification(
            "BOOKING_CANCELLED", updated["user_email"], subject, message
        )
    except (ClientError, BotoCoreError) as exc:
        logger.warning("SNS cancellation notice failed: %s", exc)
        sns_msg_id = "sns-error"

    return jsonify(
        {
            "message": "Booking cancelled and seats released.",
            "booking": updated,
            "sns_message_id": sns_msg_id,
        }
    )


# --- Notifications ---
@app.route("/api/notifications", methods=["GET"])
@login_required_api
def api_list_notifications():
    user = current_user()
    if user["role"] == "admin":
        notes = store.list_notifications()
    else:
        notes = store.list_notifications(recipient_email=user["email"])
    return jsonify({"notifications": notes, "mode": store.mode})


if __name__ == "__main__":
    port = int(os.getenv("PORT", "5000"))
    app.run(host="0.0.0.0", port=port, debug=os.getenv("FLASK_DEBUG", "0") == "1")
