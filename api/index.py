"""FastAPI serverless backend for sed fitness (Vercel + Supabase/Postgres)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import random
import re
import sqlite3
import time
import urllib.error
import urllib.request
import uuid
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from email.parser import BytesParser
from email.policy import default as email_default_policy
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

try:
    import psycopg2
    from psycopg2.extras import RealDictCursor
except ImportError:  # pragma: no cover - optional in local SQLite-only setups
    psycopg2 = None
    RealDictCursor = None

ROOT_DIR = Path(__file__).resolve().parent.parent


def _load_local_env() -> None:
    """Load key=value pairs from project .env for local runs without overriding real env vars."""
    env_path = ROOT_DIR / ".env"
    if not env_path.exists():
        return
    try:
        for raw_line in env_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            key = k.strip()
            val = v.strip()
            if len(val) >= 2 and ((val[0] == '"' and val[-1] == '"') or (val[0] == "'" and val[-1] == "'")):
                val = val[1:-1]
            if key and key not in os.environ:
                os.environ[key] = val.strip()
    except Exception:
        pass


_load_local_env()

IS_VERCEL = bool(os.environ.get("VERCEL"))
DATABASE_URL = os.environ.get("DATABASE_URL", "").strip()
SESSION_SECRET = os.environ.get("SESSION_SECRET") or os.urandom(32).hex()
ADMIN_EMAIL = os.environ.get("ADMIN_EMAIL", "").strip().lower()
ADMIN_PASSWORD = os.environ.get("ADMIN_PASSWORD", "")
SUPABASE_SERVICE_ROLE_KEY = (
    os.environ.get("SUPABASE_SERVICE_ROLE_KEY")
    or os.environ.get("SUPABASE_SERVICE_KEY")
    or ""
).strip()
SUPABASE_ANON_KEY = (
    os.environ.get("SUPABASE_ANON_KEY")
    or os.environ.get("NEXT_PUBLIC_SUPABASE_ANON_KEY")
    or ""
).strip()
SUPABASE_PRODUCT_BUCKET = os.environ.get("SUPABASE_PRODUCT_BUCKET", "product-images").strip() or "product-images"
SUPABASE_TRAINER_BUCKET = os.environ.get("SUPABASE_TRAINER_BUCKET", "trainer-photos").strip() or "trainer-photos"
SUPABASE_FACILITY_BUCKET = os.environ.get("SUPABASE_FACILITY_BUCKET", "facility-images").strip() or "facility-images"

IST = timezone(timedelta(hours=5, minutes=30))


def now_ist() -> datetime:
    """Return current time in India Standard Time (Asia/Kolkata, UTC+05:30)."""
    return datetime.now(IST)


def now_utc_iso() -> str:
    """Return canonical UTC ISO-8601 timestamp for chronological DB sorting."""
    return datetime.now(timezone.utc).isoformat()


def today_ist_iso() -> str:
    """Return YYYY-MM-DD in IST."""
    return now_ist().date().isoformat()


def format_ist_datetime(raw: str | None, fmt: str = "%d %b, %I:%M %p") -> tuple[str, str]:
    """Parse an ISO timestamp (treating naive legacy strings as UTC) and format in IST."""
    if not raw:
        return ("", "")
    try:
        dt = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        dt_ist = dt.astimezone(IST)
        return (dt_ist.strftime(fmt), dt_ist.isoformat())
    except Exception:
        return ("", raw)


def _infer_supabase_url() -> str:
    explicit = (
        os.environ.get("SUPABASE_URL")
        or os.environ.get("NEXT_PUBLIC_SUPABASE_URL")
        or ""
    ).strip().rstrip("/")
    if explicit:
        return explicit
    try:
        parsed = urlparse(DATABASE_URL) if DATABASE_URL else None
        if parsed and parsed.username and parsed.username.startswith("postgres."):
            ref = parsed.username.split(".", 1)[1].strip()
            if ref:
                return f"https://{ref}.supabase.co"
    except Exception:
        pass
    return ""


SUPABASE_URL = _infer_supabase_url()

DEFAULT_AVATAR = (
    "https://images.unsplash.com/photo-1500648767791-00dcc994a43e?w=150&auto=format&fit=crop&q=80"
)
MEMBER_COOKIE = "sed_member_session"
ADMIN_COOKIE = "sed_admin_session"

app = FastAPI(title="sed fitness API", version="1.0.0")
_schema_initialized = False

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost",
        "https://localhost",
        "capacitor://localhost",
        "https://sedfitness.vercel.app",
    ],
    allow_origin_regex=r"https://sedfitness.*\.vercel\.app",
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def restore_vercel_rewrite_path(request: Request, call_next):
    vpath = request.query_params.get("__vercel_path")
    if vpath is not None and request.scope.get("path") in {"/api/index", "/api/index.py", "/"}:
        request.scope["path"] = "/api/" + vpath.lstrip("/")
    return await call_next(request)


# ---------------------------------------------------------------------------
# Database Layer (PostgreSQL via DATABASE_URL, or SQLite for local dev)
# ---------------------------------------------------------------------------

def _use_postgres() -> bool:
    return DATABASE_URL.startswith("postgres://") or DATABASE_URL.startswith("postgresql://")


def _pg_dsn() -> str:
    dsn = DATABASE_URL
    if dsn.startswith("postgres://"):
        dsn = "postgresql://" + dsn[len("postgres://"):]
    if "sslmode=" not in dsn:
        sep = "&" if "?" in dsn else "?"
        dsn = f"{dsn}{sep}sslmode=require"
    return dsn


def _sqlite_path() -> str:
    if IS_VERCEL:
        return "/tmp/sedfitness.db"
    return str(ROOT_DIR / "sedfitness.db")


@contextmanager
def get_db():
    """Yield a database connection and cursor (Postgres or SQLite)."""
    if _use_postgres():
        if psycopg2 is None:
            raise RuntimeError("psycopg2-binary is required when DATABASE_URL is set.")
        conn = psycopg2.connect(_pg_dsn(), cursor_factory=RealDictCursor)
        cur = conn.cursor()
        try:
            yield conn, cur, True
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            cur.close()
            conn.close()
    else:
        conn = sqlite3.connect(_sqlite_path(), check_same_thread=False)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        try:
            yield conn, cur, False
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            cur.close()
            conn.close()


def _q(sql: str, is_pg: bool) -> str:
    return sql.replace("?", "%s") if is_pg else sql


def db_fetchone(cur, is_pg: bool, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    cur.execute(_q(sql, is_pg), params)
    row = cur.fetchone()
    return dict(row) if row is not None else None


def db_fetchall(cur, is_pg: bool, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    cur.execute(_q(sql, is_pg), params)
    return [dict(r) for r in cur.fetchall()]


def db_exec(cur, is_pg: bool, sql: str, params: tuple = ()) -> None:
    cur.execute(_q(sql, is_pg), params)


SEED_MEMBERS = [
    (1, "Rahul Venkatesh", "RV", "SED-88421", "Anna Nagar, Chennai", "PRO+ VIP (Annual)", "15 Oct 2027", 26, 30, 14, "Today, 06:15 AM", "Vikram Singh", "9840188421", "Active"),
    (2, "Ananya Iyer", "AI", "SED-88422", "Indiranagar, BLR", "PRO (Quarterly)", "20 Jan 2027", 22, 30, 8, "Today, 07:30 AM", "Priya Sundaram", "9880188422", "Active"),
    (3, "Karthik Ramasamy", "KR", "SED-88423", "T. Nagar, Chennai", "Normal (Gym Only)", "12 Nov 2026", 16, 30, 3, "Yesterday, 06:45 PM", "General Floor", "9840288423", "Expiring in 3d"),
    (4, "Deepika Subramanian", "DS", "SED-88424", "Koramangala, BLR", "PRO+ VIP (Annual)", "05 Dec 2027", 28, 30, 21, "Today, 08:00 AM", "Sneha Reddy", "9880388424", "Active"),
    (5, "Siddharth Menon", "SM", "SED-88425", "Anna Nagar, Chennai", "PRO (Quarterly)", "28 Oct 2026", 19, 30, 5, "Yesterday, 07:15 PM", "Arun Karthik", "9840488425", "Active"),
    (6, "Pooja Narayanan", "PN", "SED-88426", "T. Nagar, Chennai", "Normal (Both Gym + Classes)", "18 Dec 2026", 14, 30, 2, "2 days ago", "Kavitha Raman", "9840588426", "Active"),
    (7, "Vignesh Balaji", "VB", "SED-88427", "Indiranagar, BLR", "PRO+ VIP (Annual)", "14 Feb 2027", 25, 30, 11, "Today, 06:00 AM", "Vikram Singh", "9880688427", "Active"),
    (8, "Divya Krishnan", "DK", "SED-88428", "Koramangala, BLR", "PRO (Quarterly)", "30 Nov 2026", 20, 30, 6, "Today, 09:15 AM", "Devendra Patel", "9880788428", "Active"),
]

SEED_CLASSES = [
    (101, "Morning Power Yoga", "Yoga & Mobility", "Priya Sundaram", "06:30 AM", "today", 4, 16, "Dynamic vinyasa flow with pranayama breathwork to unlock mobility."),
    (102, "CrossFit WOD & Sleds", "High Intensity", "Arun Karthik", "07:30 AM", "today", 2, 14, "Cardiovascular grind combining prowler sleds, kettlebells, and bar work."),
    (103, "Bollywood Zumba Burn", "Dance Fitness", "Ananya S.", "06:00 PM", "today", 8, 20, "High energy dance cardio burning up to 600 calories with Bollywood beats."),
    (104, "HIIT & Core Shred", "Strength Circuit", "Vikram Singh", "07:00 PM", "today", 6, 18, "Full abdominal and metabolic conditioning circuit with battle ropes."),
    (105, "Olympic Lifting Clinic", "Strength", "Kavitha Raman", "08:00 AM", "tomorrow", 5, 10, "Clean & jerk and snatch bar technique breakdown for athletes."),
    (106, "Combat Boxing & Agility", "High Intensity", "Devendra Patel", "05:30 PM", "tomorrow", 6, 15, "Footwork agility, heavy bag power drills, and reflex slip conditioning."),
    (107, "Ice Bath Recovery Circle", "Wellness", "Priya Sundaram", "09:30 AM", "weekend", 7, 12, "Guided breathwork followed by 3-minute 3°C cold plunge tubs."),
]

SEED_INQUIRIES = [
    (1, "Sanjay Kumar", "9840198765", "Interested in the 12-month PRO+ plan at Anna Nagar. Can I get a trial session first?", "20 mins ago"),
    (2, "Meenakshi Sundaram", "9880123456", "Inquiring about women's only timing and personal trainer packages at Indiranagar.", "1 hour ago"),
]

SEED_ALERTS = [
    ("alert-1", "🔥 Festival Offer Live", "Use code FESTIVE13 for 1 month free on 12-month memberships!", "Special Event", True),
    ("alert-2", "🏋️ Trainer Slot Available", "Vikram Singh has slots open today between 6 PM - 8 PM.", "General", True),
    ("alert-3", "❄️ Cold Plunge Pod Sanitized", "Cold plunge at Anna Nagar cooled to 3°C and ready.", "Maintenance", True),
]

SEED_TRAINERS = [
    ("tr-1", "Vikram Singh", "Head Strength & Hypertrophy Coach", "Specializes in powerlifting overload, hypertrophy, and spine rehabilitation.", "./assets/trainers/vikram_singh.jpg", "Mon–Sat • 6:00 AM - 9:00 PM", "8+ Years Exp", "4.9 (120+)", True),
    ("tr-2", "Priya Sundaram", "Yoga & Functional Mobility Lead", "Certified in Ashtanga yoga, postural correction, and functional flexibility.", "./assets/trainers/priya_sundaram.jpg", "Mon–Sun • 6:00 AM - 7:30 PM", "6+ Years Exp", "5.0 (95+)", True),
    ("tr-3", "Arun Karthik", "CrossFit & Fat Loss Specialist", "Expert in high-intensity metabolic conditioning, athletic agility, and rapid fat loss.", "./assets/trainers/arun_karthik.jpg", "Mon–Sat • 6:30 AM - 8:30 PM", "7+ Years Exp", "4.8 (88+)", True),
    ("tr-4", "Sneha Reddy", "Clinical Sports Nutritionist", "Helping athletes & women build lean muscle, hormonal balance, and metabolic health.", "./assets/trainers/sneha_reddy.jpg", "Mon–Sat • 8:00 AM - 7:00 PM", "5+ Years Exp", "4.9 (110+)", True),
    ("tr-5", "Kavitha Raman", "Olympic Weightlifting & Calisthenics Coach", "National weightlifting medalist specializing in clean & jerk technique, bodyweight gymnastic strength, and joint mobility.", "./assets/trainers/kavitha_raman.jpg", "Tue–Sun • 7:00 AM - 8:00 PM", "6+ Years Exp", "4.9 (105+)", True),
    ("tr-6", "Devendra Patel", "MMA, Boxing & Combat Conditioning Specialist", "Elite combat conditioning coach training agility footwork, explosive striking circuits, and cardio endurance.", "./assets/trainers/devendra_patel.jpg", "Mon–Sat • 5:30 AM - 9:30 PM", "9+ Years Exp", "5.0 (130+)", True),
]

SEED_SCHEDULES = [
    ("cls-101", "tr-2", "Priya Sundaram", "Morning Power Yoga", "Yoga & Mobility", "Dynamic vinyasa flow with pranayama breathwork to unlock mobility.", "today", "06:30 AM", 16, 4, True),
    ("cls-102", "tr-3", "Arun Karthik", "CrossFit WOD & Sleds", "High Intensity", "Cardiovascular grind combining prowler sleds, kettlebells, and bar work.", "today", "07:30 AM", 14, 2, True),
    ("cls-103", "tr-4", "Sneha Reddy", "Bollywood Zumba Burn", "Dance Fitness", "High energy dance cardio burning up to 600 calories with Bollywood beats.", "today", "06:00 PM", 20, 8, True),
    ("cls-104", "tr-1", "Vikram Singh", "HIIT & Core Shred", "Strength Circuit", "Full abdominal and metabolic conditioning circuit with battle ropes.", "today", "07:00 PM", 18, 6, True),
    ("cls-105", "tr-5", "Kavitha Raman", "Olympic Lifting Clinic", "Strength", "Clean & jerk and snatch bar technique breakdown for athletes.", "tomorrow", "08:00 AM", 10, 5, True),
    ("cls-106", "tr-6", "Devendra Patel", "Combat Boxing & Agility", "High Intensity", "Footwork agility, heavy bag power drills, and reflex slip conditioning.", "tomorrow", "05:30 PM", 15, 6, True),
    ("cls-107", "tr-2", "Priya Sundaram", "Ice Bath Recovery Circle", "Wellness", "Guided breathwork followed by 3-minute 3°C cold plunge tubs.", "weekend", "09:30 AM", 12, 7, True),
]

SEED_FACILITIES = [
    ("11111111-1111-4111-8111-000000000001", "Cardio Zone", "Cardio", "All Branches", "LifeFitness treadmills, Concept2 rowers, ski ergs, and curved treadmills with real-time heart rate telemetry.", ["18 Treadmills", "6 Concept2 Rowers", "4 SkiErgs", "Curved Treadmills"], "5:30 AM - 10:30 PM", "https://images.unsplash.com/photo-1576678927484-cc907957088c?w=600&auto=format&fit=crop&q=80", 1, True),
    ("11111111-1111-4111-8111-000000000002", "Free Weights & Strength", "Training", "All Branches", "Calibrated steel plates, competition power racks, dumbbells up to 55kg, and isolateral plate-loaded lever machines.", ["4 Power Cages", "8 Olympic Benches", "Dumbbells 2.5-55kg", "Plate-Loaded Machines"], "5:30 AM - 10:30 PM", "https://images.unsplash.com/photo-1534367507873-d2d7e24c797f?w=600&auto=format&fit=crop&q=80", 2, True),
    ("11111111-1111-4111-8111-000000000003", "Steam & Ice Bath Recovery", "Recovery", "Chennai", "Accelerate muscular recovery, reduce inflammation, and reset the CNS with eucalyptus steam and 3°C cold plunge tubs.", ["Dual 3°C Ice Tubs", "12-Person Eucalyptus Steam Room", "PRO+ Recovery Perk"], "6:00 AM - 10:00 PM", "https://images.unsplash.com/photo-1507652313519-d4e9174996dd?w=600&auto=format&fit=crop&q=80", 3, True),
    ("11111111-1111-4111-8111-000000000004", "Functional Turf & Cross-Arena", "Training", "Bangalore", "Sled pushes, battle ropes, plyo jump boxes, gymnastics rings, and kettlebells for athletic performance training.", ["Prowler Sleds", "Battle Ropes", "Plyo Jump Boxes", "Slam Balls & Kettlebells"], "5:30 AM - 10:00 PM", "https://images.unsplash.com/photo-1517838277536-f5f99be501cd?w=600&auto=format&fit=crop&q=80", 4, True),
    ("11111111-1111-4111-8111-000000000005", "Dedicated Women's Studio", "Studio", "Chennai", "Empowering private fitness zone with certified female coaches, pilates equipment, and full air conditioning.", ["Pilates Reformers", "Certified Female Coaches", "Light Dumbbells & Bands"], "6:00 AM - 9:30 PM", "https://images.unsplash.com/photo-1518611012118-696072aa579a?w=600&auto=format&fit=crop&q=80", 5, True),
    ("11111111-1111-4111-8111-000000000006", "Protein Bar & Wellness Lounge", "Amenities", "All Branches", "Post-workout isolate shakes, electrolyte smoothies, tender coconut water, and high-protein snack prep.", ["Cold-Pressed Bar", "Whey Isolate Shakes", "Blender Stations"], "6:00 AM - 10:00 PM", "https://images.unsplash.com/photo-1550989460-0adf9ea622e2?w=600&auto=format&fit=crop&q=80", 6, True),
]

SCHEMA_DDL = [
    """CREATE TABLE IF NOT EXISTS users (
        phone TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        password_hash TEXT NOT NULL,
        member_id TEXT UNIQUE NOT NULL,
        branch TEXT DEFAULT 'Anna Nagar, Chennai',
        membership_tier TEXT DEFAULT 'No Active Plan',
        has_active_membership INTEGER DEFAULT 0,
        membership_status TEXT DEFAULT 'none',
        pending_plan_tier TEXT,
        pending_total_days INTEGER DEFAULT 0,
        membership_start_date TEXT,
        expiry_date TEXT,
        total_plan_days INTEGER DEFAULT 0,
        days_attended INTEGER DEFAULT 0,
        leave_days INTEGER DEFAULT 0,
        last_checked_in_date TEXT DEFAULT '',
        trainer TEXT DEFAULT 'General Floor',
        avatar TEXT,
        water_glasses INTEGER DEFAULT 6,
        completed_exercises_json TEXT DEFAULT '{}',
        created_at TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS members (
        id BIGINT PRIMARY KEY,
        name TEXT NOT NULL,
        initials TEXT,
        member_id TEXT UNIQUE NOT NULL,
        location TEXT,
        plan TEXT,
        valid_till TEXT,
        attendance_count INTEGER DEFAULT 0,
        total_days INTEGER DEFAULT 30,
        streak INTEGER DEFAULT 0,
        last_check_in TEXT,
        coach TEXT,
        phone TEXT,
        status TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS classes (
        id INTEGER PRIMARY KEY,
        title TEXT NOT NULL,
        category TEXT,
        trainer TEXT,
        time TEXT,
        day TEXT,
        spots INTEGER,
        total_spots INTEGER,
        description TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS bookings (
        id BIGINT PRIMARY KEY,
        user_phone TEXT NOT NULL,
        class_id INTEGER,
        title TEXT NOT NULL,
        coach TEXT,
        date TEXT,
        time TEXT,
        created_at TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS orders (
        order_id TEXT PRIMARY KEY,
        invoice_no TEXT NOT NULL,
        user_phone TEXT NOT NULL,
        customer_name TEXT NOT NULL,
        member_id TEXT,
        branch TEXT,
        order_type TEXT NOT NULL,
        item_name TEXT NOT NULL,
        items_json TEXT DEFAULT '[]',
        total_amount INTEGER NOT NULL,
        payment_method TEXT,
        order_date TEXT,
        delivery_status TEXT DEFAULT 'Processing'
    )""",
    """CREATE TABLE IF NOT EXISTS inquiries (
        id BIGINT PRIMARY KEY,
        name TEXT NOT NULL,
        phone TEXT NOT NULL,
        message TEXT,
        time_label TEXT,
        created_at TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS products (
        id BIGINT PRIMARY KEY,
        name TEXT NOT NULL,
        category TEXT NOT NULL,
        price INTEGER NOT NULL,
        mrp INTEGER,
        description TEXT DEFAULT '',
        image_url TEXT DEFAULT '',
        in_stock BOOLEAN DEFAULT TRUE,
        stock_quantity INTEGER DEFAULT 10,
        sub_category TEXT DEFAULT 'all',
        sub_category_label TEXT DEFAULT '',
        rating REAL DEFAULT 4.8,
        reviews INTEGER DEFAULT 0,
        motivational_quote TEXT,
        sizes_json TEXT DEFAULT '[]',
        colors_json TEXT DEFAULT '[]',
        created_at TEXT,
        updated_at TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS club_alerts (
        id TEXT PRIMARY KEY,
        title TEXT NOT NULL,
        message TEXT NOT NULL,
        category TEXT DEFAULT 'General',
        is_active BOOLEAN DEFAULT TRUE,
        created_at TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS trainers (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        specialty TEXT NOT NULL,
        bio TEXT DEFAULT '',
        photo_url TEXT DEFAULT '',
        availability TEXT DEFAULT 'Mon–Sat • 6:00 AM - 9:00 PM',
        experience TEXT DEFAULT '5+ Years Exp',
        rating TEXT DEFAULT '4.9 (90+)',
        is_active BOOLEAN DEFAULT TRUE,
        created_at TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS class_schedules (
        id TEXT PRIMARY KEY,
        trainer_id TEXT,
        trainer_name TEXT DEFAULT '',
        class_name TEXT NOT NULL,
        category TEXT DEFAULT 'Strength',
        description TEXT DEFAULT '',
        day_of_week TEXT DEFAULT 'today',
        time_slot TEXT NOT NULL,
        max_capacity INTEGER DEFAULT 15,
        spots_remaining INTEGER DEFAULT 15,
        is_active BOOLEAN DEFAULT TRUE,
        created_at TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS trainer_bookings (
        id TEXT PRIMARY KEY,
        user_id TEXT NOT NULL,
        member_name TEXT NOT NULL,
        member_email TEXT DEFAULT '',
        trainer_id TEXT,
        trainer_name TEXT DEFAULT '',
        class_id TEXT,
        booking_title TEXT NOT NULL,
        booking_date TEXT,
        time_slot TEXT,
        status TEXT DEFAULT 'Pending',
        created_at TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS facilities (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        category TEXT DEFAULT 'Training',
        branch TEXT DEFAULT 'All Branches',
        description TEXT DEFAULT '',
        highlights TEXT DEFAULT '[]',
        timings TEXT DEFAULT '5:30 AM - 10:30 PM',
        image_url TEXT DEFAULT '',
        display_order INTEGER DEFAULT 0,
        is_active BOOLEAN DEFAULT TRUE,
        created_at TEXT,
        updated_at TEXT
    )""",
]


def _facilities_highlights_is_array(cur, is_pg: bool) -> bool:
    if not is_pg:
        return False
    try:
        row = db_fetchone(
            cur,
            is_pg,
            "SELECT data_type FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'facilities' AND column_name = 'highlights'",
        )
        return bool(row and str(row.get("data_type") or "").upper() == "ARRAY")
    except Exception:
        return False


def _normalize_highlights(raw: Any) -> list[str]:
    if isinstance(raw, list):
        return [str(x).strip() for x in raw if str(x).strip()]
    if isinstance(raw, str):
        txt = raw.strip()
        if not txt:
            return []
        if txt.startswith("["):
            try:
                parsed = json.loads(txt)
                if isinstance(parsed, list):
                    return [str(x).strip() for x in parsed if str(x).strip()]
            except Exception:
                pass
        return [part.strip() for part in txt.split(",") if part.strip()]
    return []


def _encode_highlights_for_db(cur, is_pg: bool, highlights: list[str]) -> Any:
    return highlights if _facilities_highlights_is_array(cur, is_pg) else json.dumps(highlights)


def ensure_schema() -> None:
    """Create database tables and seed starter data on first request."""
    global _schema_initialized
    if _schema_initialized:
        return
    with get_db() as (_, cur, is_pg):
        for ddl in SCHEMA_DDL:
            db_exec(cur, is_pg, ddl)

        # Safe column migration on existing products table
        if is_pg:
            db_exec(cur, is_pg, "ALTER TABLE products ADD COLUMN IF NOT EXISTS stock_quantity INTEGER DEFAULT 10")
            db_exec(cur, is_pg, "UPDATE products SET stock_quantity = 10 WHERE stock_quantity IS NULL")
        else:
            cols = [c["name"] for c in db_fetchall(cur, is_pg, "PRAGMA table_info(products)")]
            if "stock_quantity" not in cols:
                db_exec(cur, is_pg, "ALTER TABLE products ADD COLUMN stock_quantity INTEGER DEFAULT 10")
                db_exec(cur, is_pg, "UPDATE products SET stock_quantity = 10 WHERE stock_quantity IS NULL")

        cnt_m = db_fetchone(cur, is_pg, "SELECT COUNT(*) AS cnt FROM members")
        if cnt_m and int(cnt_m["cnt"]) == 0:
            for row in SEED_MEMBERS:
                db_exec(
                    cur,
                    is_pg,
                    """INSERT INTO members
                    (id, name, initials, member_id, location, plan, valid_till,
                     attendance_count, total_days, streak, last_check_in, coach, phone, status)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    row,
                )

        cnt_c = db_fetchone(cur, is_pg, "SELECT COUNT(*) AS cnt FROM classes")
        if cnt_c and int(cnt_c["cnt"]) == 0:
            for row in SEED_CLASSES:
                db_exec(
                    cur,
                    is_pg,
                    """INSERT INTO classes
                    (id, title, category, trainer, time, day, spots, total_spots, description)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    row,
                )

        cnt_i = db_fetchone(cur, is_pg, "SELECT COUNT(*) AS cnt FROM inquiries")
        if cnt_i and int(cnt_i["cnt"]) == 0:
            now_iso = now_utc_iso()
            for inq_id, name, phone, msg, t_lbl in SEED_INQUIRIES:
                db_exec(
                    cur,
                    is_pg,
                    """INSERT INTO inquiries (id, name, phone, message, time_label, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)""",
                    (inq_id, name, phone, msg, t_lbl, now_iso),
                )

        cnt_p = db_fetchone(cur, is_pg, "SELECT COUNT(*) AS cnt FROM products")
        if cnt_p and int(cnt_p["cnt"]) == 0:
            seed_path = Path(__file__).resolve().parent / "seed_products.json"
            if seed_path.exists():
                now_iso = now_utc_iso()
                seed_items = json.loads(seed_path.read_text(encoding="utf-8"))
                for p in seed_items:
                    db_exec(
                        cur,
                        is_pg,
                        """INSERT INTO products
                        (id, name, category, price, mrp, description, image_url, in_stock, stock_quantity,
                         sub_category, sub_category_label, rating, reviews, motivational_quote,
                         sizes_json, colors_json, created_at, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, 10, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                        (
                            int(p["id"]),
                            p["name"],
                            p["category"],
                            int(p["price"]),
                            int(p["mrp"]) if p.get("mrp") is not None else None,
                            p.get("desc", ""),
                            p.get("image", ""),
                            True,
                            p.get("subCategory", "all"),
                            p.get("subCategoryLabel", p["category"]),
                            float(p.get("rating", 4.8)),
                            int(p.get("reviews", 0)),
                            p.get("motivationalQuote"),
                            json.dumps(p.get("sizes") or []),
                            json.dumps(p.get("colors") or []),
                            now_iso,
                            now_iso,
                        ),
                    )

        cnt_a = db_fetchone(cur, is_pg, "SELECT COUNT(*) AS cnt FROM club_alerts")
        if cnt_a and int(cnt_a["cnt"]) == 0:
            now_iso = now_utc_iso()
            for aid, title, msg, cat, act in SEED_ALERTS:
                db_exec(
                    cur,
                    is_pg,
                    "INSERT INTO club_alerts (id, title, message, category, is_active, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (aid, title, msg, cat, act, now_iso),
                )

        cnt_t = db_fetchone(cur, is_pg, "SELECT COUNT(*) AS cnt FROM trainers")
        if cnt_t and int(cnt_t["cnt"]) == 0:
            now_iso = now_utc_iso()
            for tid, name, spec, bio, photo, avail, exp, rating, act in SEED_TRAINERS:
                db_exec(
                    cur,
                    is_pg,
                    """INSERT INTO trainers
                    (id, name, specialty, bio, photo_url, availability, experience, rating, is_active, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (tid, name, spec, bio, photo, avail, exp, rating, act, now_iso),
                )

        cnt_cs = db_fetchone(cur, is_pg, "SELECT COUNT(*) AS cnt FROM class_schedules")
        if cnt_cs and int(cnt_cs["cnt"]) == 0:
            now_iso = now_utc_iso()
            for cid, tid, tname, cname, cat, desc, dow, tslot, mcap, rem, act in SEED_SCHEDULES:
                db_exec(
                    cur,
                    is_pg,
                    """INSERT INTO class_schedules
                    (id, trainer_id, trainer_name, class_name, category, description, day_of_week,
                     time_slot, max_capacity, spots_remaining, is_active, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (cid, tid, tname, cname, cat, desc, dow, tslot, mcap, rem, act, now_iso),
                )

        cnt_f = db_fetchone(cur, is_pg, "SELECT COUNT(*) AS cnt FROM facilities")
        if cnt_f and int(cnt_f["cnt"]) == 0:
            now_iso = now_utc_iso()
            for fid, name, cat, branch, desc, hlist, timings, img, dorder, act in SEED_FACILITIES:
                db_exec(
                    cur,
                    is_pg,
                    """INSERT INTO facilities
                    (id, name, category, branch, description, highlights, timings, image_url, display_order, is_active, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (fid, name, cat, branch, desc, _encode_highlights_for_db(cur, is_pg, hlist), timings, img, dorder, act, now_iso, now_iso),
                )
    _schema_initialized = True


# ---------------------------------------------------------------------------
# Auth, Password Hashing & Cookie Helpers
# ---------------------------------------------------------------------------

def hash_password(password: str) -> str:
    salt = os.urandom(16).hex()
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 120_000).hex()
    return f"{salt}${dk}"


def verify_password(password: str, stored_hash: str) -> bool:
    if "$" not in stored_hash:
        return False
    salt, expected = stored_hash.split("$", 1)
    actual = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 120_000).hex()
    return hmac.compare_digest(actual, expected)


def sign_token(payload: dict[str, Any], ttl_seconds: int = 60 * 60 * 24 * 14) -> str:
    data = dict(payload)
    data["exp"] = int(time.time()) + ttl_seconds
    raw = json.dumps(data, separators=(",", ":"), sort_keys=True).encode("utf-8")
    b64 = base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
    sig = hmac.new(SESSION_SECRET.encode("utf-8"), b64.encode("ascii"), hashlib.sha256).hexdigest()
    return f"{b64}.{sig}"


def verify_token(token: str | None) -> dict[str, Any] | None:
    if not token or "." not in token:
        return None
    b64, sig = token.rsplit(".", 1)
    expected = hmac.new(SESSION_SECRET.encode("utf-8"), b64.encode("ascii"), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(sig, expected):
        return None
    try:
        padded = b64 + "=" * (-len(b64) % 4)
        payload = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8"))
        if int(payload.get("exp", 0)) < int(time.time()):
            return None
        return payload
    except Exception:
        return None


def set_session_cookie(response: Response, name: str, value: str, max_age: int = 60 * 60 * 24 * 14) -> None:
    response.set_cookie(
        key=name,
        value=value,
        httponly=True,
        samesite="lax",
        secure=IS_VERCEL,
        max_age=max_age,
        path="/",
    )


def _extract_member_payload(request: Request) -> dict[str, Any] | None:
    auth = request.headers.get("authorization", "")
    if auth.lower().startswith("bearer "):
        payload = verify_token(auth[7:].strip())
        if payload and payload.get("role") == "member":
            return payload
    payload = verify_token(request.cookies.get(MEMBER_COOKIE))
    if payload and payload.get("role") == "member":
        return payload
    return None


def _extract_admin_payload(request: Request) -> dict[str, Any] | None:
    adm_hdr = request.headers.get("x-admin-token", "").strip()
    if adm_hdr:
        payload = verify_token(adm_hdr)
        if payload and payload.get("role") == "admin":
            return payload
    auth = request.headers.get("authorization", "")
    if auth.lower().startswith("bearer "):
        payload = verify_token(auth[7:].strip())
        if payload and payload.get("role") == "admin":
            return payload
    payload = verify_token(request.cookies.get(ADMIN_COOKIE))
    if payload and payload.get("role") == "admin":
        return payload
    return None


def require_member(request: Request) -> str:
    payload = _extract_member_payload(request)
    if not payload or not payload.get("phone"):
        raise HTTPException(status_code=401, detail="Member login required.")
    return str(payload["phone"])


def require_admin(request: Request) -> str:
    payload = _extract_admin_payload(request)
    if not payload:
        raise HTTPException(status_code=401, detail="Admin authentication required.")
    return str(payload.get("email", "admin"))


# ---------------------------------------------------------------------------
# Serialization Helpers
# ---------------------------------------------------------------------------

def serialize_user(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "name": row["name"],
        "phone": row["phone"],
        "memberId": row["member_id"],
        "branch": row["branch"] or "Anna Nagar, Chennai",
        "membershipTier": row["membership_tier"] or "No Active Plan",
        "hasActiveMembership": bool(row["has_active_membership"]),
        "membershipStatus": row["membership_status"] or "none",
        "pendingPlanTier": row["pending_plan_tier"],
        "pendingTotalDays": int(row["pending_total_days"] or 0),
        "membershipStartDate": row["membership_start_date"],
        "expiryDate": row["expiry_date"],
        "totalPlanDays": int(row["total_plan_days"] or 0),
        "daysAttended": int(row["days_attended"] or 0),
        "leaveDays": int(row["leave_days"] or 0),
        "lastCheckedInDate": row["last_checked_in_date"] or "",
        "checkedInToday": (row["last_checked_in_date"] or "") == today_ist_iso(),
        "trainer": row["trainer"] or "General Floor",
        "avatar": row["avatar"] or DEFAULT_AVATAR,
    }


def serialize_member(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": int(row["id"]),
        "name": row["name"],
        "initials": row["initials"] or "MB",
        "memberId": row["member_id"],
        "location": row["location"] or "Anna Nagar, Chennai",
        "plan": row["plan"] or "No Active Plan",
        "validTill": row["valid_till"] or "Not Purchased",
        "attendanceCount": int(row["attendance_count"] or 0),
        "totalDays": int(row["total_days"] or 30),
        "streak": int(row["streak"] or 0),
        "lastCheckIn": row["last_check_in"] or "Never",
        "coach": row["coach"] or "General Floor",
        "phone": row["phone"] or "",
        "status": row["status"] or "Registered",
    }


def serialize_class(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": int(row["id"]),
        "title": row["title"],
        "category": row["category"],
        "trainer": row["trainer"],
        "time": row["time"],
        "day": row["day"],
        "spots": int(row["spots"]),
        "totalSpots": int(row["total_spots"]),
        "desc": row["description"],
    }


def serialize_product(row: dict[str, Any]) -> dict[str, Any]:
    try:
        sizes = json.loads(row.get("sizes_json") or "[]")
    except Exception:
        sizes = []
    try:
        colors = json.loads(row.get("colors_json") or "[]")
    except Exception:
        colors = []
    stock_qty = int(row["stock_quantity"]) if row.get("stock_quantity") is not None else (10 if row.get("in_stock", True) else 0)
    in_stock = bool(row.get("in_stock", True)) and stock_qty > 0
    price = int(row.get("price") or 0)
    mrp = int(row["mrp"]) if row.get("mrp") is not None else None
    category = (row.get("category") or "General").strip()
    sub_lbl = (row.get("sub_category_label") or "").strip() or category
    return {
        "id": int(row["id"]),
        "name": row["name"],
        "category": category,
        "categoryTitle": category,
        "price": price,
        "mrp": mrp,
        "desc": row.get("description") or "",
        "description": row.get("description") or "",
        "image": row.get("image_url") or "",
        "image_url": row.get("image_url") or "",
        "inStock": in_stock,
        "in_stock": in_stock,
        "stockQuantity": stock_qty,
        "stock_quantity": stock_qty,
        "subCategory": row.get("sub_category") or "all",
        "subCategoryLabel": sub_lbl,
        "rating": float(row.get("rating") if row.get("rating") is not None else 4.8),
        "reviews": int(row.get("reviews") if row.get("reviews") is not None else 0),
        "motivationalQuote": row.get("motivational_quote"),
        "sizes": sizes,
        "selectedSize": (sizes[1] if len(sizes) > 1 else sizes[0]) if sizes else None,
        "colors": colors,
        "selectedColor": colors[0]["name"] if colors else None,
        "createdAt": row.get("created_at") or "",
        "updatedAt": row.get("updated_at") or "",
    }


def serialize_alert(row: dict[str, Any]) -> dict[str, Any]:
    created_raw = row.get("created_at") or ""
    time_display, created_ist_iso = format_ist_datetime(created_raw, "%d %b, %I:%M %p")
    return {
        "id": str(row["id"]),
        "title": row["title"],
        "message": row["message"],
        "category": row.get("category") or "General",
        "isActive": bool(row.get("is_active", True)),
        "is_active": bool(row.get("is_active", True)),
        "createdAt": created_ist_iso or created_raw,
        "time": time_display or "Just now",
    }


def serialize_trainer(row: dict[str, Any]) -> dict[str, Any]:
    photo = row.get("photo_url") or ""
    return {
        "id": str(row["id"]),
        "name": row["name"],
        "specialty": row["specialty"],
        "role": row["specialty"],
        "bio": row.get("bio") or "",
        "photoUrl": photo,
        "photo_url": photo,
        "image": photo,
        "availability": row.get("availability") or "Mon–Sat • 6:00 AM - 9:00 PM",
        "experience": row.get("experience") or "5+ Years Exp",
        "rating": row.get("rating") or "4.9 (90+)",
        "isActive": bool(row.get("is_active", True)),
        "is_active": bool(row.get("is_active", True)),
    }


def serialize_facility(row: dict[str, Any]) -> dict[str, Any]:
    highlights = _normalize_highlights(row.get("highlights"))
    img = (row.get("image_url") or "").strip()
    cat = (row.get("category") or "Training").strip()
    branch = (row.get("branch") or "All Branches").strip()
    timings = (row.get("timings") or "5:30 AM - 10:30 PM").strip()
    created_raw = str(row.get("created_at") or "")
    updated_raw = str(row.get("updated_at") or "")
    return {
        "id": str(row["id"]),
        "name": row["name"],
        "category": cat,
        "tag": cat,
        "branch": branch,
        "description": row.get("description") or "",
        "highlights": highlights,
        "equipment": ", ".join(highlights) if highlights else "Modern Club Equipment",
        "timings": timings,
        "timing": timings,
        "imageUrl": img,
        "image_url": img,
        "image": img,
        "displayOrder": int(row.get("display_order") or 0),
        "display_order": int(row.get("display_order") or 0),
        "isActive": bool(row.get("is_active", True)),
        "is_active": bool(row.get("is_active", True)),
        "createdAt": format_ist_datetime(created_raw)[1] or created_raw,
        "updatedAt": format_ist_datetime(updated_raw)[1] or updated_raw,
    }


def serialize_schedule(row: dict[str, Any]) -> dict[str, Any]:
    cap = int(row.get("max_capacity") or 15)
    rem = int(row["spots_remaining"]) if row.get("spots_remaining") is not None else cap
    return {
        "id": str(row["id"]),
        "trainerId": str(row["trainer_id"]) if row.get("trainer_id") else None,
        "trainerName": row.get("trainer_name") or "Staff Coach",
        "trainer": row.get("trainer_name") or "Staff Coach",
        "className": row["class_name"],
        "title": row["class_name"],
        "category": row.get("category") or "Strength",
        "desc": row.get("description") or "",
        "description": row.get("description") or "",
        "dayOfWeek": row.get("day_of_week") or "today",
        "day": row.get("day_of_week") or "today",
        "timeSlot": row["time_slot"],
        "time": row["time_slot"],
        "maxCapacity": cap,
        "totalSpots": cap,
        "spots": rem,
        "spotsRemaining": rem,
        "isActive": bool(row.get("is_active", True)),
    }


def serialize_trainer_booking(row: dict[str, Any]) -> dict[str, Any]:
    created_display, created_ist_iso = format_ist_datetime(row.get("created_at"), "%d %b, %I:%M %p")
    return {
        "id": str(row["id"]),
        "userId": str(row["user_id"]),
        "memberName": row["member_name"],
        "memberEmail": row.get("member_email") or "",
        "trainerId": str(row["trainer_id"]) if row.get("trainer_id") else None,
        "trainerName": row.get("trainer_name") or "",
        "coach": row.get("trainer_name") or "Club Coach",
        "classId": str(row["class_id"]) if row.get("class_id") else None,
        "title": row["booking_title"],
        "date": row.get("booking_date") or "",
        "time": row.get("time_slot") or "",
        "status": row.get("status") or "Pending",
        "createdAt": created_ist_iso or (row.get("created_at") or ""),
        "createdAtDisplay": created_display or "Just now",
    }


def compute_admin_analytics(cur, is_pg: bool) -> dict[str, Any]:
    orders_rows = db_fetchall(cur, is_pg, "SELECT order_type, total_amount, items_json FROM orders")
    membership_rev = 0
    store_rev = 0
    product_stats: dict[str, dict[str, Any]] = {}
    for o in orders_rows:
        amt = int(o.get("total_amount") or 0)
        if o.get("order_type") == "store":
            store_rev += amt
            try:
                items = json.loads(o.get("items_json") or "[]")
            except Exception:
                items = []
            for it in items:
                pname = (it.get("name") or "").strip()
                if not pname:
                    continue
                qty = max(1, int(it.get("quantity") or 1))
                p_rev = int(it.get("price") or 0) * qty
                if pname not in product_stats:
                    product_stats[pname] = {
                        "name": pname,
                        "unitsSold": 0,
                        "revenue": 0,
                        "image": it.get("image") or "",
                    }
                product_stats[pname]["unitsSold"] += qty
                product_stats[pname]["revenue"] += p_rev
        else:
            membership_rev += amt

    top_products = sorted(
        product_stats.values(),
        key=lambda x: (x["unitsSold"], x["revenue"]),
        reverse=True,
    )[:5]

    active_row = db_fetchone(cur, is_pg, "SELECT COUNT(*) AS cnt FROM members WHERE status = 'Active'")
    pending_m_row = db_fetchone(cur, is_pg, "SELECT COUNT(*) AS cnt FROM members WHERE status = 'Pending Approval'")
    pending_b_row = db_fetchone(cur, is_pg, "SELECT COUNT(*) AS cnt FROM trainer_bookings WHERE status = 'Pending'")
    low_stock_row = db_fetchone(cur, is_pg, "SELECT COUNT(*) AS cnt FROM products WHERE COALESCE(stock_quantity, 0) > 0 AND COALESCE(stock_quantity, 0) < 3")
    out_stock_row = db_fetchone(cur, is_pg, "SELECT COUNT(*) AS cnt FROM products WHERE COALESCE(stock_quantity, 0) <= 0")

    active_members = int(active_row["cnt"]) if active_row and active_row["cnt"] is not None else 0
    pending_members = int(pending_m_row["cnt"]) if pending_m_row and pending_m_row["cnt"] is not None else 0
    pending_bookings = int(pending_b_row["cnt"]) if pending_b_row and pending_b_row["cnt"] is not None else 0
    return {
        "totalRevenue": membership_rev + store_rev,
        "membershipRevenue": membership_rev,
        "storeRevenue": store_rev,
        "activeMembersCount": active_members,
        "pendingMemberApprovals": pending_members,
        "pendingBookingApprovals": pending_bookings,
        "totalPendingApprovals": pending_members + pending_bookings,
        "lowStockCount": int(low_stock_row["cnt"]) if low_stock_row and low_stock_row["cnt"] is not None else 0,
        "outOfStockCount": int(out_stock_row["cnt"]) if out_stock_row and out_stock_row["cnt"] is not None else 0,
        "topProducts": top_products,
    }


def fetch_products_bundle(cur, is_pg: bool) -> dict[str, Any]:
    rows = db_fetchall(
        cur,
        is_pg,
        "SELECT * FROM products ORDER BY (CASE WHEN id > 100000 THEN 0 ELSE 1 END), id DESC, updated_at DESC",
    )
    # Keep newly created items newest-first while sorting classic catalog 1..28 ascending
    custom = [serialize_product(r) for r in rows if int(r["id"]) > 100000]
    seeded = sorted([serialize_product(r) for r in rows if int(r["id"]) <= 100000], key=lambda x: x["id"])
    products = custom + seeded
    seen: list[str] = []
    for p in products:
        cat = p["category"]
        if cat and cat not in seen:
            seen.append(cat)
    return {"products": products, "categories": seen}


def serialize_user_order(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "orderId": row["order_id"],
        "itemName": row["item_name"],
        "amount": int(row["total_amount"]),
        "date": row["order_date"],
        "invoiceNo": row["invoice_no"],
        "status": f"Completed (Paid via {row['payment_method']})" if row["order_type"] == "membership" else f"{row['delivery_status']} (Paid via {row['payment_method']})",
    }


def serialize_admin_order(row: dict[str, Any]) -> dict[str, Any]:
    try:
        items = json.loads(row["items_json"] or "[]")
    except Exception:
        items = []
    return {
        "orderId": row["order_id"],
        "invoiceNo": row["invoice_no"],
        "customerName": row["customer_name"],
        "customerPhone": row["user_phone"],
        "memberId": row["member_id"] or "N/A",
        "branch": row["branch"] or "Anna Nagar, Chennai",
        "items": items,
        "totalAmount": int(row["total_amount"]),
        "paymentMethod": row["payment_method"] or "UPI",
        "orderDate": row["order_date"],
        "deliveryStatus": row["delivery_status"] or "Processing",
    }


def load_member_bundle(cur, is_pg: bool, user_row: dict[str, Any]) -> dict[str, Any]:
    phone = user_row["phone"]
    tb_rows = db_fetchall(
        cur, is_pg, "SELECT * FROM trainer_bookings WHERE user_id = ? ORDER BY created_at DESC", (phone,)
    )
    legacy_rows = db_fetchall(
        cur, is_pg, "SELECT id, class_id, title, coach, date, time FROM bookings WHERE user_phone = ? ORDER BY id DESC", (phone,)
    )
    combined_sessions = [serialize_trainer_booking(b) for b in tb_rows] + [
        {
            "id": str(b["id"]),
            "classId": str(b["class_id"]) if b["class_id"] is not None else None,
            "title": b["title"],
            "coach": b["coach"],
            "date": b["date"],
            "time": b["time"],
            "status": "Approved",
        }
        for b in legacy_rows
    ]
    booked_class_ids = [
        str(b["class_id"])
        for b in tb_rows
        if b.get("class_id") is not None and (b.get("status") or "Pending") != "Rejected"
    ] + [str(b["class_id"]) for b in legacy_rows if b["class_id"] is not None]

    orders_rows = db_fetchall(
        cur, is_pg, "SELECT * FROM orders WHERE user_phone = ? ORDER BY order_date DESC, invoice_no DESC", (phone,)
    )
    try:
        completed = json.loads(user_row["completed_exercises_json"] or "{}")
    except Exception:
        completed = {}
    return {
        "user": serialize_user(user_row),
        "bookedSessions": combined_sessions,
        "bookedClassIds": booked_class_ids,
        "orders": [serialize_user_order(o) for o in orders_rows],
        "waterGlasses": int(user_row["water_glasses"] if user_row["water_glasses"] is not None else 6),
        "completedExercises": completed,
    }


def make_initials(name: str) -> str:
    parts = [p[0].upper() for p in name.strip().split() if p]
    return "".join(parts[:2]) or "MB"


# ---------------------------------------------------------------------------
# Request Models
# ---------------------------------------------------------------------------

class RegisterRequest(BaseModel):
    name: str
    phone: str
    password: str
    branch: str = "Anna Nagar, Chennai"


class LoginRequest(BaseModel):
    phone: str
    password: str
    branch: str | None = None


class AdminLoginRequest(BaseModel):
    email: str
    password: str


class CheckoutRequest(BaseModel):
    itemName: str
    amount: int
    discountAmount: int = 0
    paymentMethod: str = "UPI"
    membershipDuration: str = "1M"
    branch: str = "Anna Nagar, Chennai"
    items: list[dict[str, Any]] = []


class CoachBookingRequest(BaseModel):
    title: str
    coach: str
    trainerId: str | None = None
    memberEmail: str = ""
    date: str
    time: str


class ClassBookingRequest(BaseModel):
    classId: str | int
    memberEmail: str = ""


class WaterRequest(BaseModel):
    action: str = "add"  # "add" | "reset"


class WorkoutTickRequest(BaseModel):
    key: str


class InquiryRequest(BaseModel):
    name: str
    phone: str
    message: str = "General inquiry regarding membership & club tour"


class AdminAddMemberRequest(BaseModel):
    name: str
    phone: str = ""
    branch: str = "Anna Nagar, Chennai"
    plan: str = "PRO+ VIP (Annual)"
    coach: str = "Vikram Singh"
    attendanceCount: int = 1
    validTill: str = "31 Dec 2026"


class OrderStatusRequest(BaseModel):
    deliveryStatus: str


class AdminProductRequest(BaseModel):
    name: str
    category: str
    price: int
    mrp: int | None = None
    description: str = ""
    image_url: str = ""
    in_stock: bool = True
    stock_quantity: int = 10
    sub_category: str = "all"
    sub_category_label: str = ""


class ProductImageUploadRequest(BaseModel):
    filename: str
    contentType: str = "image/jpeg"
    dataBase64: str


class AdminAlertRequest(BaseModel):
    title: str
    message: str
    category: str = "General"
    is_active: bool = True


class AdminTrainerRequest(BaseModel):
    name: str
    specialty: str
    bio: str = ""
    photo_url: str = ""
    availability: str = "Mon–Sat • 6:00 AM - 9:00 PM"
    experience: str = "5+ Years Exp"
    rating: str = "4.9 (90+)"
    is_active: bool = True


class AdminClassScheduleRequest(BaseModel):
    trainer_id: str | None = None
    class_name: str
    category: str = "Strength"
    description: str = ""
    day_of_week: str = "today"
    time_slot: str
    max_capacity: int = 15
    is_active: bool = True


class BookingStatusRequest(BaseModel):
    status: str


class AdminFacilityRequest(BaseModel):
    name: str
    category: str = "Training"
    branch: str = "All Branches"
    description: str = ""
    highlights: list[str] | str = []
    timings: str = "5:30 AM - 10:30 PM"
    image_url: str = ""
    display_order: int = 0
    is_active: bool = True


class FacilityReorderRequest(BaseModel):
    direction: str  # "up" | "down"


# ---------------------------------------------------------------------------
# Health & Public Endpoints
# ---------------------------------------------------------------------------

@app.get("/api/health")
def health():
    from urllib.parse import urlparse

    parsed = None
    try:
        try:
            parsed = urlparse(DATABASE_URL) if DATABASE_URL else None
        except Exception:
            parsed = None
        ensure_schema()
        return {
            "ok": True,
            "engine": "postgres" if _use_postgres() else "sqlite",
            "persistentDb": _use_postgres() or not IS_VERCEL,
        }
    except Exception as exc:
        msg = str(exc)
        db_host = db_port = db_user = None
        try:
            if parsed:
                if parsed.password:
                    msg = msg.replace(parsed.password, "***")
                db_host = parsed.hostname
                db_port = parsed.port
                db_user = parsed.username
        except Exception:
            pass
        return {
            "ok": False,
            "errorType": type(exc).__name__,
            "error": msg,
            "usePostgres": _use_postgres(),
            "hasPsycopg2": psycopg2 is not None,
            "hasBrackets": ("[" in DATABASE_URL or "]" in DATABASE_URL),
            "dbHost": db_host,
            "dbPort": db_port,
            "dbUser": db_user,
        }


@app.get("/api/public/bootstrap")
def public_bootstrap():
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        sched_rows = db_fetchall(cur, is_pg, "SELECT * FROM class_schedules WHERE is_active = ? ORDER BY id ASC", (True,))
        tr_rows = db_fetchall(cur, is_pg, "SELECT * FROM trainers WHERE is_active = ? ORDER BY created_at ASC", (True,))
        alert_rows = db_fetchall(cur, is_pg, "SELECT * FROM club_alerts WHERE is_active = ? ORDER BY created_at DESC", (True,))
        fac_rows = db_fetchall(cur, is_pg, "SELECT * FROM facilities WHERE is_active = ? ORDER BY display_order ASC, created_at ASC", (True,))
        cnt = db_fetchone(cur, is_pg, "SELECT COUNT(*) AS cnt FROM members")
        prod_bundle = fetch_products_bundle(cur, is_pg)
        return {
            "classes": [serialize_schedule(r) for r in sched_rows],
            "trainers": [serialize_trainer(r) for r in tr_rows],
            "alerts": [serialize_alert(r) for r in alert_rows],
            "facilities": [serialize_facility(f) for f in fac_rows],
            "membersCount": int(cnt["cnt"]) if cnt else 8,
            "serverTimeIst": now_ist().strftime("%d %b %Y, %I:%M %p IST"),
            "supabaseUrl": SUPABASE_URL,
            "supabaseAnonKey": SUPABASE_ANON_KEY,
            **prod_bundle,
        }


@app.get("/api/facilities")
def list_public_facilities():
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        rows = db_fetchall(
            cur,
            is_pg,
            "SELECT * FROM facilities WHERE is_active = ? ORDER BY display_order ASC, created_at ASC",
            (True,),
        )
        return {"facilities": [serialize_facility(r) for r in rows]}


@app.get("/api/alerts/active")
def list_active_alerts():
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        rows = db_fetchall(cur, is_pg, "SELECT * FROM club_alerts WHERE is_active = ? ORDER BY created_at DESC", (True,))
        return {"alerts": [serialize_alert(r) for r in rows]}


@app.get("/api/trainers")
def list_public_trainers():
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        tr_rows = db_fetchall(cur, is_pg, "SELECT * FROM trainers WHERE is_active = ? ORDER BY created_at ASC", (True,))
        sched_rows = db_fetchall(cur, is_pg, "SELECT * FROM class_schedules WHERE is_active = ? ORDER BY id ASC", (True,))
        return {
            "trainers": [serialize_trainer(r) for r in tr_rows],
            "classes": [serialize_schedule(r) for r in sched_rows],
        }


@app.get("/api/products")
def list_products():
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        return fetch_products_bundle(cur, is_pg)


# ---------------------------------------------------------------------------
# Member Auth Endpoints
# ---------------------------------------------------------------------------

@app.post("/api/auth/register")
def register_member(body: RegisterRequest, response: Response):
    ensure_schema()
    name = body.name.strip()
    phone = body.phone.strip()
    pwd = body.password

    if not name:
        raise HTTPException(status_code=400, detail="Please enter your full name.")
    if not re.fullmatch(r"[6-9]\d{9}", phone):
        raise HTTPException(status_code=400, detail="Enter a valid 10-digit Indian mobile number (starting with 6–9).")
    if len(pwd) < 6:
        raise HTTPException(status_code=400, detail="Password must be at least 6 characters.")

    with get_db() as (_, cur, is_pg):
        existing = db_fetchone(cur, is_pg, "SELECT phone FROM users WHERE phone = ?", (phone,))
        if existing:
            raise HTTPException(status_code=409, detail="This phone number is already registered. Please login.")

        member_id = f"SED-{random.randint(10000, 99999)}"
        while db_fetchone(cur, is_pg, "SELECT member_id FROM users WHERE member_id = ?", (member_id,)):
            member_id = f"SED-{random.randint(10000, 99999)}"

        pwd_hash = hash_password(pwd)
        now_iso = now_utc_iso()
        db_exec(
            cur,
            is_pg,
            """INSERT INTO users
            (phone, name, password_hash, member_id, branch, membership_tier, has_active_membership,
             membership_status, pending_plan_tier, pending_total_days, membership_start_date, expiry_date,
             total_plan_days, days_attended, leave_days, last_checked_in_date, trainer, avatar,
             water_glasses, completed_exercises_json, created_at)
            VALUES (?, ?, ?, ?, ?, 'No Active Plan', 0, 'none', NULL, 0, NULL, NULL, 0, 0, 0, '', 'General Floor', ?, 6, '{}', ?)""",
            (phone, name, pwd_hash, member_id, body.branch, DEFAULT_AVATAR, now_iso),
        )

        # Immediately sync new registration into Admin members roster
        member_row_id = int(time.time() * 1000)
        db_exec(
            cur,
            is_pg,
            """INSERT INTO members
            (id, name, initials, member_id, location, plan, valid_till,
             attendance_count, total_days, streak, last_check_in, coach, phone, status)
            VALUES (?, ?, ?, ?, ?, 'No Active Plan', 'Not Purchased', 0, 0, 0, 'Never', 'General Floor', ?, 'Registered')""",
            (member_row_id, name, make_initials(name), member_id, body.branch, phone),
        )

        user_row = db_fetchone(cur, is_pg, "SELECT * FROM users WHERE phone = ?", (phone,))
        bundle = load_member_bundle(cur, is_pg, user_row)

    token = sign_token({"role": "member", "phone": phone})
    set_session_cookie(response, MEMBER_COOKIE, token)
    return {**bundle, "memberToken": token}


@app.post("/api/auth/login")
def login_member(body: LoginRequest, response: Response):
    ensure_schema()
    phone = body.phone.strip()
    pwd = body.password
    if not phone or not pwd:
        raise HTTPException(status_code=400, detail="Please enter your phone number and password.")

    with get_db() as (_, cur, is_pg):
        user_row = db_fetchone(cur, is_pg, "SELECT * FROM users WHERE phone = ?", (phone,))
        if not user_row:
            raise HTTPException(status_code=401, detail="Phone number not registered. Please sign up first.")
        if not verify_password(pwd, user_row["password_hash"]):
            raise HTTPException(status_code=401, detail="Incorrect password. Please try again.")
        if body.branch:
            db_exec(cur, is_pg, "UPDATE users SET branch = ? WHERE phone = ?", (body.branch, phone))
            user_row["branch"] = body.branch
        bundle = load_member_bundle(cur, is_pg, user_row)

    token = sign_token({"role": "member", "phone": phone})
    set_session_cookie(response, MEMBER_COOKIE, token)
    return {**bundle, "memberToken": token}


@app.get("/api/auth/me")
def get_me(request: Request):
    ensure_schema()
    payload = _extract_member_payload(request)
    if not payload:
        return {"authenticated": False}
    phone = payload.get("phone")
    with get_db() as (_, cur, is_pg):
        user_row = db_fetchone(cur, is_pg, "SELECT * FROM users WHERE phone = ?", (phone,))
        if not user_row:
            return {"authenticated": False}
        bundle = load_member_bundle(cur, is_pg, user_row)
        return {"authenticated": True, **bundle}


@app.post("/api/auth/logout")
def logout_member(response: Response):
    response.delete_cookie(MEMBER_COOKIE, path="/")
    return {"ok": True}


# ---------------------------------------------------------------------------
# Member Actions (Check-in, Leave, Water, Workout Ticks, Checkout, Bookings)
# ---------------------------------------------------------------------------

@app.post("/api/member/checkin")
def member_checkin(phone: str = Depends(require_member)):
    ensure_schema()
    today_str = today_ist_iso()
    now_time = now_ist().strftime("%I:%M %p")
    with get_db() as (_, cur, is_pg):
        user_row = db_fetchone(cur, is_pg, "SELECT * FROM users WHERE phone = ?", (phone,))
        if not user_row:
            raise HTTPException(status_code=404, detail="Member account not found.")
        if not user_row["has_active_membership"]:
            raise HTTPException(status_code=403, detail="Active membership required to check in.")
        if user_row["last_checked_in_date"] == today_str:
            raise HTTPException(status_code=409, detail="You have already scanned in today! Streak active 🔥")

        new_days = int(user_row["days_attended"] or 0) + 1
        db_exec(
            cur,
            is_pg,
            "UPDATE users SET days_attended = ?, last_checked_in_date = ? WHERE phone = ?",
            (new_days, today_str, phone),
        )

        # Two-way sync with Admin roster
        m_row = db_fetchone(
            cur, is_pg, "SELECT * FROM members WHERE phone = ? OR member_id = ?", (phone, user_row["member_id"])
        )
        if m_row:
            cap = int(m_row["total_days"] or 30)
            next_att = min(cap, int(m_row["attendance_count"] or 0) + 1)
            next_streak = int(m_row["streak"] or 0) + 1
            db_exec(
                cur,
                is_pg,
                "UPDATE members SET attendance_count = ?, streak = ?, last_check_in = ? WHERE id = ?",
                (next_att, next_streak, f"Today, {now_time}", m_row["id"]),
            )

        updated = db_fetchone(cur, is_pg, "SELECT * FROM users WHERE phone = ?", (phone,))
        return {"user": serialize_user(updated)}


@app.post("/api/member/leave")
def member_leave(phone: str = Depends(require_member)):
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        user_row = db_fetchone(cur, is_pg, "SELECT * FROM users WHERE phone = ?", (phone,))
        if not user_row or not user_row["has_active_membership"]:
            raise HTTPException(status_code=400, detail="No active membership to log leave against.")
        new_leave = int(user_row["leave_days"] or 0) + 1
        db_exec(cur, is_pg, "UPDATE users SET leave_days = ? WHERE phone = ?", (new_leave, phone))
        return {"leaveDays": new_leave}


@app.post("/api/member/water")
def member_water(body: WaterRequest, phone: str = Depends(require_member)):
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        user_row = db_fetchone(cur, is_pg, "SELECT water_glasses FROM users WHERE phone = ?", (phone,))
        if not user_row:
            raise HTTPException(status_code=404, detail="User not found.")
        next_val = 0 if body.action == "reset" else int(user_row["water_glasses"] or 0) + 1
        db_exec(cur, is_pg, "UPDATE users SET water_glasses = ? WHERE phone = ?", (next_val, phone))
        return {"waterGlasses": next_val}


@app.post("/api/member/workout-tick")
def member_workout_tick(body: WorkoutTickRequest, phone: str = Depends(require_member)):
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        user_row = db_fetchone(cur, is_pg, "SELECT completed_exercises_json FROM users WHERE phone = ?", (phone,))
        if not user_row:
            raise HTTPException(status_code=404, detail="User not found.")
        try:
            completed = json.loads(user_row["completed_exercises_json"] or "{}")
        except Exception:
            completed = {}
        completed[body.key] = not bool(completed.get(body.key, False))
        db_exec(
            cur,
            is_pg,
            "UPDATE users SET completed_exercises_json = ? WHERE phone = ?",
            (json.dumps(completed), phone),
        )
        return {"completedExercises": completed}


@app.post("/api/checkout")
def checkout(body: CheckoutRequest, phone: str = Depends(require_member)):
    ensure_schema()
    paid_amount = max(0, int(body.amount) - int(body.discountAmount))
    lower_name = body.itemName.lower()
    is_membership = ("membership" in lower_name) or ("renewal" in lower_name)
    is_store = "gym store order" in lower_name

    now = now_ist()
    order_id = f"ORD-{random.randint(10000, 99999)}"
    invoice_no = f"INV-{random.randint(1000, 9999)}"
    order_date = now.strftime("%d %b %Y, %I:%M %p")

    with get_db() as (_, cur, is_pg):
        user_row = db_fetchone(cur, is_pg, "SELECT * FROM users WHERE phone = ?", (phone,))
        if not user_row:
            raise HTTPException(status_code=404, detail="User not found.")

        if is_membership:
            tier = "PRO+ VIP" if "PRO+" in body.itemName else ("PRO" if "PRO" in body.itemName else "Normal")
            dur_match = re.search(r"\((1M|3M|6M|12M)\)", body.itemName, re.IGNORECASE)
            dur = dur_match.group(1).upper() if dur_match else body.membershipDuration
            days_map = {"1M": 30, "3M": 90, "6M": 180, "12M": 395}
            total_days = days_map.get(dur, 30)
            full_plan_name = f"{tier} ({dur})"
            pending_label = f"{tier} (Pending Approval)"

            db_exec(
                cur,
                is_pg,
                """UPDATE users SET
                   has_active_membership = 0,
                   membership_status = 'pending',
                   pending_plan_tier = ?,
                   pending_total_days = ?,
                   membership_tier = ?
                   WHERE phone = ?""",
                (tier, total_days, pending_label, phone),
            )

            m_row = db_fetchone(
                cur, is_pg, "SELECT * FROM members WHERE phone = ? OR member_id = ?", (phone, user_row["member_id"])
            )
            if m_row:
                db_exec(
                    cur,
                    is_pg,
                    """UPDATE members SET plan = ?, status = 'Pending Approval', total_days = ?, valid_till = 'Awaiting Approval'
                       WHERE id = ?""",
                    (full_plan_name, total_days, m_row["id"]),
                )
            else:
                db_exec(
                    cur,
                    is_pg,
                    """INSERT INTO members
                    (id, name, initials, member_id, location, plan, valid_till,
                     attendance_count, total_days, streak, last_check_in, coach, phone, status)
                    VALUES (?, ?, ?, ?, ?, ?, 'Awaiting Approval', 0, ?, 0, 'Never', 'General Floor', ?, 'Pending Approval')""",
                    (
                        int(time.time() * 1000),
                        user_row["name"],
                        make_initials(user_row["name"]),
                        user_row["member_id"],
                        body.branch,
                        full_plan_name,
                        total_days,
                        phone,
                    ),
                )

        order_type = "store" if is_store else "membership"
        delivery_status = "Processing" if is_store else "Completed"
        if is_store and body.items:
            # Verify & atomically decrement product stock
            for it in body.items:
                pid_raw = it.get("id")
                qty = max(1, int(it.get("quantity") or 1))
                if pid_raw is None:
                    continue
                pid = int(pid_raw)
                p_row = db_fetchone(cur, is_pg, "SELECT id, name, stock_quantity, in_stock FROM products WHERE id = ?", (pid,))
                if not p_row:
                    continue
                curr_stock = int(p_row["stock_quantity"]) if p_row.get("stock_quantity") is not None else (10 if p_row.get("in_stock", True) else 0)
                if curr_stock < qty:
                    raise HTTPException(
                        status_code=409,
                        detail=f"Insufficient stock for {p_row['name']}. Only {curr_stock} remaining.",
                    )
                next_stock = max(0, curr_stock - qty)
                db_exec(
                    cur,
                    is_pg,
                    "UPDATE products SET stock_quantity = ?, in_stock = ?, updated_at = ? WHERE id = ?",
                    (next_stock, next_stock > 0, now_utc_iso(), pid),
                )

        db_exec(
            cur,
            is_pg,
            """INSERT INTO orders
            (order_id, invoice_no, user_phone, customer_name, member_id, branch,
             order_type, item_name, items_json, total_amount, payment_method, order_date, delivery_status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                order_id,
                invoice_no,
                phone,
                user_row["name"],
                user_row["member_id"],
                body.branch,
                order_type,
                body.itemName,
                json.dumps(body.items),
                paid_amount,
                body.paymentMethod,
                order_date,
                delivery_status,
            ),
        )

        updated_user = db_fetchone(cur, is_pg, "SELECT * FROM users WHERE phone = ?", (phone,))
        bundle = load_member_bundle(cur, is_pg, updated_user)
        prod_bundle = fetch_products_bundle(cur, is_pg)
        return {"user": bundle["user"], "orders": bundle["orders"], "products": prod_bundle["products"]}


@app.post("/api/bookings/coach")
def book_coach(body: CoachBookingRequest, phone: str = Depends(require_member)):
    ensure_schema()
    booking_id = str(uuid.uuid4())
    with get_db() as (_, cur, is_pg):
        user_row = db_fetchone(cur, is_pg, "SELECT * FROM users WHERE phone = ?", (phone,))
        if not user_row:
            raise HTTPException(status_code=404, detail="Member account not found.")
        trainer_id = body.trainerId
        if not trainer_id and body.coach:
            t_match = db_fetchone(cur, is_pg, "SELECT id FROM trainers WHERE name = ?", (body.coach,))
            if t_match:
                trainer_id = str(t_match["id"])
        db_exec(
            cur,
            is_pg,
            """INSERT INTO trainer_bookings
            (id, user_id, member_name, member_email, trainer_id, trainer_name, class_id,
             booking_title, booking_date, time_slot, status, created_at)
            VALUES (?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, 'Pending', ?)""",
            (
                booking_id,
                phone,
                user_row["name"],
                body.memberEmail or phone,
                trainer_id,
                body.coach,
                body.title,
                body.date,
                body.time,
                now_utc_iso(),
            ),
        )
        bundle = load_member_bundle(cur, is_pg, user_row)
        return {"bookedSessions": bundle["bookedSessions"], "bookedClassIds": bundle["bookedClassIds"]}


@app.post("/api/bookings/class")
def book_class(body: ClassBookingRequest, phone: str = Depends(require_member)):
    ensure_schema()
    cid = str(body.classId)
    with get_db() as (_, cur, is_pg):
        cls_row = db_fetchone(cur, is_pg, "SELECT * FROM class_schedules WHERE id = ?", (cid,))
        if not cls_row:
            raise HTTPException(status_code=404, detail="Class schedule not found.")
        if int(cls_row["spots_remaining"]) <= 0:
            raise HTTPException(status_code=409, detail="Class is already full.")
        existing = db_fetchone(
            cur,
            is_pg,
            "SELECT id FROM trainer_bookings WHERE user_id = ? AND class_id = ? AND status != 'Rejected'",
            (phone, cid),
        )
        if existing:
            raise HTTPException(status_code=409, detail="You have already reserved a spot in this class.")

        user_row = db_fetchone(cur, is_pg, "SELECT * FROM users WHERE phone = ?", (phone,))
        if not user_row:
            raise HTTPException(status_code=404, detail="Member account not found.")

        db_exec(
            cur,
            is_pg,
            "UPDATE class_schedules SET spots_remaining = spots_remaining - 1 WHERE id = ? AND spots_remaining > 0",
            (cid,),
        )
        day_val = (cls_row.get("day_of_week") or "today").strip()
        day_lbl = "Today" if day_val.lower() == "today" else ("Tomorrow" if day_val.lower() == "tomorrow" else ("Weekend" if day_val.lower() == "weekend" else day_val))
        db_exec(
            cur,
            is_pg,
            """INSERT INTO trainer_bookings
            (id, user_id, member_name, member_email, trainer_id, trainer_name, class_id,
             booking_title, booking_date, time_slot, status, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'Pending', ?)""",
            (
                str(uuid.uuid4()),
                phone,
                user_row["name"],
                body.memberEmail or phone,
                cls_row.get("trainer_id"),
                cls_row.get("trainer_name") or "Staff Coach",
                cid,
                f"{cls_row['class_name']} ({cls_row['category']})",
                day_lbl,
                cls_row["time_slot"],
                now_utc_iso(),
            ),
        )
        bundle = load_member_bundle(cur, is_pg, user_row)
        sched_rows = db_fetchall(cur, is_pg, "SELECT * FROM class_schedules WHERE is_active = ? ORDER BY id ASC", (True,))
        return {
            "bookedSessions": bundle["bookedSessions"],
            "bookedClassIds": bundle["bookedClassIds"],
            "classes": [serialize_schedule(r) for r in sched_rows],
        }


@app.delete("/api/bookings/{booking_id}")
def cancel_booking(booking_id: str, phone: str = Depends(require_member)):
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        tb_row = db_fetchone(cur, is_pg, "SELECT * FROM trainer_bookings WHERE id = ? AND user_id = ?", (booking_id, phone))
        if tb_row:
            if tb_row.get("class_id") and (tb_row.get("status") or "Pending") != "Rejected":
                db_exec(
                    cur,
                    is_pg,
                    "UPDATE class_schedules SET spots_remaining = CASE WHEN spots_remaining < max_capacity THEN spots_remaining + 1 ELSE spots_remaining END WHERE id = ?",
                    (tb_row["class_id"],),
                )
            db_exec(cur, is_pg, "DELETE FROM trainer_bookings WHERE id = ?", (booking_id,))
        else:
            try:
                legacy_id = int(booking_id)
            except ValueError:
                raise HTTPException(status_code=404, detail="Booking not found.")
            row = db_fetchone(cur, is_pg, "SELECT * FROM bookings WHERE id = ? AND user_phone = ?", (legacy_id, phone))
            if not row:
                raise HTTPException(status_code=404, detail="Booking not found.")
            db_exec(cur, is_pg, "DELETE FROM bookings WHERE id = ?", (legacy_id,))

        user_row = db_fetchone(cur, is_pg, "SELECT * FROM users WHERE phone = ?", (phone,))
        bundle = load_member_bundle(cur, is_pg, user_row)
        sched_rows = db_fetchall(cur, is_pg, "SELECT * FROM class_schedules WHERE is_active = ? ORDER BY id ASC", (True,))
        return {
            "bookedSessions": bundle["bookedSessions"],
            "bookedClassIds": bundle["bookedClassIds"],
            "classes": [serialize_schedule(r) for r in sched_rows],
        }


@app.post("/api/inquiries")
def submit_inquiry(body: InquiryRequest):
    ensure_schema()
    if not body.name.strip() or not body.phone.strip():
        raise HTTPException(status_code=400, detail="Please provide your name and phone number.")
    with get_db() as (_, cur, is_pg):
        inq_id = int(time.time() * 1000)
        now_display = now_ist().strftime("%d %b, %I:%M %p")
        db_exec(
            cur,
            is_pg,
            "INSERT INTO inquiries (id, name, phone, message, time_label, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            (inq_id, body.name.strip(), body.phone.strip(), body.message.strip(), now_display, now_utc_iso()),
        )
    return {"ok": True}


# ---------------------------------------------------------------------------
# Admin Endpoints (Env-configured credentials + HTTP-only admin cookie)
# ---------------------------------------------------------------------------

@app.post("/api/admin/login")
def admin_login(body: AdminLoginRequest, response: Response):
    ensure_schema()
    if not ADMIN_EMAIL or not ADMIN_PASSWORD:
        raise HTTPException(
            status_code=503,
            detail="Admin credentials are not configured on the server. Set ADMIN_EMAIL and ADMIN_PASSWORD in Vercel Environment Variables.",
        )
    if body.email.strip().lower() != ADMIN_EMAIL or not hmac.compare_digest(body.password, ADMIN_PASSWORD):
        raise HTTPException(status_code=401, detail="Access Denied: Invalid administrator credentials.")
    token = sign_token({"role": "admin", "email": ADMIN_EMAIL})
    set_session_cookie(response, ADMIN_COOKIE, token)
    return {"isAdmin": True, "email": ADMIN_EMAIL, "adminToken": token}


@app.get("/api/admin/session")
def admin_session(request: Request):
    ensure_schema()
    payload = _extract_admin_payload(request)
    is_admin = bool(payload)
    return {"isAdmin": is_admin, "email": payload.get("email", "") if is_admin else ""}


@app.post("/api/admin/logout")
def admin_logout(response: Response):
    response.delete_cookie(ADMIN_COOKIE, path="/")
    return {"ok": True}


@app.get("/api/admin/dashboard")
def admin_dashboard(_: str = Depends(require_admin)):
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        members_rows = db_fetchall(cur, is_pg, "SELECT * FROM members ORDER BY id DESC")
        orders_rows = db_fetchall(
            cur, is_pg, "SELECT * FROM orders WHERE order_type = 'store' ORDER BY order_date DESC, invoice_no DESC"
        )
        inq_rows = db_fetchall(cur, is_pg, "SELECT * FROM inquiries ORDER BY id DESC")
        alert_rows = db_fetchall(cur, is_pg, "SELECT * FROM club_alerts ORDER BY created_at DESC")
        trainer_rows = db_fetchall(cur, is_pg, "SELECT * FROM trainers ORDER BY created_at ASC")
        sched_rows = db_fetchall(cur, is_pg, "SELECT * FROM class_schedules ORDER BY id ASC")
        booking_rows = db_fetchall(cur, is_pg, "SELECT * FROM trainer_bookings ORDER BY created_at DESC")
        fac_rows = db_fetchall(cur, is_pg, "SELECT * FROM facilities ORDER BY display_order ASC, created_at ASC")
        prod_bundle = fetch_products_bundle(cur, is_pg)
        analytics = compute_admin_analytics(cur, is_pg)
        return {
            "members": [serialize_member(r) for r in members_rows],
            "adminOrders": [serialize_admin_order(o) for o in orders_rows],
            "inquiries": [
                {
                    "id": int(i["id"]),
                    "name": i["name"],
                    "phone": i["phone"],
                    "message": i["message"],
                    "time": format_ist_datetime(i.get("created_at"))[0] or i["time_label"],
                }
                for i in inq_rows
            ],
            "adminAlerts": [serialize_alert(a) for a in alert_rows],
            "trainers": [serialize_trainer(t) for t in trainer_rows],
            "classSchedules": [serialize_schedule(s) for s in sched_rows],
            "adminBookings": [serialize_trainer_booking(b) for b in booking_rows],
            "adminFacilities": [serialize_facility(f) for f in fac_rows],
            "facilities": [serialize_facility(f) for f in fac_rows if bool(f.get("is_active", True))],
            "analytics": analytics,
            **prod_bundle,
        }


@app.get("/api/admin/analytics")
def admin_analytics(_: str = Depends(require_admin)):
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        return {"analytics": compute_admin_analytics(cur, is_pg)}


@app.post("/api/admin/members")
def admin_add_member(body: AdminAddMemberRequest, _: str = Depends(require_admin)):
    ensure_schema()
    if not body.name.strip():
        raise HTTPException(status_code=400, detail="Please enter member name.")
    row_id = int(time.time() * 1000)
    member_id = f"SED-{random.randint(10000, 99999)}"
    phone = body.phone.strip() or f"98401{random.randint(10000, 99999)}"
    now = now_ist()
    default_valid = (now + timedelta(days=365)).strftime("%d %b %Y")
    checked_in_lbl = f"Today, {now.strftime('%I:%M %p')}"
    with get_db() as (_, cur, is_pg):
        db_exec(
            cur,
            is_pg,
            """INSERT INTO members
            (id, name, initials, member_id, location, plan, valid_till,
             attendance_count, total_days, streak, last_check_in, coach, phone, status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 30, 1, ?, ?, ?, 'Active')""",
            (
                row_id,
                body.name.strip(),
                make_initials(body.name),
                member_id,
                body.branch,
                body.plan,
                body.validTill or default_valid,
                max(0, int(body.attendanceCount)),
                checked_in_lbl,
                body.coach,
                phone,
            ),
        )
        row = db_fetchone(cur, is_pg, "SELECT * FROM members WHERE id = ?", (row_id,))
        return {"member": serialize_member(row)}


@app.post("/api/admin/members/{member_row_id}/accept")
def admin_accept_member(member_row_id: int, _: str = Depends(require_admin)):
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        m_row = db_fetchone(cur, is_pg, "SELECT * FROM members WHERE id = ?", (member_row_id,))
        if not m_row:
            raise HTTPException(status_code=404, detail="Member record not found.")

        total_days = int(m_row["total_days"] or 30)
        start = now_ist()
        expiry = start + timedelta(days=total_days)
        start_fmt = start.strftime("%d %b %Y")
        expiry_fmt = expiry.strftime("%d %b %Y")

        db_exec(
            cur, is_pg, "UPDATE members SET status = 'Active', valid_till = ? WHERE id = ?", (expiry_fmt, member_row_id)
        )
        db_exec(
            cur,
            is_pg,
            """UPDATE users SET
               has_active_membership = 1,
               membership_status = 'active',
               membership_tier = ?,
               membership_start_date = ?,
               expiry_date = ?,
               total_plan_days = ?,
               days_attended = COALESCE(days_attended, 0),
               leave_days = COALESCE(leave_days, 0)
               WHERE phone = ? OR member_id = ?""",
            (m_row["plan"], start_fmt, expiry_fmt, total_days, m_row["phone"], m_row["member_id"]),
        )
        updated_m = db_fetchone(cur, is_pg, "SELECT * FROM members WHERE id = ?", (member_row_id,))
        return {"member": serialize_member(updated_m)}


@app.post("/api/admin/members/{member_row_id}/attendance")
def admin_log_attendance(member_row_id: int, _: str = Depends(require_admin)):
    ensure_schema()
    today_str = today_ist_iso()
    now_time = now_ist().strftime("%I:%M %p")
    with get_db() as (_, cur, is_pg):
        m_row = db_fetchone(cur, is_pg, "SELECT * FROM members WHERE id = ?", (member_row_id,))
        if not m_row:
            raise HTTPException(status_code=404, detail="Member record not found.")

        cap = int(m_row["total_days"] or 30)
        new_att = min(cap, int(m_row["attendance_count"] or 0) + 1)
        new_streak = int(m_row["streak"] or 0) + 1
        db_exec(
            cur,
            is_pg,
            "UPDATE members SET attendance_count = ?, streak = ?, last_check_in = ? WHERE id = ?",
            (new_att, new_streak, f"Today, {now_time}", member_row_id),
        )

        # Two-way sync to registered user
        db_exec(
            cur,
            is_pg,
            "UPDATE users SET days_attended = COALESCE(days_attended, 0) + 1, last_checked_in_date = ? WHERE phone = ? OR member_id = ?",
            (today_str, m_row["phone"], m_row["member_id"]),
        )
        updated_m = db_fetchone(cur, is_pg, "SELECT * FROM members WHERE id = ?", (member_row_id,))
        return {"member": serialize_member(updated_m)}


@app.delete("/api/admin/members/{member_row_id}")
def admin_delete_member(member_row_id: int, _: str = Depends(require_admin)):
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        db_exec(cur, is_pg, "DELETE FROM members WHERE id = ?", (member_row_id,))
    return {"ok": True}


@app.patch("/api/admin/orders/{order_id}/status")
def admin_update_order_status(order_id: str, body: OrderStatusRequest, _: str = Depends(require_admin)):
    ensure_schema()
    if body.deliveryStatus not in {"Processing", "Ready for Pickup", "Delivered"}:
        raise HTTPException(status_code=400, detail="Invalid order status.")
    with get_db() as (_, cur, is_pg):
        db_exec(cur, is_pg, "UPDATE orders SET delivery_status = ? WHERE order_id = ?", (body.deliveryStatus, order_id))
        row = db_fetchone(cur, is_pg, "SELECT * FROM orders WHERE order_id = ?", (order_id,))
        if not row:
            raise HTTPException(status_code=404, detail="Order not found.")
        return {"order": serialize_admin_order(row)}


@app.delete("/api/admin/inquiries/{inq_id}")
def admin_delete_inquiry(inq_id: int, _: str = Depends(require_admin)):
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        db_exec(cur, is_pg, "DELETE FROM inquiries WHERE id = ?", (inq_id,))
    return {"ok": True}


# ---------------------------------------------------------------------------
# Admin Product CRUD + Supabase Storage Image Upload
# ---------------------------------------------------------------------------

_ALLOWED_UPLOAD_BUCKETS = {
    "product-images": "prod",
    "trainer-photos": "trainer",
    "facility-images": "facility",
}
if SUPABASE_PRODUCT_BUCKET not in _ALLOWED_UPLOAD_BUCKETS:
    _ALLOWED_UPLOAD_BUCKETS[SUPABASE_PRODUCT_BUCKET] = "prod"
if SUPABASE_TRAINER_BUCKET not in _ALLOWED_UPLOAD_BUCKETS:
    _ALLOWED_UPLOAD_BUCKETS[SUPABASE_TRAINER_BUCKET] = "trainer"
if SUPABASE_FACILITY_BUCKET not in _ALLOWED_UPLOAD_BUCKETS:
    _ALLOWED_UPLOAD_BUCKETS[SUPABASE_FACILITY_BUCKET] = "facility"

MAX_IMAGE_UPLOAD_MB = 20
MAX_IMAGE_UPLOAD_BYTES = MAX_IMAGE_UPLOAD_MB * 1024 * 1024  # 20971520 bytes

_ALLOWED_IMAGE_MIME_TYPES = {
    "image/jpeg": ".jpg",
    "image/jpg": ".jpg",
    "image/png": ".png",
    "image/webp": ".webp",
}
_ALLOWED_IMAGE_EXTS = {
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".png": "image/png",
    ".webp": "image/webp",
}


def _supabase_service_headers(extra: dict[str, str] | None = None) -> dict[str, str]:
    hdrs = {"apikey": SUPABASE_SERVICE_ROLE_KEY}
    # Supabase sb_secret_* keys are not JWTs and fail if sent as Authorization: Bearer
    if not SUPABASE_SERVICE_ROLE_KEY.startswith("sb_secret_"):
        hdrs["Authorization"] = f"Bearer {SUPABASE_SERVICE_ROLE_KEY}"
    if extra:
        hdrs.update(extra)
    return hdrs


def _validate_upload_metadata(bucket: str, filename: str, content_type: str, file_size: int) -> tuple[str, str, str, str]:
    clean_bucket = (bucket or "").strip()
    if clean_bucket not in _ALLOWED_UPLOAD_BUCKETS:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid storage bucket '{clean_bucket}'. Allowed buckets: {', '.join(sorted(_ALLOWED_UPLOAD_BUCKETS.keys()))}.",
        )
    prefix = _ALLOWED_UPLOAD_BUCKETS[clean_bucket]

    missing_vars = []
    if not SUPABASE_URL:
        missing_vars.append("SUPABASE_URL")
    if not SUPABASE_SERVICE_ROLE_KEY:
        missing_vars.append("SUPABASE_SERVICE_ROLE_KEY")
    if missing_vars:
        raise HTTPException(
            status_code=503,
            detail=(
                f"Supabase Storage missing server environment variable(s): {', '.join(missing_vars)}. "
                "Add them in Vercel Environment Variables (Production) and redeploy, or paste an image URL."
            ),
        )

    if file_size <= 0:
        raise HTTPException(status_code=400, detail="Image file is empty (0 bytes).")
    if file_size > MAX_IMAGE_UPLOAD_BYTES:
        actual_mb = file_size / (1024 * 1024)
        raise HTTPException(
            status_code=400,
            detail=f"Image size ({actual_mb:.1f} MB) exceeds the {MAX_IMAGE_UPLOAD_MB} MB ({MAX_IMAGE_UPLOAD_BYTES:,} bytes) limit.",
        )

    mime = (content_type or "").split(";", 1)[0].strip().lower()
    raw_ext = Path(filename or "image.jpg").suffix.lower()
    if mime and mime not in _ALLOWED_IMAGE_MIME_TYPES:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported image type '{mime}'. Allowed formats: JPEG, PNG, or WEBP.",
        )
    if not mime and raw_ext not in _ALLOWED_IMAGE_EXTS:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported file extension '{raw_ext or 'unknown'}'. Allowed formats: .jpg, .jpeg, .png, .webp.",
        )

    final_ext = _ALLOWED_IMAGE_MIME_TYPES.get(mime) or (raw_ext if raw_ext in _ALLOWED_IMAGE_EXTS else ".jpg")
    final_mime = "image/jpeg" if mime == "image/jpg" else (mime or _ALLOWED_IMAGE_EXTS[final_ext])
    safe_stem = re.sub(r"[^a-zA-Z0-9._-]", "-", Path(filename or "image").stem).strip("-.")[:40] or "image"
    object_key = f"{prefix}-{int(time.time() * 1000)}-{random.randint(100, 999)}-{safe_stem}{final_ext}"
    return clean_bucket, object_key, final_mime, final_ext


def _ensure_supabase_bucket(clean_bucket: str) -> None:
    bucket_payload = json.dumps({
        "id": clean_bucket,
        "name": clean_bucket,
        "public": True,
        "file_size_limit": MAX_IMAGE_UPLOAD_BYTES,
        "allowed_mime_types": ["image/jpeg", "image/png", "image/webp"],
    }).encode("utf-8")
    create_req = urllib.request.Request(
        f"{SUPABASE_URL}/storage/v1/bucket",
        data=bucket_payload,
        method="POST",
        headers=_supabase_service_headers({"Content-Type": "application/json"}),
    )
    try:
        urllib.request.urlopen(create_req, timeout=10)
    except urllib.error.HTTPError as exc:
        if exc.code in (400, 409):
            upd_req = urllib.request.Request(
                f"{SUPABASE_URL}/storage/v1/bucket/{clean_bucket}",
                data=json.dumps({
                    "public": True,
                    "file_size_limit": MAX_IMAGE_UPLOAD_BYTES,
                    "allowed_mime_types": ["image/jpeg", "image/png", "image/webp"],
                }).encode("utf-8"),
                method="PUT",
                headers=_supabase_service_headers({"Content-Type": "application/json"}),
            )
            try:
                urllib.request.urlopen(upd_req, timeout=10)
            except Exception:
                pass
        else:
            raise


def create_signed_upload_url(bucket: str, filename: str, content_type: str, file_size: int) -> dict[str, Any]:
    clean_bucket, object_key, _, _ = _validate_upload_metadata(bucket, filename, content_type, file_size)
    sign_endpoint = f"{SUPABASE_URL}/storage/v1/object/upload/sign/{clean_bucket}/{object_key}"

    def _request_sign() -> dict[str, Any]:
        req = urllib.request.Request(
            sign_endpoint,
            data=b"{}",
            method="POST",
            headers=_supabase_service_headers({
                "Content-Type": "application/json",
                "x-upsert": "true",
            }),
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            return json.loads(resp.read().decode("utf-8"))

    try:
        res_json = _request_sign()
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", "ignore")
        low_err = err_body.lower()
        if exc.code in (400, 404) and "bucket not found" in low_err:
            try:
                _ensure_supabase_bucket(clean_bucket)
                res_json = _request_sign()
            except urllib.error.HTTPError as retry_exc:
                retry_body = retry_exc.read().decode("utf-8", "ignore")
                if retry_exc.code in (401, 403):
                    raise HTTPException(
                        status_code=502,
                        detail=f"Supabase Storage permission/key error ({retry_exc.code}): verify SUPABASE_SERVICE_ROLE_KEY and Storage policies for '{clean_bucket}'.",
                    )
                raise HTTPException(
                    status_code=404 if retry_exc.code in (400, 404) else 502,
                    detail=f"Storage bucket '{clean_bucket}' does not exist or could not be created ({retry_exc.code}): {retry_body[:160]}",
                )
        elif exc.code in (401, 403) or any(tok in low_err for tok in ("row-level security", "unauthorized", "invalid jwt", "signature verification")):
            raise HTTPException(
                status_code=502,
                detail=f"Supabase Storage permission/authentication failed ({exc.code}): check that SUPABASE_SERVICE_ROLE_KEY is valid and bucket '{clean_bucket}' allows writes.",
            )
        else:
            raise HTTPException(status_code=502, detail=f"Supabase signed URL generation failed ({exc.code}): {err_body[:180]}")
    except urllib.error.URLError as exc:
        raise HTTPException(status_code=502, detail=f"Could not reach Supabase Storage at {SUPABASE_URL}: {exc.reason}")

    raw_signed_url = str(res_json.get("url") or "").strip()
    if raw_signed_url.startswith("http"):
        full_signed_url = raw_signed_url
    else:
        rel = raw_signed_url if raw_signed_url.startswith("/") else f"/{raw_signed_url}"
        if not rel.startswith("/storage/v1"):
            rel = f"/storage/v1{rel}"
        full_signed_url = f"{SUPABASE_URL}{rel}"

    token = str(res_json.get("token") or "").strip()
    if not token and "token=" in full_signed_url:
        token = full_signed_url.split("token=", 1)[1].split("&", 1)[0]

    public_url = f"{SUPABASE_URL}/storage/v1/object/public/{clean_bucket}/{object_key}"
    return {
        "signedUrl": full_signed_url,
        "token": token,
        "path": object_key,
        "bucket": clean_bucket,
        "publicUrl": public_url,
        "maxFileSize": MAX_IMAGE_UPLOAD_BYTES,
    }


def _upload_bytes_to_supabase_storage(
    bucket: str,
    raw_bytes: bytes,
    filename: str = "image.jpg",
    content_type: str = "",
) -> str:
    clean_bucket, object_key, final_mime, _ = _validate_upload_metadata(
        bucket, filename, content_type, len(raw_bytes)
    )
    upload_url = f"{SUPABASE_URL}/storage/v1/object/{clean_bucket}/{object_key}"

    def _do_upload():
        req = urllib.request.Request(
            upload_url,
            data=raw_bytes,
            method="POST",
            headers=_supabase_service_headers({
                "Content-Type": final_mime,
                "x-upsert": "true",
            }),
        )
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.status

    try:
        _do_upload()
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", "ignore")
        low_err = err_body.lower()
        if exc.code in (400, 404) and "bucket not found" in low_err:
            try:
                _ensure_supabase_bucket(clean_bucket)
                _do_upload()
            except urllib.error.HTTPError as retry_exc:
                retry_body = retry_exc.read().decode("utf-8", "ignore")
                if retry_exc.code in (401, 403):
                    raise HTTPException(
                        status_code=502,
                        detail=f"Supabase Storage permission/key error ({retry_exc.code}): verify SUPABASE_SERVICE_ROLE_KEY and Storage RLS policies for '{clean_bucket}'.",
                    )
                raise HTTPException(
                    status_code=404 if retry_exc.code in (400, 404) else 502,
                    detail=f"Storage bucket '{clean_bucket}' does not exist or could not be created ({retry_exc.code}): {retry_body[:160]}",
                )
        elif exc.code in (401, 403) or any(tok in low_err for tok in ("row-level security", "unauthorized", "invalid jwt", "signature verification")):
            raise HTTPException(
                status_code=502,
                detail=f"Supabase Storage permission/authentication failed ({exc.code}): check that SUPABASE_SERVICE_ROLE_KEY is valid and bucket '{clean_bucket}' is public with write policies.",
            )
        else:
            raise HTTPException(status_code=502, detail=f"Supabase Storage upload failed ({exc.code}): {err_body[:180]}")
    except urllib.error.URLError as exc:
        raise HTTPException(status_code=502, detail=f"Could not reach Supabase Storage at {SUPABASE_URL}: {exc.reason}")

    return f"{SUPABASE_URL}/storage/v1/object/public/{clean_bucket}/{object_key}"


def _upload_to_supabase_storage(bucket: str, body: ProductImageUploadRequest) -> str:
    raw_b64 = body.dataBase64.strip()
    if "," in raw_b64 and raw_b64.startswith("data:"):
        raw_b64 = raw_b64.split(",", 1)[1]
    try:
        raw_bytes = base64.b64decode(raw_b64, validate=True)
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid base64 image payload.")
    return _upload_bytes_to_supabase_storage(
        bucket=bucket,
        raw_bytes=raw_bytes,
        filename=body.filename or "image.jpg",
        content_type=body.contentType or "",
    )


def _parse_multipart_upload(content_type: str, raw_body: bytes) -> tuple[str, bytes, str, str]:
    """Parse multipart/form-data (bucket + file) using stdlib email parser."""
    msg = BytesParser(policy=email_default_policy).parsebytes(
        b"Content-Type: " + content_type.encode("latin-1") + b"\r\nMIME-Version: 1.0\r\n\r\n" + raw_body
    )
    if not msg.is_multipart():
        raise HTTPException(status_code=400, detail="Expected multipart/form-data upload.")
    bucket = ""
    raw_bytes = b""
    filename = "image.jpg"
    file_mime = ""
    for part in msg.iter_parts():
        field_name = part.get_param("name", header="content-disposition")
        if field_name == "bucket":
            payload = part.get_payload(decode=True)
            bucket = (payload.decode("utf-8", "ignore") if payload is not None else str(part.get_payload() or "")).strip()
        elif field_name == "file":
            raw_bytes = part.get_payload(decode=True) or b""
            filename = part.get_filename() or "image.jpg"
            file_mime = (part.get_content_type() or "").strip()
    return bucket, raw_bytes, filename, file_mime


@app.post("/api/admin/upload-image")
async def admin_upload_image(request: Request, _: str = Depends(require_admin)):
    ct = (request.headers.get("content-type") or "").strip()
    raw_body = await request.body()
    if "application/json" in ct.lower():
        try:
            body_json = json.loads(raw_body.decode("utf-8"))
        except Exception:
            raise HTTPException(status_code=400, detail="Invalid JSON upload payload.")
        bucket = str(body_json.get("bucket") or "").strip()
        # Preferred 20 MB signed-upload flow: return { signedUrl, token, path, publicUrl }
        if "fileSize" in body_json or "fileName" in body_json:
            return create_signed_upload_url(
                bucket=bucket,
                filename=str(body_json.get("fileName") or "image.jpg"),
                content_type=str(body_json.get("contentType") or "image/jpeg"),
                file_size=int(body_json.get("fileSize") or 0),
            )
        req_model = ProductImageUploadRequest(
            filename=str(body_json.get("filename") or "image.jpg"),
            contentType=str(body_json.get("contentType") or ""),
            dataBase64=str(body_json.get("dataBase64") or ""),
        )
        return {"imageUrl": _upload_to_supabase_storage(bucket, req_model), "bucket": bucket}
    if "multipart/form-data" in ct.lower():
        bucket, raw_bytes, filename, file_mime = _parse_multipart_upload(ct, raw_body)
        public_url = _upload_bytes_to_supabase_storage(
            bucket=bucket,
            raw_bytes=raw_bytes,
            filename=filename,
            content_type=file_mime,
        )
        return {"imageUrl": public_url, "bucket": bucket.strip()}
    raise HTTPException(
        status_code=400,
        detail="Send JSON { bucket, fileName, contentType, fileSize } for signed upload URL generation.",
    )


@app.post("/api/admin/products/upload-image")
def admin_upload_product_image(body: ProductImageUploadRequest, _: str = Depends(require_admin)):
    return {"imageUrl": _upload_to_supabase_storage(SUPABASE_PRODUCT_BUCKET, body)}


@app.post("/api/admin/trainers/upload-photo")
def admin_upload_trainer_photo(body: ProductImageUploadRequest, _: str = Depends(require_admin)):
    return {"imageUrl": _upload_to_supabase_storage(SUPABASE_TRAINER_BUCKET, body)}


@app.post("/api/admin/facilities/upload-image")
def admin_upload_facility_image(body: ProductImageUploadRequest, _: str = Depends(require_admin)):
    return {"imageUrl": _upload_to_supabase_storage(SUPABASE_FACILITY_BUCKET, body)}


@app.post("/api/admin/products")
def admin_create_product(body: AdminProductRequest, _: str = Depends(require_admin)):
    ensure_schema()
    name = body.name.strip()
    category = body.category.strip()
    if not name:
        raise HTTPException(status_code=400, detail="Product name is required.")
    if not category:
        raise HTTPException(status_code=400, detail="Product category is required.")
    if body.price < 0:
        raise HTTPException(status_code=400, detail="Price must be zero or positive.")

    prod_id = int(time.time() * 1000)
    now_iso = now_utc_iso()
    sub_lbl = body.sub_category_label.strip() or category
    sub_cat = (body.sub_category or "all").strip() or category.lower()
    mrp_val = int(body.mrp) if body.mrp is not None and body.mrp > 0 else None
    stock_qty = max(0, int(body.stock_quantity))
    is_avail = stock_qty > 0 and bool(body.in_stock)
    if not body.in_stock:
        stock_qty = 0

    with get_db() as (_, cur, is_pg):
        db_exec(
            cur,
            is_pg,
            """INSERT INTO products
            (id, name, category, price, mrp, description, image_url, in_stock, stock_quantity,
             sub_category, sub_category_label, rating, reviews, motivational_quote,
             sizes_json, colors_json, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 4.9, 1, NULL, '[]', '[]', ?, ?)""",
            (
                prod_id,
                name,
                category,
                int(body.price),
                mrp_val,
                body.description.strip(),
                body.image_url.strip(),
                is_avail,
                stock_qty,
                sub_cat,
                sub_lbl,
                now_iso,
                now_iso,
            ),
        )
        row = db_fetchone(cur, is_pg, "SELECT * FROM products WHERE id = ?", (prod_id,))
        bundle = fetch_products_bundle(cur, is_pg)
        return {"product": serialize_product(row), **bundle}


@app.patch("/api/admin/products/{product_id}")
def admin_update_product(product_id: int, body: AdminProductRequest, _: str = Depends(require_admin)):
    ensure_schema()
    name = body.name.strip()
    category = body.category.strip()
    if not name:
        raise HTTPException(status_code=400, detail="Product name is required.")
    if not category:
        raise HTTPException(status_code=400, detail="Product category is required.")
    if body.price < 0:
        raise HTTPException(status_code=400, detail="Price must be zero or positive.")

    now_iso = now_utc_iso()
    sub_lbl = body.sub_category_label.strip() or category
    mrp_val = int(body.mrp) if body.mrp is not None and body.mrp > 0 else None
    stock_qty = max(0, int(body.stock_quantity))
    is_avail = stock_qty > 0 and bool(body.in_stock)
    if not body.in_stock:
        stock_qty = 0

    with get_db() as (_, cur, is_pg):
        existing = db_fetchone(cur, is_pg, "SELECT * FROM products WHERE id = ?", (product_id,))
        if not existing:
            raise HTTPException(status_code=404, detail="Product not found.")
        db_exec(
            cur,
            is_pg,
            """UPDATE products
               SET name = ?, category = ?, price = ?, mrp = ?, description = ?,
                   image_url = ?, in_stock = ?, stock_quantity = ?, sub_category_label = ?, updated_at = ?
               WHERE id = ?""",
            (
                name,
                category,
                int(body.price),
                mrp_val,
                body.description.strip(),
                body.image_url.strip(),
                is_avail,
                stock_qty,
                sub_lbl,
                now_iso,
                product_id,
            ),
        )
        row = db_fetchone(cur, is_pg, "SELECT * FROM products WHERE id = ?", (product_id,))
        bundle = fetch_products_bundle(cur, is_pg)
        return {"product": serialize_product(row), **bundle}


@app.delete("/api/admin/products/{product_id}")
def admin_delete_product(product_id: int, _: str = Depends(require_admin)):
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        existing = db_fetchone(cur, is_pg, "SELECT id FROM products WHERE id = ?", (product_id,))
        if not existing:
            raise HTTPException(status_code=404, detail="Product not found.")
        db_exec(cur, is_pg, "DELETE FROM products WHERE id = ?", (product_id,))
        bundle = fetch_products_bundle(cur, is_pg)
        return {"ok": True, **bundle}


# ---------------------------------------------------------------------------
# Module 1: Club Alerts & Announcements Admin CRUD
# ---------------------------------------------------------------------------

@app.post("/api/admin/alerts")
def admin_create_alert(body: AdminAlertRequest, _: str = Depends(require_admin)):
    ensure_schema()
    if not body.title.strip() or not body.message.strip():
        raise HTTPException(status_code=400, detail="Alert title and message are required.")
    aid = str(uuid.uuid4())
    now_iso = now_utc_iso()
    with get_db() as (_, cur, is_pg):
        db_exec(
            cur,
            is_pg,
            "INSERT INTO club_alerts (id, title, message, category, is_active, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            (aid, body.title.strip(), body.message.strip(), body.category.strip() or "General", bool(body.is_active), now_iso),
        )
        admin_alerts = db_fetchall(cur, is_pg, "SELECT * FROM club_alerts ORDER BY created_at DESC")
        active_alerts = db_fetchall(cur, is_pg, "SELECT * FROM club_alerts WHERE is_active = ? ORDER BY created_at DESC", (True,))
        return {
            "adminAlerts": [serialize_alert(a) for a in admin_alerts],
            "alerts": [serialize_alert(a) for a in active_alerts],
        }


@app.patch("/api/admin/alerts/{alert_id}/toggle")
def admin_toggle_alert(alert_id: str, _: str = Depends(require_admin)):
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        row = db_fetchone(cur, is_pg, "SELECT * FROM club_alerts WHERE id = ?", (alert_id,))
        if not row:
            raise HTTPException(status_code=404, detail="Alert not found.")
        next_active = not bool(row.get("is_active", True))
        db_exec(cur, is_pg, "UPDATE club_alerts SET is_active = ? WHERE id = ?", (next_active, alert_id))
        admin_alerts = db_fetchall(cur, is_pg, "SELECT * FROM club_alerts ORDER BY created_at DESC")
        active_alerts = db_fetchall(cur, is_pg, "SELECT * FROM club_alerts WHERE is_active = ? ORDER BY created_at DESC", (True,))
        return {
            "adminAlerts": [serialize_alert(a) for a in admin_alerts],
            "alerts": [serialize_alert(a) for a in active_alerts],
        }


@app.delete("/api/admin/alerts/{alert_id}")
def admin_delete_alert(alert_id: str, _: str = Depends(require_admin)):
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        db_exec(cur, is_pg, "DELETE FROM club_alerts WHERE id = ?", (alert_id,))
        admin_alerts = db_fetchall(cur, is_pg, "SELECT * FROM club_alerts ORDER BY created_at DESC")
        active_alerts = db_fetchall(cur, is_pg, "SELECT * FROM club_alerts WHERE is_active = ? ORDER BY created_at DESC", (True,))
        return {
            "ok": True,
            "adminAlerts": [serialize_alert(a) for a in admin_alerts],
            "alerts": [serialize_alert(a) for a in active_alerts],
        }


# ---------------------------------------------------------------------------
# Module 2: Trainers, Weekly Class Schedules & Booking Approvals
# ---------------------------------------------------------------------------

@app.post("/api/admin/trainers")
def admin_create_trainer(body: AdminTrainerRequest, _: str = Depends(require_admin)):
    ensure_schema()
    if not body.name.strip() or not body.specialty.strip():
        raise HTTPException(status_code=400, detail="Trainer name and specialty are required.")
    tid = str(uuid.uuid4())
    now_iso = now_utc_iso()
    with get_db() as (_, cur, is_pg):
        db_exec(
            cur,
            is_pg,
            """INSERT INTO trainers
            (id, name, specialty, bio, photo_url, availability, experience, rating, is_active, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                tid,
                body.name.strip(),
                body.specialty.strip(),
                body.bio.strip(),
                body.photo_url.strip(),
                body.availability.strip() or "Mon–Sat • 6:00 AM - 9:00 PM",
                body.experience.strip() or "5+ Years Exp",
                body.rating.strip() or "4.9 (90+)",
                bool(body.is_active),
                now_iso,
            ),
        )
        tr_rows = db_fetchall(cur, is_pg, "SELECT * FROM trainers ORDER BY created_at ASC")
        return {"trainers": [serialize_trainer(t) for t in tr_rows]}


@app.patch("/api/admin/trainers/{trainer_id}")
def admin_update_trainer(trainer_id: str, body: AdminTrainerRequest, _: str = Depends(require_admin)):
    ensure_schema()
    if not body.name.strip() or not body.specialty.strip():
        raise HTTPException(status_code=400, detail="Trainer name and specialty are required.")
    with get_db() as (_, cur, is_pg):
        row = db_fetchone(cur, is_pg, "SELECT id FROM trainers WHERE id = ?", (trainer_id,))
        if not row:
            raise HTTPException(status_code=404, detail="Trainer not found.")
        db_exec(
            cur,
            is_pg,
            """UPDATE trainers
               SET name = ?, specialty = ?, bio = ?, photo_url = ?, availability = ?,
                   experience = ?, rating = ?, is_active = ?
               WHERE id = ?""",
            (
                body.name.strip(),
                body.specialty.strip(),
                body.bio.strip(),
                body.photo_url.strip(),
                body.availability.strip(),
                body.experience.strip(),
                body.rating.strip(),
                bool(body.is_active),
                trainer_id,
            ),
        )
        db_exec(cur, is_pg, "UPDATE class_schedules SET trainer_name = ? WHERE trainer_id = ?", (body.name.strip(), trainer_id))
        tr_rows = db_fetchall(cur, is_pg, "SELECT * FROM trainers ORDER BY created_at ASC")
        sched_rows = db_fetchall(cur, is_pg, "SELECT * FROM class_schedules ORDER BY id ASC")
        return {
            "trainers": [serialize_trainer(t) for t in tr_rows],
            "classSchedules": [serialize_schedule(s) for s in sched_rows],
        }


@app.delete("/api/admin/trainers/{trainer_id}")
def admin_delete_trainer(trainer_id: str, _: str = Depends(require_admin)):
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        db_exec(cur, is_pg, "DELETE FROM trainers WHERE id = ?", (trainer_id,))
        tr_rows = db_fetchall(cur, is_pg, "SELECT * FROM trainers ORDER BY created_at ASC")
        return {"ok": True, "trainers": [serialize_trainer(t) for t in tr_rows]}


@app.post("/api/admin/class-schedules")
def admin_create_class_schedule(body: AdminClassScheduleRequest, _: str = Depends(require_admin)):
    ensure_schema()
    if not body.class_name.strip() or not body.time_slot.strip():
        raise HTTPException(status_code=400, detail="Class name and time slot are required.")
    cid = f"cls-{int(time.time() * 1000)}"
    cap = max(1, int(body.max_capacity))
    now_iso = now_utc_iso()
    with get_db() as (_, cur, is_pg):
        trainer_name = "Staff Coach"
        if body.trainer_id:
            t_row = db_fetchone(cur, is_pg, "SELECT name FROM trainers WHERE id = ?", (body.trainer_id,))
            if t_row:
                trainer_name = t_row["name"]
        db_exec(
            cur,
            is_pg,
            """INSERT INTO class_schedules
            (id, trainer_id, trainer_name, class_name, category, description, day_of_week,
             time_slot, max_capacity, spots_remaining, is_active, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                cid,
                body.trainer_id,
                trainer_name,
                body.class_name.strip(),
                body.category.strip() or "Strength",
                body.description.strip(),
                body.day_of_week.strip() or "today",
                body.time_slot.strip(),
                cap,
                cap,
                bool(body.is_active),
                now_iso,
            ),
        )
        sched_rows = db_fetchall(cur, is_pg, "SELECT * FROM class_schedules ORDER BY id ASC")
        return {
            "classSchedules": [serialize_schedule(s) for s in sched_rows],
            "classes": [serialize_schedule(s) for s in sched_rows if bool(s.get("is_active", True))],
        }


@app.patch("/api/admin/class-schedules/{schedule_id}")
def admin_update_class_schedule(schedule_id: str, body: AdminClassScheduleRequest, _: str = Depends(require_admin)):
    ensure_schema()
    if not body.class_name.strip() or not body.time_slot.strip():
        raise HTTPException(status_code=400, detail="Class name and time slot are required.")
    cap = max(1, int(body.max_capacity))
    with get_db() as (_, cur, is_pg):
        existing = db_fetchone(cur, is_pg, "SELECT * FROM class_schedules WHERE id = ?", (schedule_id,))
        if not existing:
            raise HTTPException(status_code=404, detail="Class schedule not found.")
        trainer_name = existing.get("trainer_name") or "Staff Coach"
        if body.trainer_id:
            t_row = db_fetchone(cur, is_pg, "SELECT name FROM trainers WHERE id = ?", (body.trainer_id,))
            if t_row:
                trainer_name = t_row["name"]
        rem = min(cap, int(existing.get("spots_remaining") if existing.get("spots_remaining") is not None else cap))
        db_exec(
            cur,
            is_pg,
            """UPDATE class_schedules
               SET trainer_id = ?, trainer_name = ?, class_name = ?, category = ?, description = ?,
                   day_of_week = ?, time_slot = ?, max_capacity = ?, spots_remaining = ?, is_active = ?
               WHERE id = ?""",
            (
                body.trainer_id,
                trainer_name,
                body.class_name.strip(),
                body.category.strip() or "Strength",
                body.description.strip(),
                body.day_of_week.strip() or "today",
                body.time_slot.strip(),
                cap,
                rem,
                bool(body.is_active),
                schedule_id,
            ),
        )
        sched_rows = db_fetchall(cur, is_pg, "SELECT * FROM class_schedules ORDER BY id ASC")
        return {
            "classSchedules": [serialize_schedule(s) for s in sched_rows],
            "classes": [serialize_schedule(s) for s in sched_rows if bool(s.get("is_active", True))],
        }


@app.delete("/api/admin/class-schedules/{schedule_id}")
def admin_delete_class_schedule(schedule_id: str, _: str = Depends(require_admin)):
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        db_exec(cur, is_pg, "DELETE FROM class_schedules WHERE id = ?", (schedule_id,))
        sched_rows = db_fetchall(cur, is_pg, "SELECT * FROM class_schedules ORDER BY id ASC")
        return {
            "ok": True,
            "classSchedules": [serialize_schedule(s) for s in sched_rows],
            "classes": [serialize_schedule(s) for s in sched_rows if bool(s.get("is_active", True))],
        }


@app.patch("/api/admin/bookings/{booking_id}/status")
def admin_update_booking_status(booking_id: str, body: BookingStatusRequest, _: str = Depends(require_admin)):
    ensure_schema()
    if body.status not in {"Pending", "Approved", "Rejected"}:
        raise HTTPException(status_code=400, detail="Invalid booking status.")
    with get_db() as (_, cur, is_pg):
        row = db_fetchone(cur, is_pg, "SELECT * FROM trainer_bookings WHERE id = ?", (booking_id,))
        if not row:
            raise HTTPException(status_code=404, detail="Booking not found.")
        prev_status = row.get("status") or "Pending"
        if body.status == "Rejected" and prev_status != "Rejected" and row.get("class_id"):
            db_exec(
                cur,
                is_pg,
                "UPDATE class_schedules SET spots_remaining = CASE WHEN spots_remaining < max_capacity THEN spots_remaining + 1 ELSE spots_remaining END WHERE id = ?",
                (row["class_id"],),
            )
        db_exec(cur, is_pg, "UPDATE trainer_bookings SET status = ? WHERE id = ?", (body.status, booking_id))
        booking_rows = db_fetchall(cur, is_pg, "SELECT * FROM trainer_bookings ORDER BY created_at DESC")
        return {
            "adminBookings": [serialize_trainer_booking(b) for b in booking_rows],
            "analytics": compute_admin_analytics(cur, is_pg),
        }


# ---------------------------------------------------------------------------
# Module 5: Facilities Manager CRUD, Storage Upload & Ordering
# ---------------------------------------------------------------------------

def _facilities_response(cur, is_pg: bool, facility_row: dict[str, Any] | None = None) -> dict[str, Any]:
    all_rows = db_fetchall(cur, is_pg, "SELECT * FROM facilities ORDER BY display_order ASC, created_at ASC")
    all_ser = [serialize_facility(r) for r in all_rows]
    res: dict[str, Any] = {
        "adminFacilities": all_ser,
        "facilities": [f for f in all_ser if f["isActive"]],
    }
    if facility_row is not None:
        res["facility"] = serialize_facility(facility_row)
    return res


@app.post("/api/admin/facilities")
def admin_create_facility(body: AdminFacilityRequest, _: str = Depends(require_admin)):
    ensure_schema()
    name = body.name.strip()
    if not name:
        raise HTTPException(status_code=400, detail="Facility name is required.")
    fid = str(uuid.uuid4())
    now_iso = now_utc_iso()
    hlist = _normalize_highlights(body.highlights)
    with get_db() as (_, cur, is_pg):
        db_exec(
            cur,
            is_pg,
            """INSERT INTO facilities
            (id, name, category, branch, description, highlights, timings, image_url, display_order, is_active, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                fid,
                name,
                body.category.strip() or "Training",
                body.branch.strip() or "All Branches",
                body.description.strip(),
                _encode_highlights_for_db(cur, is_pg, hlist),
                body.timings.strip() or "5:30 AM - 10:30 PM",
                body.image_url.strip(),
                int(body.display_order or 0),
                bool(body.is_active),
                now_iso,
                now_iso,
            ),
        )
        created = db_fetchone(cur, is_pg, "SELECT * FROM facilities WHERE id = ?", (fid,))
        return _facilities_response(cur, is_pg, created)


@app.patch("/api/admin/facilities/{facility_id}")
def admin_update_facility(facility_id: str, body: AdminFacilityRequest, _: str = Depends(require_admin)):
    ensure_schema()
    name = body.name.strip()
    if not name:
        raise HTTPException(status_code=400, detail="Facility name is required.")
    now_iso = now_utc_iso()
    hlist = _normalize_highlights(body.highlights)
    with get_db() as (_, cur, is_pg):
        existing = db_fetchone(cur, is_pg, "SELECT id FROM facilities WHERE id = ?", (facility_id,))
        if not existing:
            raise HTTPException(status_code=404, detail="Facility not found.")
        db_exec(
            cur,
            is_pg,
            """UPDATE facilities
               SET name = ?, category = ?, branch = ?, description = ?, highlights = ?,
                   timings = ?, image_url = ?, display_order = ?, is_active = ?, updated_at = ?
               WHERE id = ?""",
            (
                name,
                body.category.strip() or "Training",
                body.branch.strip() or "All Branches",
                body.description.strip(),
                _encode_highlights_for_db(cur, is_pg, hlist),
                body.timings.strip() or "5:30 AM - 10:30 PM",
                body.image_url.strip(),
                int(body.display_order or 0),
                bool(body.is_active),
                now_iso,
                facility_id,
            ),
        )
        updated = db_fetchone(cur, is_pg, "SELECT * FROM facilities WHERE id = ?", (facility_id,))
        return _facilities_response(cur, is_pg, updated)


@app.patch("/api/admin/facilities/{facility_id}/toggle")
def admin_toggle_facility(facility_id: str, _: str = Depends(require_admin)):
    ensure_schema()
    now_iso = now_utc_iso()
    with get_db() as (_, cur, is_pg):
        row = db_fetchone(cur, is_pg, "SELECT * FROM facilities WHERE id = ?", (facility_id,))
        if not row:
            raise HTTPException(status_code=404, detail="Facility not found.")
        next_active = not bool(row.get("is_active", True))
        db_exec(
            cur,
            is_pg,
            "UPDATE facilities SET is_active = ?, updated_at = ? WHERE id = ?",
            (next_active, now_iso, facility_id),
        )
        updated = db_fetchone(cur, is_pg, "SELECT * FROM facilities WHERE id = ?", (facility_id,))
        return _facilities_response(cur, is_pg, updated)


@app.patch("/api/admin/facilities/{facility_id}/reorder")
def admin_reorder_facility(facility_id: str, body: FacilityReorderRequest, _: str = Depends(require_admin)):
    ensure_schema()
    direction = (body.direction or "").strip().lower()
    if direction not in {"up", "down"}:
        raise HTTPException(status_code=400, detail="Direction must be 'up' or 'down'.")
    now_iso = now_utc_iso()
    with get_db() as (_, cur, is_pg):
        rows = db_fetchall(cur, is_pg, "SELECT * FROM facilities ORDER BY display_order ASC, created_at ASC")
        ids = [str(r["id"]) for r in rows]
        if facility_id not in ids:
            raise HTTPException(status_code=404, detail="Facility not found.")
        idx = ids.index(facility_id)
        swap_idx = idx - 1 if direction == "up" else idx + 1
        if 0 <= swap_idx < len(ids):
            rows[idx], rows[swap_idx] = rows[swap_idx], rows[idx]
        for order_num, r in enumerate(rows, start=1):
            db_exec(
                cur,
                is_pg,
                "UPDATE facilities SET display_order = ?, updated_at = ? WHERE id = ?",
                (order_num, now_iso, str(r["id"])),
            )
        return _facilities_response(cur, is_pg)


@app.delete("/api/admin/facilities/{facility_id}")
def admin_delete_facility(facility_id: str, _: str = Depends(require_admin)):
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        row = db_fetchone(cur, is_pg, "SELECT id FROM facilities WHERE id = ?", (facility_id,))
        if not row:
            raise HTTPException(status_code=404, detail="Facility not found.")
        db_exec(cur, is_pg, "DELETE FROM facilities WHERE id = ?", (facility_id,))
        return {"ok": True, **_facilities_response(cur, is_pg)}


# ---------------------------------------------------------------------------
# Local Static Serving (Vercel serves static files automatically from root)
# ---------------------------------------------------------------------------

if not IS_VERCEL and (ROOT_DIR / "assets").exists():
    app.mount("/assets", StaticFiles(directory=str(ROOT_DIR / "assets")), name="assets")


if not IS_VERCEL and (ROOT_DIR / "index.html").exists():
    _SPA_ROUTES = {
        "home", "memberships", "facilities", "trainers", "classes",
        "workout", "store", "dashboard", "admin", "contact",
        "login", "signup", "trial",
    }

    @app.get("/")
    def serve_index():
        return FileResponse(str(ROOT_DIR / "index.html"))

    @app.get("/{spa_route}")
    def serve_spa_route(spa_route: str):
        if spa_route.lower() in _SPA_ROUTES:
            return FileResponse(str(ROOT_DIR / "index.html"))
        raise HTTPException(status_code=404, detail="Not Found")
