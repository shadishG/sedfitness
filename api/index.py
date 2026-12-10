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
from contextlib import contextmanager
from datetime import date, datetime, timedelta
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
IS_VERCEL = bool(os.environ.get("VERCEL"))
DATABASE_URL = os.environ.get("DATABASE_URL", "").strip()
SESSION_SECRET = os.environ.get("SESSION_SECRET") or os.urandom(32).hex()
ADMIN_EMAIL = os.environ.get("ADMIN_EMAIL", "").strip().lower()
ADMIN_PASSWORD = os.environ.get("ADMIN_PASSWORD", "")
SUPABASE_SERVICE_ROLE_KEY = os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "").strip()
SUPABASE_PRODUCT_BUCKET = os.environ.get("SUPABASE_PRODUCT_BUCKET", "product-images").strip() or "product-images"


def _infer_supabase_url() -> str:
    explicit = os.environ.get("SUPABASE_URL", "").strip().rstrip("/")
    if explicit:
        return explicit
    try:
        parsed = urlparse(DATABASE_URL) if DATABASE_URL else None
        if parsed and parsed.username and parsed.username.startswith("postgres."):
            ref = parsed.username.split(".", 1)[1]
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
]


def ensure_schema() -> None:
    """Create database tables and seed starter data on first request."""
    global _schema_initialized
    if _schema_initialized:
        return
    with get_db() as (_, cur, is_pg):
        for ddl in SCHEMA_DDL:
            db_exec(cur, is_pg, ddl)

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
            now_iso = datetime.utcnow().isoformat()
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
                now_iso = datetime.utcnow().isoformat()
                seed_items = json.loads(seed_path.read_text(encoding="utf-8"))
                for p in seed_items:
                    db_exec(
                        cur,
                        is_pg,
                        """INSERT INTO products
                        (id, name, category, price, mrp, description, image_url, in_stock,
                         sub_category, sub_category_label, rating, reviews, motivational_quote,
                         sizes_json, colors_json, created_at, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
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
        "checkedInToday": (row["last_checked_in_date"] or "") == date.today().isoformat(),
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
    in_stock = bool(row.get("in_stock", True))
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
    bookings_rows = db_fetchall(
        cur, is_pg, "SELECT id, class_id, title, coach, date, time FROM bookings WHERE user_phone = ? ORDER BY id DESC", (phone,)
    )
    orders_rows = db_fetchall(
        cur, is_pg, "SELECT * FROM orders WHERE user_phone = ? ORDER BY order_date DESC, invoice_no DESC", (phone,)
    )
    try:
        completed = json.loads(user_row["completed_exercises_json"] or "{}")
    except Exception:
        completed = {}
    return {
        "user": serialize_user(user_row),
        "bookedSessions": [
            {
                "id": int(b["id"]),
                "classId": b["class_id"],
                "title": b["title"],
                "coach": b["coach"],
                "date": b["date"],
                "time": b["time"],
            }
            for b in bookings_rows
        ],
        "bookedClassIds": [int(b["class_id"]) for b in bookings_rows if b["class_id"] is not None],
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
    date: str
    time: str


class ClassBookingRequest(BaseModel):
    classId: int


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
    sub_category: str = "all"
    sub_category_label: str = ""


class ProductImageUploadRequest(BaseModel):
    filename: str
    contentType: str = "image/jpeg"
    dataBase64: str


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
        classes_rows = db_fetchall(cur, is_pg, "SELECT * FROM classes ORDER BY id ASC")
        cnt = db_fetchone(cur, is_pg, "SELECT COUNT(*) AS cnt FROM members")
        prod_bundle = fetch_products_bundle(cur, is_pg)
        return {
            "classes": [serialize_class(r) for r in classes_rows],
            "membersCount": int(cnt["cnt"]) if cnt else 8,
            **prod_bundle,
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
        now_iso = datetime.utcnow().isoformat()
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
    today_str = date.today().isoformat()
    now_time = datetime.now().strftime("%I:%M %p")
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

    now = datetime.now()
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
        return {"user": bundle["user"], "orders": bundle["orders"]}


@app.post("/api/bookings/coach")
def book_coach(body: CoachBookingRequest, phone: str = Depends(require_member)):
    ensure_schema()
    booking_id = int(time.time() * 1000)
    with get_db() as (_, cur, is_pg):
        db_exec(
            cur,
            is_pg,
            "INSERT INTO bookings (id, user_phone, class_id, title, coach, date, time, created_at) VALUES (?, ?, NULL, ?, ?, ?, ?, ?)",
            (booking_id, phone, body.title, body.coach, body.date, body.time, datetime.utcnow().isoformat()),
        )
        user_row = db_fetchone(cur, is_pg, "SELECT * FROM users WHERE phone = ?", (phone,))
        bundle = load_member_bundle(cur, is_pg, user_row)
        return {"bookedSessions": bundle["bookedSessions"], "bookedClassIds": bundle["bookedClassIds"]}


@app.post("/api/bookings/class")
def book_class(body: ClassBookingRequest, phone: str = Depends(require_member)):
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        cls_row = db_fetchone(cur, is_pg, "SELECT * FROM classes WHERE id = ?", (body.classId,))
        if not cls_row:
            raise HTTPException(status_code=404, detail="Class not found.")
        if int(cls_row["spots"]) <= 0:
            raise HTTPException(status_code=409, detail="Class is already full.")
        existing = db_fetchone(
            cur, is_pg, "SELECT id FROM bookings WHERE user_phone = ? AND class_id = ?", (phone, body.classId)
        )
        if existing:
            raise HTTPException(status_code=409, detail="You have already reserved a spot in this class.")

        db_exec(cur, is_pg, "UPDATE classes SET spots = spots - 1 WHERE id = ? AND spots > 0", (body.classId,))
        day_lbl = "Today" if cls_row["day"] == "today" else ("Tomorrow" if cls_row["day"] == "tomorrow" else "Weekend")
        db_exec(
            cur,
            is_pg,
            "INSERT INTO bookings (id, user_phone, class_id, title, coach, date, time, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                int(time.time() * 1000),
                phone,
                body.classId,
                f"{cls_row['title']} ({cls_row['category']})",
                cls_row["trainer"],
                day_lbl,
                cls_row["time"],
                datetime.utcnow().isoformat(),
            ),
        )
        user_row = db_fetchone(cur, is_pg, "SELECT * FROM users WHERE phone = ?", (phone,))
        bundle = load_member_bundle(cur, is_pg, user_row)
        classes_rows = db_fetchall(cur, is_pg, "SELECT * FROM classes ORDER BY id ASC")
        return {
            "bookedSessions": bundle["bookedSessions"],
            "bookedClassIds": bundle["bookedClassIds"],
            "classes": [serialize_class(r) for r in classes_rows],
        }


@app.delete("/api/bookings/{booking_id}")
def cancel_booking(booking_id: int, phone: str = Depends(require_member)):
    ensure_schema()
    with get_db() as (_, cur, is_pg):
        row = db_fetchone(cur, is_pg, "SELECT * FROM bookings WHERE id = ? AND user_phone = ?", (booking_id, phone))
        if not row:
            raise HTTPException(status_code=404, detail="Booking not found.")
        if row["class_id"] is not None:
            db_exec(
                cur,
                is_pg,
                "UPDATE classes SET spots = CASE WHEN spots < total_spots THEN spots + 1 ELSE spots END WHERE id = ?",
                (row["class_id"],),
            )
        db_exec(cur, is_pg, "DELETE FROM bookings WHERE id = ?", (booking_id,))
        user_row = db_fetchone(cur, is_pg, "SELECT * FROM users WHERE phone = ?", (phone,))
        bundle = load_member_bundle(cur, is_pg, user_row)
        classes_rows = db_fetchall(cur, is_pg, "SELECT * FROM classes ORDER BY id ASC")
        return {
            "bookedSessions": bundle["bookedSessions"],
            "bookedClassIds": bundle["bookedClassIds"],
            "classes": [serialize_class(r) for r in classes_rows],
        }


@app.post("/api/inquiries")
def submit_inquiry(body: InquiryRequest):
    ensure_schema()
    if not body.name.strip() or not body.phone.strip():
        raise HTTPException(status_code=400, detail="Please provide your name and phone number.")
    with get_db() as (_, cur, is_pg):
        inq_id = int(time.time() * 1000)
        db_exec(
            cur,
            is_pg,
            "INSERT INTO inquiries (id, name, phone, message, time_label, created_at) VALUES (?, ?, ?, ?, 'Just now', ?)",
            (inq_id, body.name.strip(), body.phone.strip(), body.message.strip(), datetime.utcnow().isoformat()),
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
        prod_bundle = fetch_products_bundle(cur, is_pg)
        return {
            "members": [serialize_member(r) for r in members_rows],
            "adminOrders": [serialize_admin_order(o) for o in orders_rows],
            "inquiries": [
                {"id": int(i["id"]), "name": i["name"], "phone": i["phone"], "message": i["message"], "time": i["time_label"]}
                for i in inq_rows
            ],
            **prod_bundle,
        }


@app.post("/api/admin/members")
def admin_add_member(body: AdminAddMemberRequest, _: str = Depends(require_admin)):
    ensure_schema()
    if not body.name.strip():
        raise HTTPException(status_code=400, detail="Please enter member name.")
    row_id = int(time.time() * 1000)
    member_id = f"SED-{random.randint(10000, 99999)}"
    phone = body.phone.strip() or f"98401{random.randint(10000, 99999)}"
    with get_db() as (_, cur, is_pg):
        db_exec(
            cur,
            is_pg,
            """INSERT INTO members
            (id, name, initials, member_id, location, plan, valid_till,
             attendance_count, total_days, streak, last_check_in, coach, phone, status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 30, 1, 'Just now', ?, ?, 'Active')""",
            (
                row_id,
                body.name.strip(),
                make_initials(body.name),
                member_id,
                body.branch,
                body.plan,
                body.validTill or "31 Dec 2026",
                max(0, int(body.attendanceCount)),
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
        start = datetime.now()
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
    today_str = date.today().isoformat()
    now_time = datetime.now().strftime("%I:%M %p")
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

def _ensure_supabase_bucket() -> None:
    if not SUPABASE_URL or not SUPABASE_SERVICE_ROLE_KEY:
        return
    bucket_url = f"{SUPABASE_URL}/storage/v1/bucket"
    payload = json.dumps({"id": SUPABASE_PRODUCT_BUCKET, "name": SUPABASE_PRODUCT_BUCKET, "public": True}).encode("utf-8")
    req = urllib.request.Request(
        bucket_url,
        data=payload,
        method="POST",
        headers={
            "Authorization": f"Bearer {SUPABASE_SERVICE_ROLE_KEY}",
            "apikey": SUPABASE_SERVICE_ROLE_KEY,
            "Content-Type": "application/json",
        },
    )
    try:
        urllib.request.urlopen(req, timeout=10)
    except urllib.error.HTTPError as exc:
        if exc.code not in (400, 409):
            raise


@app.post("/api/admin/products/upload-image")
def admin_upload_product_image(body: ProductImageUploadRequest, _: str = Depends(require_admin)):
    if not SUPABASE_URL or not SUPABASE_SERVICE_ROLE_KEY:
        raise HTTPException(
            status_code=503,
            detail="Supabase Storage is not configured. Set SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY in Vercel Environment Variables, or paste an image URL.",
        )

    raw_b64 = body.dataBase64.strip()
    if "," in raw_b64 and raw_b64.startswith("data:"):
        raw_b64 = raw_b64.split(",", 1)[1]
    try:
        raw_bytes = base64.b64decode(raw_b64, validate=True)
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid image payload.")
    if len(raw_bytes) > 5 * 1024 * 1024:
        raise HTTPException(status_code=400, detail="Image must be under 5 MB.")

    safe_ext = Path(body.filename or "product.jpg").suffix.lower()
    if safe_ext not in {".jpg", ".jpeg", ".png", ".webp", ".gif"}:
        safe_ext = ".jpg"
    object_key = f"prod_{int(time.time() * 1000)}_{random.randint(100, 999)}{safe_ext}"
    upload_url = f"{SUPABASE_URL}/storage/v1/object/{SUPABASE_PRODUCT_BUCKET}/{object_key}"

    def _do_upload():
        req = urllib.request.Request(
            upload_url,
            data=raw_bytes,
            method="POST",
            headers={
                "Authorization": f"Bearer {SUPABASE_SERVICE_ROLE_KEY}",
                "apikey": SUPABASE_SERVICE_ROLE_KEY,
                "Content-Type": body.contentType or "image/jpeg",
                "x-upsert": "true",
            },
        )
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.status

    try:
        _do_upload()
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", "ignore")
        if exc.code in (400, 404) and "Bucket not found" in err_body:
            _ensure_supabase_bucket()
            _do_upload()
        else:
            raise HTTPException(status_code=502, detail=f"Supabase Storage upload failed ({exc.code}): {err_body[:180]}")

    public_url = f"{SUPABASE_URL}/storage/v1/object/public/{SUPABASE_PRODUCT_BUCKET}/{object_key}"
    return {"imageUrl": public_url}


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
    now_iso = datetime.utcnow().isoformat()
    sub_lbl = body.sub_category_label.strip() or category
    sub_cat = (body.sub_category or "all").strip() or category.lower()
    mrp_val = int(body.mrp) if body.mrp is not None and body.mrp > 0 else None

    with get_db() as (_, cur, is_pg):
        db_exec(
            cur,
            is_pg,
            """INSERT INTO products
            (id, name, category, price, mrp, description, image_url, in_stock,
             sub_category, sub_category_label, rating, reviews, motivational_quote,
             sizes_json, colors_json, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 4.9, 1, NULL, '[]', '[]', ?, ?)""",
            (
                prod_id,
                name,
                category,
                int(body.price),
                mrp_val,
                body.description.strip(),
                body.image_url.strip(),
                bool(body.in_stock),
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

    now_iso = datetime.utcnow().isoformat()
    sub_lbl = body.sub_category_label.strip() or category
    mrp_val = int(body.mrp) if body.mrp is not None and body.mrp > 0 else None

    with get_db() as (_, cur, is_pg):
        existing = db_fetchone(cur, is_pg, "SELECT * FROM products WHERE id = ?", (product_id,))
        if not existing:
            raise HTTPException(status_code=404, detail="Product not found.")
        db_exec(
            cur,
            is_pg,
            """UPDATE products
               SET name = ?, category = ?, price = ?, mrp = ?, description = ?,
                   image_url = ?, in_stock = ?, sub_category_label = ?, updated_at = ?
               WHERE id = ?""",
            (
                name,
                category,
                int(body.price),
                mrp_val,
                body.description.strip(),
                body.image_url.strip(),
                bool(body.in_stock),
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
# Local Static Serving (Vercel serves static files automatically from root)
# ---------------------------------------------------------------------------

if not IS_VERCEL and (ROOT_DIR / "assets").exists():
    app.mount("/assets", StaticFiles(directory=str(ROOT_DIR / "assets")), name="assets")


if not IS_VERCEL and (ROOT_DIR / "index.html").exists():
    @app.get("/")
    def serve_index():
        return FileResponse(str(ROOT_DIR / "index.html"))
