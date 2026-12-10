-- PostgreSQL Schema for sed fitness (auto-created on startup by api/index.py)

CREATE TABLE IF NOT EXISTS users (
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
);

CREATE TABLE IF NOT EXISTS members (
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
);

CREATE TABLE IF NOT EXISTS classes (
    id INTEGER PRIMARY KEY,
    title TEXT NOT NULL,
    category TEXT,
    trainer TEXT,
    time TEXT,
    day TEXT,
    spots INTEGER,
    total_spots INTEGER,
    description TEXT
);

CREATE TABLE IF NOT EXISTS bookings (
    id BIGINT PRIMARY KEY,
    user_phone TEXT NOT NULL,
    class_id INTEGER,
    title TEXT NOT NULL,
    coach TEXT,
    date TEXT,
    time TEXT,
    created_at TEXT
);

CREATE TABLE IF NOT EXISTS orders (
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
);

CREATE TABLE IF NOT EXISTS inquiries (
    id BIGINT PRIMARY KEY,
    name TEXT NOT NULL,
    phone TEXT NOT NULL,
    message TEXT,
    time_label TEXT,
    created_at TEXT
);

CREATE TABLE IF NOT EXISTS products (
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
);

-- ============================================================================
-- Optional Supabase Row Level Security (RLS) & Storage Policies
-- (Run in Supabase SQL Editor if you also access tables via Supabase Client/API)
-- ============================================================================

ALTER TABLE public.products ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS "Public read products" ON public.products;
CREATE POLICY "Public read products"
    ON public.products FOR SELECT
    USING (true);

DROP POLICY IF EXISTS "Admin write products" ON public.products;
CREATE POLICY "Admin write products"
    ON public.products FOR ALL
    TO authenticated
    USING ((auth.jwt() ->> 'role') = 'admin' OR auth.role() = 'service_role')
    WITH CHECK ((auth.jwt() ->> 'role') = 'admin' OR auth.role() = 'service_role');

-- Public storage bucket for product images
INSERT INTO storage.buckets (id, name, public)
VALUES ('product-images', 'product-images', true)
ON CONFLICT (id) DO UPDATE SET public = true;

DROP POLICY IF EXISTS "Public read product images" ON storage.objects;
CREATE POLICY "Public read product images"
    ON storage.objects FOR SELECT
    USING (bucket_id = 'product-images');

DROP POLICY IF EXISTS "Admin upload product images" ON storage.objects;
CREATE POLICY "Admin upload product images"
    ON storage.objects FOR ALL
    TO authenticated
    USING (bucket_id = 'product-images')
    WITH CHECK (bucket_id = 'product-images');
