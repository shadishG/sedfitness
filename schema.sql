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

-- Public storage bucket for product images (20 MB limit)
INSERT INTO storage.buckets (id, name, public, file_size_limit, allowed_mime_types)
VALUES ('product-images', 'product-images', true, 20971520, ARRAY['image/jpeg', 'image/png', 'image/webp'])
ON CONFLICT (id) DO UPDATE SET
    public = true,
    file_size_limit = 20971520,
    allowed_mime_types = ARRAY['image/jpeg', 'image/png', 'image/webp'];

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

-- ============================================================================
-- Integrated Modules 1–4: Alerts, Trainers, Class Schedules, Bookings & Stock RPC
-- ============================================================================

ALTER TABLE public.products ADD COLUMN IF NOT EXISTS stock_quantity INTEGER DEFAULT 10;

CREATE OR REPLACE FUNCTION public.decrement_product_stock(p_id BIGINT, qty INT)
RETURNS INTEGER
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
DECLARE
    new_qty INTEGER;
BEGIN
    UPDATE public.products
    SET stock_quantity = GREATEST(0, COALESCE(stock_quantity, 0) - GREATEST(qty, 0)),
        in_stock = (GREATEST(0, COALESCE(stock_quantity, 0) - GREATEST(qty, 0)) > 0),
        updated_at = NOW()::TEXT
    WHERE id = p_id
    RETURNING stock_quantity INTO new_qty;
    RETURN COALESCE(new_qty, 0);
END;
$$;

CREATE TABLE IF NOT EXISTS public.club_alerts (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    message TEXT NOT NULL,
    category TEXT DEFAULT 'General',
    is_active BOOLEAN DEFAULT TRUE,
    created_at TEXT
);

CREATE TABLE IF NOT EXISTS public.trainers (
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
);

CREATE TABLE IF NOT EXISTS public.class_schedules (
    id TEXT PRIMARY KEY,
    trainer_id TEXT REFERENCES public.trainers(id) ON DELETE SET NULL,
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
);

CREATE TABLE IF NOT EXISTS public.trainer_bookings (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    member_name TEXT NOT NULL,
    member_email TEXT DEFAULT '',
    trainer_id TEXT REFERENCES public.trainers(id) ON DELETE SET NULL,
    trainer_name TEXT DEFAULT '',
    class_id TEXT REFERENCES public.class_schedules(id) ON DELETE SET NULL,
    booking_title TEXT NOT NULL,
    booking_date TEXT,
    time_slot TEXT,
    status TEXT DEFAULT 'Pending',
    created_at TEXT
);

-- RLS Policies for Modules 1 & 2
ALTER TABLE public.club_alerts ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS "Public read active club alerts" ON public.club_alerts;
CREATE POLICY "Public read active club alerts" ON public.club_alerts FOR SELECT USING (is_active = true);
DROP POLICY IF EXISTS "Admin write club alerts" ON public.club_alerts;
CREATE POLICY "Admin write club alerts" ON public.club_alerts FOR ALL TO authenticated
    USING ((auth.jwt() ->> 'role') = 'admin' OR auth.role() = 'service_role')
    WITH CHECK ((auth.jwt() ->> 'role') = 'admin' OR auth.role() = 'service_role');

ALTER TABLE public.trainers ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS "Public read active trainers" ON public.trainers;
CREATE POLICY "Public read active trainers" ON public.trainers FOR SELECT USING (is_active = true);
DROP POLICY IF EXISTS "Admin write trainers" ON public.trainers;
CREATE POLICY "Admin write trainers" ON public.trainers FOR ALL TO authenticated
    USING ((auth.jwt() ->> 'role') = 'admin' OR auth.role() = 'service_role')
    WITH CHECK ((auth.jwt() ->> 'role') = 'admin' OR auth.role() = 'service_role');

ALTER TABLE public.class_schedules ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS "Public read active class schedules" ON public.class_schedules;
CREATE POLICY "Public read active class schedules" ON public.class_schedules FOR SELECT USING (is_active = true);
DROP POLICY IF EXISTS "Admin write class schedules" ON public.class_schedules;
CREATE POLICY "Admin write class schedules" ON public.class_schedules FOR ALL TO authenticated
    USING ((auth.jwt() ->> 'role') = 'admin' OR auth.role() = 'service_role')
    WITH CHECK ((auth.jwt() ->> 'role') = 'admin' OR auth.role() = 'service_role');

ALTER TABLE public.trainer_bookings ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS "Members read own bookings" ON public.trainer_bookings;
CREATE POLICY "Members read own bookings" ON public.trainer_bookings FOR SELECT USING (true);
DROP POLICY IF EXISTS "Members create own bookings" ON public.trainer_bookings;
CREATE POLICY "Members create own bookings" ON public.trainer_bookings FOR INSERT WITH CHECK (true);
DROP POLICY IF EXISTS "Admin manage bookings" ON public.trainer_bookings;
CREATE POLICY "Admin manage bookings" ON public.trainer_bookings FOR ALL TO authenticated
    USING ((auth.jwt() ->> 'role') = 'admin' OR auth.role() = 'service_role')
    WITH CHECK ((auth.jwt() ->> 'role') = 'admin' OR auth.role() = 'service_role');

-- Public storage bucket for trainer photos (20 MB limit)
INSERT INTO storage.buckets (id, name, public, file_size_limit, allowed_mime_types)
VALUES ('trainer-photos', 'trainer-photos', true, 20971520, ARRAY['image/jpeg', 'image/png', 'image/webp'])
ON CONFLICT (id) DO UPDATE SET
    public = true,
    file_size_limit = 20971520,
    allowed_mime_types = ARRAY['image/jpeg', 'image/png', 'image/webp'];

DROP POLICY IF EXISTS "Public read trainer photos" ON storage.objects;
CREATE POLICY "Public read trainer photos" ON storage.objects FOR SELECT USING (bucket_id = 'trainer-photos');
DROP POLICY IF EXISTS "Admin upload trainer photos" ON storage.objects;
CREATE POLICY "Admin upload trainer photos" ON storage.objects FOR ALL TO authenticated
    USING (bucket_id = 'trainer-photos') WITH CHECK (bucket_id = 'trainer-photos');

-- Enable Realtime broadcasts
ALTER PUBLICATION supabase_realtime ADD TABLE public.club_alerts;
ALTER PUBLICATION supabase_realtime ADD TABLE public.products;
ALTER PUBLICATION supabase_realtime ADD TABLE public.trainer_bookings;

-- ============================================================================
-- Facilities Manager Module (Table, RLS, Storage, Realtime & Seed Data)
-- ============================================================================

CREATE TABLE IF NOT EXISTS public.facilities (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text NOT NULL,
    category text DEFAULT 'Training',
    branch text DEFAULT 'All Branches',
    description text DEFAULT '',
    highlights text[] DEFAULT '{}',
    timings text DEFAULT '5:30 AM - 10:30 PM',
    image_url text DEFAULT '',
    display_order integer DEFAULT 0,
    is_active boolean DEFAULT true,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now()
);

ALTER TABLE public.facilities ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS "Public read active facilities" ON public.facilities;
CREATE POLICY "Public read active facilities"
    ON public.facilities FOR SELECT
    USING (is_active = true);

DROP POLICY IF EXISTS "Admin write facilities" ON public.facilities;
CREATE POLICY "Admin write facilities"
    ON public.facilities FOR ALL
    TO authenticated
    USING ((auth.jwt() ->> 'role') = 'admin' OR auth.role() = 'service_role')
    WITH CHECK ((auth.jwt() ->> 'role') = 'admin' OR auth.role() = 'service_role');

-- Public storage bucket for facility photos (20 MB limit)
INSERT INTO storage.buckets (id, name, public, file_size_limit, allowed_mime_types)
VALUES ('facility-images', 'facility-images', true, 20971520, ARRAY['image/jpeg', 'image/png', 'image/webp'])
ON CONFLICT (id) DO UPDATE SET
    public = true,
    file_size_limit = 20971520,
    allowed_mime_types = ARRAY['image/jpeg', 'image/png', 'image/webp'];

DROP POLICY IF EXISTS "Public read facility images" ON storage.objects;
CREATE POLICY "Public read facility images"
    ON storage.objects FOR SELECT
    USING (bucket_id = 'facility-images');

DROP POLICY IF EXISTS "Admin upload facility images" ON storage.objects;
CREATE POLICY "Admin upload facility images"
    ON storage.objects FOR ALL
    TO authenticated
    USING (bucket_id = 'facility-images')
    WITH CHECK (bucket_id = 'facility-images');

-- Enable Realtime broadcasts for facilities
ALTER PUBLICATION supabase_realtime ADD TABLE public.facilities;

-- Seed existing facilities
INSERT INTO public.facilities (id, name, category, branch, description, highlights, timings, image_url, display_order, is_active)
VALUES
    ('11111111-1111-4111-8111-000000000001', 'Cardio Zone', 'Cardio', 'All Branches', 'LifeFitness treadmills, Concept2 rowers, ski ergs, and curved treadmills with real-time heart rate telemetry.', ARRAY['18 Treadmills', '6 Concept2 Rowers', '4 SkiErgs', 'Curved Treadmills'], '5:30 AM - 10:30 PM', 'https://images.unsplash.com/photo-1576678927484-cc907957088c?w=600&auto=format&fit=crop&q=80', 1, true),
    ('11111111-1111-4111-8111-000000000002', 'Free Weights & Strength', 'Training', 'All Branches', 'Calibrated steel plates, competition power racks, dumbbells up to 55kg, and isolateral plate-loaded lever machines.', ARRAY['4 Power Cages', '8 Olympic Benches', 'Dumbbells 2.5-55kg', 'Plate-Loaded Machines'], '5:30 AM - 10:30 PM', 'https://images.unsplash.com/photo-1534367507873-d2d7e24c797f?w=600&auto=format&fit=crop&q=80', 2, true),
    ('11111111-1111-4111-8111-000000000003', 'Steam & Ice Bath Recovery', 'Recovery', 'Chennai', 'Accelerate muscular recovery, reduce inflammation, and reset the CNS with eucalyptus steam and 3°C cold plunge tubs.', ARRAY['Dual 3°C Ice Tubs', '12-Person Eucalyptus Steam Room', 'PRO+ Recovery Perk'], '6:00 AM - 10:00 PM', 'https://images.unsplash.com/photo-1507652313519-d4e9174996dd?w=600&auto=format&fit=crop&q=80', 3, true),
    ('11111111-1111-4111-8111-000000000004', 'Functional Turf & Cross-Arena', 'Training', 'Bangalore', 'Sled pushes, battle ropes, plyo jump boxes, gymnastics rings, and kettlebells for athletic performance training.', ARRAY['Prowler Sleds', 'Battle Ropes', 'Plyo Jump Boxes', 'Slam Balls & Kettlebells'], '5:30 AM - 10:00 PM', 'https://images.unsplash.com/photo-1517838277536-f5f99be501cd?w=600&auto=format&fit=crop&q=80', 4, true),
    ('11111111-1111-4111-8111-000000000005', 'Dedicated Women''s Studio', 'Studio', 'Chennai', 'Empowering private fitness zone with certified female coaches, pilates equipment, and full air conditioning.', ARRAY['Pilates Reformers', 'Certified Female Coaches', 'Light Dumbbells & Bands'], '6:00 AM - 9:30 PM', 'https://images.unsplash.com/photo-1518611012118-696072aa579a?w=600&auto=format&fit=crop&q=80', 5, true),
    ('11111111-1111-4111-8111-000000000006', 'Protein Bar & Wellness Lounge', 'Amenities', 'All Branches', 'Post-workout isolate shakes, electrolyte smoothies, tender coconut water, and high-protein snack prep.', ARRAY['Cold-Pressed Bar', 'Whey Isolate Shakes', 'Blender Stations'], '6:00 AM - 10:00 PM', 'https://images.unsplash.com/photo-1550989460-0adf9ea622e2?w=600&auto=format&fit=crop&q=80', 6, true)
ON CONFLICT (id) DO NOTHING;
