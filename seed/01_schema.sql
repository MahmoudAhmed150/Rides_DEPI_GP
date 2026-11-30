CREATE SCHEMA IF NOT EXISTS src;

CREATE TABLE IF NOT EXISTS src.customers (
    customer_id   TEXT PRIMARY KEY,
    updated_at    TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS src.locations (
    location_id   SERIAL PRIMARY KEY,
    location_name TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS src.bookings (
    booking_id          BIGINT PRIMARY KEY,
    booking_code        TEXT NOT NULL,
    customer_id         TEXT NOT NULL REFERENCES src.customers(customer_id),
    booking_ts          TIMESTAMP NOT NULL,
    booking_status      TEXT NOT NULL,
    vehicle_type        TEXT NOT NULL,
    pickup_location_id  INT NOT NULL REFERENCES src.locations(location_id),
    drop_location_id    INT NOT NULL REFERENCES src.locations(location_id),
    avg_vtat            NUMERIC(6,2),
    avg_ctat            NUMERIC(6,2),
    updated_at          TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS src.cancellations (
    booking_id    BIGINT PRIMARY KEY REFERENCES src.bookings(booking_id),
    cancelled_by  TEXT NOT NULL CHECK (cancelled_by IN ('Customer', 'Driver', 'Incomplete')),
    reason        TEXT,
    updated_at    TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS src.ride_details (
    booking_id        BIGINT PRIMARY KEY REFERENCES src.bookings(booking_id),
    ride_distance_km  NUMERIC(8,2),
    driver_rating     NUMERIC(3,1),
    customer_rating   NUMERIC(3,1),
    updated_at        TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS src.payments (
    booking_id      BIGINT PRIMARY KEY REFERENCES src.bookings(booking_id),
    booking_value   NUMERIC(10,2),
    payment_method  TEXT,
    updated_at      TIMESTAMP NOT NULL DEFAULT now()
);

-- Used later for incremental extraction by date
CREATE INDEX IF NOT EXISTS ix_bookings_ts         ON src.bookings(booking_ts);
CREATE INDEX IF NOT EXISTS ix_bookings_updated_at ON src.bookings(updated_at);