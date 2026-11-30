import os

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()
engine = create_engine(
    f"postgresql+psycopg2://{os.environ['POSTGRES_USER']}:{os.environ['POSTGRES_PASSWORD']}"
    f"@localhost:5433/rides_db"
)

df = pd.read_csv("data/ncr_ride_bookings.csv")

# New unique internal key (source Booking IDs collide)
df["booking_id"] = range(1, len(df) + 1)
df["booking_ts"] = pd.to_datetime(df["Date"] + " " + df["Time"])

# ---------- customers ----------
customers = df[["Customer ID"]].drop_duplicates().rename(columns={"Customer ID": "customer_id"})

# ---------- locations ----------
loc_names = pd.concat([df["Pickup Location"], df["Drop Location"]]).drop_duplicates().sort_values()
locations = pd.DataFrame({"location_name": loc_names})

with engine.begin() as conn:
    conn.execute(text(
        "TRUNCATE src.payments, src.ride_details, src.cancellations, src.bookings, "
        "src.customers, src.locations RESTART IDENTITY CASCADE"
    ))
    customers.to_sql("customers", conn, schema="src", if_exists="append", index=False, chunksize=5000)
    locations.to_sql("locations", conn, schema="src", if_exists="append", index=False)
    loc_map = pd.read_sql("SELECT location_id, location_name FROM src.locations", conn)

loc_id = dict(zip(loc_map["location_name"], loc_map["location_id"]))

# ---------- bookings ----------
bookings = pd.DataFrame({
    "booking_id": df["booking_id"],
    "booking_code": df["Booking ID"],
    "customer_id": df["Customer ID"],
    "booking_ts": df["booking_ts"],
    "booking_status": df["Booking Status"],
    "vehicle_type": df["Vehicle Type"],
    "pickup_location_id": df["Pickup Location"].map(loc_id),
    "drop_location_id": df["Drop Location"].map(loc_id),
    "avg_vtat": df["Avg VTAT"],
    "avg_ctat": df["Avg CTAT"],
})

# ---------- cancellations ----------
cancel_rules = [
    ("Cancelled by Customer", "Customer", "Reason for cancelling by Customer"),
    ("Cancelled by Driver", "Driver", "Driver Cancellation Reason"),
    ("Incomplete", "Incomplete", "Incomplete Rides Reason"),
]
cancellations = pd.concat([
    pd.DataFrame({
        "booking_id": df.loc[df["Booking Status"] == status, "booking_id"],
        "cancelled_by": who,
        "reason": df.loc[df["Booking Status"] == status, reason_col],
    })
    for status, who, reason_col in cancel_rules
])

# ---------- ride_details + payments (only rides that actually started) ----------
started = df[df["Booking Status"].isin(["Completed", "Incomplete"])]
ride_details = pd.DataFrame({
    "booking_id": started["booking_id"],
    "ride_distance_km": started["Ride Distance"],
    "driver_rating": started["Driver Ratings"],
    "customer_rating": started["Customer Rating"],
})
payments = pd.DataFrame({
    "booking_id": started["booking_id"],
    "booking_value": started["Booking Value"],
    "payment_method": started["Payment Method"],
})

with engine.begin() as conn:
    for name, frame in [("bookings", bookings), ("cancellations", cancellations),
                        ("ride_details", ride_details), ("payments", payments)]:
        frame.to_sql(name, conn, schema="src", if_exists="append", index=False,
                     chunksize=5000, method="multi")
        print(f"{name}: {len(frame)} rows")

print(f"customers: {len(customers)} rows")
print(f"locations: {len(locations)} rows")