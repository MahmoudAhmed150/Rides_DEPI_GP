"""Rides analytics dashboard (Streamlit) reading the Gold Delta tables directly from MinIO."""
import os

import pandas as pd
import plotly.express as px
import streamlit as st
from deltalake import DeltaTable

st.set_page_config(page_title="Rides Analytics", layout="wide")


@st.cache_data(ttl=600)
def read_gold(table: str) -> pd.DataFrame:
    """Read one Gold Delta table straight from MinIO."""
    base = os.environ.get("GOLD_PATH", f"s3://{os.environ.get('LAKE_BUCKET', 'lake')}/gold")
    opts = None
    if base.startswith("s3://"):
        opts = {
            "AWS_ENDPOINT_URL": os.environ["S3_ENDPOINT"],
            "AWS_ACCESS_KEY_ID": os.environ["S3_ACCESS_KEY"],
            "AWS_SECRET_ACCESS_KEY": os.environ["S3_SECRET_KEY"],
            "AWS_REGION": "us-east-1",
            "AWS_ALLOW_HTTP": "true",
        }
    return DeltaTable(f"{base}/{table}", storage_options=opts).to_pandas()


def load_data() -> tuple[pd.DataFrame, pd.DataFrame]:
    fact = read_gold("fact_bookings")
    dates = read_gold("dim_date")[["date_key", "date", "month", "month_name", "day_of_week", "is_weekend"]]
    locs = read_gold("dim_location").rename(columns={"location_key": "pickup_location_key",
                                                     "location_name": "pickup_location"})
    fact = fact.merge(dates, on="date_key", how="inner").merge(locs, on="pickup_location_key", how="left")
    fact["date"] = pd.to_datetime(fact["date"])
    return fact, read_gold("agg_cancellation_reasons")


fact, reasons = load_data()

# ---------------- Sidebar filters ----------------
st.sidebar.header("Filters")
min_d, max_d = fact["date"].min().date(), fact["date"].max().date()
date_range = st.sidebar.date_input("Date range", (min_d, max_d), min_value=min_d, max_value=max_d)
vehicles = st.sidebar.multiselect("Vehicle type", sorted(fact["vehicle_type"].dropna().unique()))

df = fact
if isinstance(date_range, tuple) and len(date_range) == 2:
    df = df[(df["date"].dt.date >= date_range[0]) & (df["date"].dt.date <= date_range[1])]
if vehicles:
    df = df[df["vehicle_type"].isin(vehicles)]
    reasons = reasons[reasons["vehicle_type"].isin(vehicles)]

if df.empty:
    st.warning("No bookings match the selected filters.")
    st.stop()

completed = df[df["is_completed"].astype(bool)]
total = len(df)

# ---------------- KPI row ----------------
st.title("🚗 Rides Analytics")
k1, k2, k3, k4, k5 = st.columns(5)
k1.metric("Bookings", f"{total:,}")
k2.metric("Completion rate", f"{len(completed) / total:.1%}")
k3.metric("Cancellation rate", f"{df['outcome'].isin(['Customer Cancelled', 'Driver Cancelled']).mean():.1%}")
k4.metric("Revenue", f"{completed['booking_value'].sum():,.0f}")
k5.metric("Avg driver rating", f"{completed['driver_rating'].mean():.2f}")

tab1, tab2, tab3, tab4 = st.tabs(["Overview", "Demand & Supply", "Cancellations", "Anomalies"])

# ---------------- Overview ----------------
with tab1:
    daily = (df.groupby("date")
               .agg(bookings=("booking_id", "count"), completed=("is_completed", "sum"))
               .reset_index())
    st.plotly_chart(px.line(daily, x="date", y=["bookings", "completed"], title="Bookings per day"),
                    use_container_width=True)

    c1, c2 = st.columns(2)
    outcome = df["outcome"].value_counts().reset_index()
    c1.plotly_chart(px.bar(outcome, x="outcome", y="count", title="Booking outcomes"), use_container_width=True)
    rev = completed.groupby("vehicle_type")["booking_value"].sum().sort_values().reset_index()
    c2.plotly_chart(px.bar(rev, x="booking_value", y="vehicle_type", orientation="h",
                           title="Revenue by vehicle type"), use_container_width=True)

# ---------------- Demand & supply ----------------
with tab2:
    top = df["pickup_location"].value_counts().head(15).index
    heat = (df[df["pickup_location"].isin(top)]
              .assign(no_driver=lambda x: x["outcome"].eq("No Driver Found"))
              .groupby(["pickup_location", "booking_hour"])["no_driver"].mean()
              .reset_index())
    st.plotly_chart(
        px.density_heatmap(heat, x="booking_hour", y="pickup_location", z="no_driver", histfunc="avg",
                           nbinsx=24, color_continuous_scale="Reds",
                           title="'No driver found' rate — top 15 pickup areas × hour"),
        use_container_width=True)

    by_hour = (df.groupby("booking_hour")
                 .agg(bookings=("booking_id", "count"), avg_wait=("avg_vtat_min", "mean"))
                 .reset_index())
    st.plotly_chart(px.bar(by_hour, x="booking_hour", y="bookings", color="avg_wait",
                           title="Bookings by hour (color = avg driver arrival time, min)"),
                    use_container_width=True)

# ---------------- Cancellations ----------------
with tab3:
    c1, c2 = st.columns(2)
    who = df[df["cancelled_by"].notna()]["cancelled_by"].value_counts().reset_index()
    c1.plotly_chart(px.pie(who, names="cancelled_by", values="count", title="Who cancels?"),
                    use_container_width=True)
    top_reasons = (reasons.groupby(["cancelled_by", "cancellation_reason"])["bookings"].sum()
                          .sort_values(ascending=False).head(12).reset_index())
    c2.plotly_chart(px.bar(top_reasons, x="bookings", y="cancellation_reason", color="cancelled_by",
                           orientation="h", title="Top cancellation reasons"), use_container_width=True)

# ---------------- Anomalies ----------------
with tab4:
    flags = [c for c in df.columns if c.startswith("flag_")]
    counts = df[flags].astype(bool).sum().rename("rows").reset_index().rename(columns={"index": "check"})
    st.plotly_chart(px.bar(counts, x="check", y="rows", title="Rows flagged by each data-quality check"),
                    use_container_width=True)
    st.dataframe(df[df["is_anomaly"].astype(bool)]
                 [["booking_code", "date", "vehicle_type", "outcome", "booking_value",
                   "ride_distance_km", "fare_per_km", "avg_vtat_min", *flags]].head(500),
                 use_container_width=True)