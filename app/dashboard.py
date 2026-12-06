"""Giai đoạn 6 - Web App Demo (Streamlit).

Chạy:  streamlit run app/dashboard.py
"""

import time

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine, text

CITIES = ["bangkok", "london", "singapore", "tokyo"]
TARGET_OCCUPANCY, ALPHA_OCC, BETA_WEEKEND = 0.60, 0.40, 0.12
MIN_MULT, MAX_MULT = 0.70, 1.50

st.set_page_config(page_title="Big Data Dynamic Pricing", page_icon="🏨", layout="wide")


@st.cache_resource
def get_engine():
    return create_engine("postgresql+psycopg2://admin:password123@localhost:5433/pricing_db")


def query(sql, params=None):
    with get_engine().connect() as conn:
        return pd.read_sql(text(sql), conn, params=params)


def optimal_price(base, occ, weekend_ratio):
    mult = 1.0 + ALPHA_OCC * (occ - TARGET_OCCUPANCY) + BETA_WEEKEND * weekend_ratio
    return base * min(max(mult, MIN_MULT), MAX_MULT)


st.title("🏨 Hệ thống Phân tích Giá phòng & Đề xuất Mức giá Tối ưu (Big Data)")
st.caption(
    "Kiến trúc Lambda: RustFS Data Lake • Apache Spark (SQL, MLlib, Structured Streaming) "
    "• Apache Kafka • PostgreSQL • Streamlit"
)

tab1, tab2, tab3 = st.tabs(
    [
        "📊 1. Phân tích Thị trường (BI)",
        "⚡ 2. Đề xuất Giá Tối ưu Real-time (Kafka)",
        "🤖 3. Mô hình ML & Mô phỏng giá",
    ]
)

# ---------------------------------------------------------------------------
# TAB 1: PHÂN TÍCH THỊ TRƯỜNG (Batch Layer)
# ---------------------------------------------------------------------------
with tab1:
    try:
        stats = query("SELECT * FROM dataset_stats ORDER BY city")
        k = st.columns(4)
        k[0].metric("Tổng bản ghi đã xử lý", f"{int(stats['calendar_records'].sum()):,}")
        k[1].metric("Số listing", f"{int(stats['num_listings'].sum()):,}")
        k[2].metric("Số thành phố", len(stats))
        k[3].metric(
            "Tỷ lệ lấp đầy TB",
            f"{(stats['occupancy_rate'] * stats['calendar_records']).sum() / stats['calendar_records'].sum():.1%}",
        )

        df_market = query("SELECT * FROM market_analysis")
        df_market["Loại ngày"] = df_market["is_weekend"].map({1: "Cuối tuần", 0: "Ngày thường"})

        c1, c2 = st.columns(2)
        with c1:
            seg = (
                df_market.groupby(["city", "room_type"])
                .apply(lambda g: (g["avg_price_usd"] * g["total_records"]).sum() / g["total_records"].sum())
                .reset_index(name="avg_price_usd")
            )
            st.plotly_chart(
                px.bar(
                    seg, x="city", y="avg_price_usd", color="room_type", barmode="group",
                    title="Giá trung bình (USD/đêm) theo Thành phố & Loại phòng",
                    labels={"avg_price_usd": "Giá TB (USD)", "city": "Thành phố", "room_type": "Loại phòng"},
                ),
                width="stretch",
            )
        with c2:
            st.plotly_chart(
                px.bar(
                    df_market, x="room_type", y="avg_price_usd", color="Loại ngày", barmode="group",
                    facet_col="city", title="Chênh lệch giá Ngày thường vs Cuối tuần",
                    labels={"avg_price_usd": "Giá TB (USD)", "room_type": ""},
                ),
                width="stretch",
            )

        trend = query("SELECT * FROM monthly_trend ORDER BY city, month")
        c3, c4 = st.columns(2)
        with c3:
            st.plotly_chart(
                px.line(trend, x="month", y="avg_price_usd", color="city", markers=True,
                        title="Xu hướng giá theo tháng (mùa vụ)",
                        labels={"month": "Tháng", "avg_price_usd": "Giá TB (USD)"}),
                width="stretch",
            )
        with c4:
            st.plotly_chart(
                px.line(trend, x="month", y="occupancy_rate", color="city", markers=True,
                        title="Tỷ lệ lấp đầy theo tháng",
                        labels={"month": "Tháng", "occupancy_rate": "Tỷ lệ lấp đầy"}),
                width="stretch",
            )

        with st.expander("Bảng dữ liệu market_analysis (PostgreSQL)"):
            st.dataframe(df_market, width="stretch")
    except Exception as e:
        st.warning(f"Chưa có dữ liệu phân tích. Hãy chạy ETL (jobs/etl_processing.py) trước! ({e})")

# ---------------------------------------------------------------------------
# TAB 2: REAL-TIME DYNAMIC PRICING (Speed Layer)
# ---------------------------------------------------------------------------
with tab2:
    st.subheader("Bảng điều chỉnh Giá Tối ưu theo Thời gian thực (Kafka → Spark Structured Streaming)")
    st.latex(
        r"P_{opt} = P_{base}\times\left(1 + 0.40\,(O_{realtime}-0.60) + 0.12\,W_{ratio}\right),"
        r"\quad 0.7P_{base}\le P_{opt}\le 1.5P_{base}"
    )
    auto_refresh = st.toggle("Tự động làm mới mỗi 5 giây", value=False)

    try:
        df_rt = query("SELECT * FROM realtime_pricing ORDER BY city, room_type")
        df_rt["price_change_pct"] = (
            (df_rt["optimal_price_usd"] - df_rt["base_price_usd"]) / df_rt["base_price_usd"] * 100
        ).round(2)
        last = pd.to_datetime(df_rt["updated_at"]).max()
        st.caption(f"Cập nhật gần nhất (UTC): {last:%Y-%m-%d %H:%M:%S}")

        cols = st.columns(4)
        for idx, city in enumerate(CITIES):
            sub = df_rt[df_rt["city"] == city]
            if not sub.empty:
                cols[idx].metric(
                    label=f"📍 {city.upper()} — lấp đầy {sub['realtime_occupancy'].mean():.0%}",
                    value=f"${sub['optimal_price_usd'].mean():.2f}",
                    delta=f"{sub['price_change_pct'].mean():+.2f}% so với giá gốc",
                )

        hist = query(
            """
            SELECT updated_at, city, AVG(realtime_occupancy) AS occupancy,
                   AVG((optimal_price_usd - base_price_usd) / base_price_usd * 100) AS change_pct
            FROM realtime_pricing_history
            WHERE updated_at > NOW() - INTERVAL '30 minutes'
            GROUP BY updated_at, city ORDER BY updated_at
            """
        )
        h1, h2 = st.columns(2)
        with h1:
            st.plotly_chart(
                px.line(hist, x="updated_at", y="change_pct", color="city",
                        title="Biến động % điều chỉnh giá (30 phút gần nhất)",
                        labels={"updated_at": "Thời gian", "change_pct": "% so với giá gốc"}),
                width="stretch",
            )
        with h2:
            st.plotly_chart(
                px.line(hist, x="updated_at", y="occupancy", color="city",
                        title="Tỷ lệ đặt phòng real-time (cửa sổ trượt 2 phút)",
                        labels={"updated_at": "Thời gian", "occupancy": "Tỷ lệ đặt"}),
                width="stretch",
            )

        st.dataframe(
            df_rt[["city", "room_type", "event_count", "realtime_occupancy", "weekend_ratio",
                   "base_price_usd", "optimal_price_usd", "price_change_pct", "window_end"]]
            .style.format({
                "realtime_occupancy": "{:.1%}",
                "weekend_ratio": "{:.1%}",
                "base_price_usd": "${:.2f}",
                "optimal_price_usd": "${:.2f}",
                "price_change_pct": "{:+.2f}%",
            }),
            width="stretch",
        )
    except Exception:
        st.info(
            "Đang chờ luồng dữ liệu từ Kafka + Spark Streaming... "
            "Hãy bật Streaming Job và Kafka Producer."
        )

    if auto_refresh:
        time.sleep(5)
        st.rerun()

# ---------------------------------------------------------------------------
# TAB 3: MÔ HÌNH ML & SIMULATOR
# ---------------------------------------------------------------------------
with tab3:
    col_left, col_right = st.columns([1, 1])

    with col_left:
        st.subheader("Kết quả Huấn luyện Spark MLlib")
        try:
            df_metrics = query("SELECT * FROM model_metrics ORDER BY rmse")
            best = df_metrics.iloc[0]["model_name"]
            st.dataframe(
                df_metrics.style.format(
                    {"rmse": "{:.2f}", "mae": "{:.2f}", "r2_score": "{:.4f}", "train_seconds": "{:.0f}s"}
                ),
                width="stretch", hide_index=True,
            )
            st.success(f"🏆 Mô hình tốt nhất (RMSE thấp nhất): **{best}**")
            fi = query("SELECT feature, importance FROM feature_importance ORDER BY importance DESC LIMIT 12")
            st.plotly_chart(
                px.bar(fi.iloc[::-1], x="importance", y="feature", orientation="h",
                       title=f"Mức độ ảnh hưởng của đặc trưng ({best})",
                       labels={"importance": "Độ quan trọng", "feature": ""}),
                width="stretch",
            )
        except Exception:
            st.info("Chưa có dữ liệu đánh giá mô hình. Hãy chạy jobs/train_model.py.")

    with col_right:
        st.subheader("Công cụ Tính giá Đề xuất Tối ưu")
        try:
            rooms = query("SELECT DISTINCT room_type FROM segment_baseline ORDER BY 1")["room_type"].tolist()
        except Exception:
            rooms = ["Entire home/apt", "Private room", "Hotel room", "Shared room"]
        sim_city = st.selectbox("Chọn thành phố", CITIES)
        sim_room = st.selectbox("Loại phòng", rooms)
        sim_occ = st.slider("Tỷ lệ lấp đầy khu vực hiện tại (%)", 0, 100, 75) / 100.0
        sim_weekend = st.checkbox("Đặt vào cuối tuần (Thứ 6 - Thứ 7)", value=True)

        if st.button("Tính mức giá tối ưu", type="primary"):
            try:
                base_df = query(
                    "SELECT base_price_usd, historical_occupancy FROM segment_baseline "
                    "WHERE city = :city AND room_type = :room",
                    {"city": sim_city, "room": sim_room},
                )
            except Exception:
                base_df = pd.DataFrame()
            if base_df.empty:
                st.warning("Không có giá cơ sở cho phân khúc này, dùng mặc định $100.")
                base_p, hist_occ = 100.0, None
            else:
                base_p = float(base_df["base_price_usd"].iloc[0])
                hist_occ = float(base_df["historical_occupancy"].iloc[0])
            opt_p = optimal_price(base_p, sim_occ, 1.0 if sim_weekend else 0.0)

            st.success(f"💰 Giá cơ sở thị trường: **${base_p:.2f} / đêm**")
            if hist_occ is not None:
                st.caption(f"Tỷ lệ lấp đầy lịch sử của phân khúc: {hist_occ:.1%}")
            st.metric("🎯 Mức giá đề xuất tối ưu", f"${opt_p:.2f} / đêm", f"{(opt_p - base_p) / base_p * 100:+.1f}%")

            curve = pd.DataFrame({"occupancy": [i / 100 for i in range(0, 101, 5)]})
            curve["Ngày thường"] = curve["occupancy"].apply(lambda o: optimal_price(base_p, o, 0.0))
            curve["Cuối tuần"] = curve["occupancy"].apply(lambda o: optimal_price(base_p, o, 1.0))
            fig = px.line(
                curve.melt(id_vars="occupancy", var_name="Loại ngày", value_name="price"),
                x="occupancy", y="price", color="Loại ngày",
                title="Đường cong giá tối ưu theo tỷ lệ lấp đầy",
                labels={"occupancy": "Tỷ lệ lấp đầy", "price": "Giá đề xuất (USD)"},
            )
            fig.add_hline(y=base_p, line_dash="dot", annotation_text="Giá cơ sở")
            fig.add_vline(x=sim_occ, line_dash="dash")
            st.plotly_chart(fig, width="stretch")

