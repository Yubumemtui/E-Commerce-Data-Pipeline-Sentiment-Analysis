import streamlit as st
import pymongo
import pandas as pd
import os

st.set_page_config(page_title="Tiki Real-time Big Data Dashboard", layout="wide")

st.title("📊 Hệ thống Giám sát Cảnh báo Tiêu cực Thời gian thực (Tiki)")
st.caption("Kiến trúc: Apache Kafka → Spark Structured Streaming (MLlib) → MongoDB")

# Kết nối MongoDB
@st.cache_resource
def get_mongo_collection():
    client = pymongo.MongoClient("mongodb://localhost:27017/")
    return client["tiki_bigdata"]["realtime_alerts"]

# Đọc thông tin sản phẩm để ghép tên hiển thị cho trực quan
@st.cache_data
def load_products_lookup():
    for path in ["products.csv", "data/raw/products.csv", "data/products.csv"]:
        if os.path.exists(path):
            df = pd.read_csv(path, usecols=["id", "name", "category", "seller_name", "price"])
            return df.drop_duplicates(subset=["id"])
    return pd.DataFrame(columns=["id", "name", "category", "seller_name", "price"])

collection = get_mongo_collection()
products_df = load_products_lookup()

# Nút làm mới dữ liệu thời gian thực
if st.button("🔄 Làm mới dữ liệu từ MongoDB"):
    st.cache_resource.clear()

alerts_raw = list(collection.find({}, {"_id": 0}))

if not alerts_raw:
    st.warning("Chưa có dữ liệu cảnh báo trong MongoDB. Hãy chạy Kafka Producer và Spark Streaming!")
else:
    alerts_df = pd.DataFrame(alerts_raw)
    
    # Ghép thêm tên sản phẩm và danh mục nếu tìm thấy file products.csv
    if not products_df.empty:
        merged_df = alerts_df.merge(products_df, left_on="product_id", right_on="id", how="left")
    else:
        merged_df = alerts_df.copy()
        merged_df["name"] = "Sản phẩm ID: " + merged_df["product_id"].astype(str)
        merged_df["category"] = "Chưa phân loại"
        merged_df["seller_name"] = "N/A"

    # Thẻ chỉ số tổng quan (KPI Cards)
    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Tổng cảnh báo kích hoạt", f"{len(merged_df):,}")
    col2.metric("Số sản phẩm bị cảnh báo", f"{merged_df['product_id'].nunique():,}")
    col3.metric("Tổng review tiêu cực gom nhóm", f"{merged_df['negative_count'].sum():,}")
    col4.metric("Khung cửa sổ trượt", "2 phút / lần")

    st.divider()

    # Chia 2 cột hiển thị biểu đồ và bảng chi tiết
    left_col, right_col = st.columns([1.1, 1.4])

    with left_col:
        st.subheader("🚨 Top 10 sản phẩm nhận nhiều cảnh báo nhất")
        top_prod = merged_df.groupby(["product_id", "name"], dropna=False)["negative_count"].sum().reset_index()
        top_prod["label"] = top_prod["name"].fillna("ID " + top_prod["product_id"].astype(str)).str[:35] + "..."
        top_prod = top_prod.sort_values(by="negative_count", ascending=False).head(10)
        st.bar_chart(data=top_prod, x="label", y="negative_count", color="#e63946")

    with right_col:
        st.subheader("📋 Danh sách cảnh báo mới nhất từ MongoDB")
        display_cols = [c for c in ["window_start", "window_end", "product_id", "name", "category", "negative_count"] if c in merged_df.columns]
        st.dataframe(
            merged_df[display_cols].sort_values(by="window_start", ascending=False),
            use_container_width=True,
            height=400
        )