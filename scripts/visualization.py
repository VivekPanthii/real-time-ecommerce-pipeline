import pandas as pd
import streamlit as st
import altair as alt
import os
import time

# -----------------------------
# Paths to Gold Delta Tables
# -----------------------------
root_dir = "/home/vivekpanthi/DataEngineering/e_commerce_transaction_real_time_processing/data/gold"

paths = {
    "click_event": os.path.join(root_dir, "click_event", "delta"),
    "purchase_event": os.path.join(root_dir, "purchase_event", "delta"),
    "payment_event": os.path.join(root_dir, "payment_event", "delta"),
    "shipment_event": os.path.join(root_dir, "shipment_event", "delta"),
}

# -----------------------------
# Page Config
# -----------------------------
st.set_page_config(page_title="E-Commerce Dashboard", layout="wide")
st.title("📊 E-Commerce Gold Layer Dashboard")

# -----------------------------
# Load Gold Data
# -----------------------------
df_click = pd.read_parquet(paths["click_event"])
df_purchase = pd.read_parquet(paths["purchase_event"])
df_payment = pd.read_parquet(paths["payment_event"])
df_shipment = pd.read_parquet(paths["shipment_event"])

# -----------------------------
# Optional: KPI Cards (Total Counts)
# -----------------------------
st.subheader("High-Level KPIs")
col_click, col_purchase, col_payment, col_shipment = st.columns(4)
col_click.metric("Total Clicks", df_click["total_click"].sum())
col_purchase.metric("Total Revenue", df_purchase["total_revenue"].sum())
col_payment.metric("Payment Success %", round(df_payment["success_rate"].mean(),2))
col_shipment.metric("Delivery Success %", round(df_shipment["delivery_success_rate"].mean(),2))

time.sleep(5)

# # -----------------------------
# # Click Event Metrics
# # -----------------------------
# st.subheader("Click Events Metrics")
# col1, col2 = st.columns(2)

# # Bar chart with values on top
# click_bar = alt.Chart(df_click).mark_bar().encode(
#     x='event_type:N',
#     y='total_click:Q',
#     color='event_type:N',
#     tooltip=['event_type', 'total_click']
# )
# click_text = click_bar.mark_text(dy=-5, color='black', size=14).encode(text='total_click:Q')
# col1.altair_chart((click_bar + click_text).properties(title="Total Clicks by Event Type"), use_container_width=True)

# # Pie chart with values inside slices
# click_pie = alt.Chart(df_click).mark_arc().encode(
#     theta='total_click:Q',
#     color='event_type:N',
#     tooltip=['event_type', 'total_click']
# )
# click_pie_text = click_pie.mark_text(radius=70, size=14, color='black').encode(text='total_click:Q')
# col2.altair_chart((click_pie + click_pie_text).properties(title="Click Distribution by Event Type"), use_container_width=True)

# # -----------------------------
# # Purchase Event Metrics
# # -----------------------------
# st.subheader("Purchase Metrics")
# col1, col2 = st.columns(2)

# # Top 10 Products by Revenue (Bar)
# top_products = df_purchase.sort_values(by='total_revenue', ascending=False).head(10)
# purchase_bar = alt.Chart(top_products).mark_bar().encode(
#     x=alt.X('product_id:N', sort='-y', title='Product ID'),
#     y='total_revenue:Q',
#     color='product_id:N',
#     tooltip=['product_id', 'total_revenue', 'avg_order_value', 'number_of_transaction']
# )
# purchase_text = purchase_bar.mark_text(dy=-5, color='black', size=14).encode(text='total_revenue:Q')
# col1.altair_chart((purchase_bar + purchase_text).properties(title="Top 10 Products by Revenue"), use_container_width=True)

# # Revenue Distribution Pie
# avg_order_cat = df_purchase.groupby("category").agg(avg_order_value=("avg_order_value","mean")).reset_index()
# purchase_pie = alt.Chart(avg_order_cat).mark_arc().encode(
#     theta='avg_order_value:Q',
#     color='category:N',
#     tooltip=['category', 'avg_order_value']
# )
# purchase_pie_text = purchase_pie.mark_text(radius=70, size=14, color='black').encode(text='avg_order_value:Q')
# col2.altair_chart((purchase_pie + purchase_pie_text).properties(title="Revenue Distribution by Category"), use_container_width=True)

# # -----------------------------
# # Payment Metrics
# # -----------------------------
# st.subheader("Payment Metrics")
# col1, col2 = st.columns(2)

# payment_bar = alt.Chart(df_payment).mark_bar().encode(
#     x='payment_method:N',
#     y='success_rate:Q',
#     color='payment_method:N',
#     tooltip=['payment_method', 'success_rate']
# )
# payment_text = payment_bar.mark_text(dy=-5, color='black', size=14).encode(text='success_rate:Q')
# col1.altair_chart((payment_bar + payment_text).properties(title="Payment Success Rate by Method"), use_container_width=True)

# payment_pie = alt.Chart(df_payment).mark_arc().encode(
#     theta='success_rate:Q',
#     color='payment_method:N',
#     tooltip=['payment_method', 'success_rate']
# )
# payment_pie_text = payment_pie.mark_text(radius=70, size=14, color='black').encode(text='success_rate:Q')
# col2.altair_chart((payment_pie + payment_pie_text).properties(title="Payment Success Distribution"), use_container_width=True)

# # -----------------------------
# # Shipment Metrics
# # -----------------------------
# st.subheader("Shipment Metrics")
# col1, col2 = st.columns(2)

# shipment_bar = alt.Chart(df_shipment).mark_bar().encode(
#     x='carrier:N',
#     y='delivery_success_rate:Q',
#     color='carrier:N',
#     tooltip=['carrier', 'delivery_success_rate']
# )
# shipment_text = shipment_bar.mark_text(dy=-5, color='black', size=14).encode(text='delivery_success_rate:Q')
# col1.altair_chart((shipment_bar + shipment_text).properties(title="Shipment Delivery Success Rate by Carrier"), use_container_width=True)

# shipment_pie = alt.Chart(df_shipment).mark_arc().encode(
#     theta='delivery_success_rate:Q',
#     color='carrier:N',
#     tooltip=['carrier', 'delivery_success_rate']
# )
# shipment_pie_text = shipment_pie.mark_text(radius=70, size=14, color='black').encode(text='delivery_success_rate:Q')
# col2.altair_chart((shipment_pie + shipment_pie_text).properties(title="Shipment Success Distribution"), use_container_width=True)
