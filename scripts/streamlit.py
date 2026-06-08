import streamlit as st
import pandas as pd
import psycopg2
import plotly.express as px

# ========================
# 1. Database Connection
# ========================
@st.cache_resource
def get_connection():
    try:
        conn = psycopg2.connect(
            host="fraud-postgres", 
            port="5432",
            database="fraud_dw",
            user="postgres",
            password="postgres"
        )
        return conn
    except Exception as e:
        st.error(f"❌ Database connection failed: {e}")
        return None

# ========================
# 2. Load Data using SQL JOIN (Fastest Way)
# ========================
@st.cache_data
def load_data():
    conn = get_connection()
    if conn is None:
        return pd.DataFrame()

    try:
        # 1. We remove LIMIT to get ALL categories from the million rows
        # We only select the columns we need to keep the RAM usage low
        query = """
        SELECT customer_id, transaction_amount, is_fraud, risk_level, 
               product_category, payment_method, device_used, customer_location
        FROM dw.fact_transactions
        """
        df = pd.read_sql(query, conn)

        # 2. Data Cleaning: Remove any trailing spaces that might cause "Electronics " to be different from "Electronics"
        if 'product_category' in df.columns:
            df['product_category'] = df['product_category'].str.strip()

        if "transaction_amount" in df.columns:
            df["transaction_amount"] = pd.to_numeric(df["transaction_amount"], errors="coerce")

        return df

    except Exception as e:
        st.error(f"❌ Error loading data: {e}")
        return pd.DataFrame()

# ========================
# 3. UI & Dashboard Layout
# ========================
st.set_page_config(page_title="Fraud Detection Analytics", layout="wide")
st.title("🛡️ Fraud Data Warehouse Analytics Dashboard")
st.markdown("---")

df = load_data()

if df.empty:
    st.warning("⚠️ No data available. Please check your database.")
    st.stop()

# ========================
# 4. KPIs
# ========================
kpi1, kpi2, kpi3, kpi4 = st.columns(4)

with kpi1:
    total_rev = df['transaction_amount'].sum() if 'transaction_amount' in df.columns else 0
    st.metric("💰 Total Revenue", f"${total_rev:,.2f}")

with kpi2:
    st.metric("🧾 Total Transactions", f"{len(df):,}")

with kpi3:
    st.metric("👤 Unique Customers", f"{df['customer_id'].nunique():,}")

with kpi4:
    fraud_rate = (df['is_fraud'].mean() * 100) if 'is_fraud' in df.columns else 0
    st.metric("🚩 Fraud Rate", f"{fraud_rate:.2f}%")

st.markdown("---")

# ========================
# 5. Sidebar Filters
# ========================
st.sidebar.header("🔍 Global Filters")

if 'product_category' in df.columns:
    categories = df['product_category'].dropna().unique()
    selected_cat = st.sidebar.multiselect("Product Category", categories, default=categories)
    df = df[df['product_category'].isin(selected_cat)]

if 'payment_method' in df.columns:
    methods = df['payment_method'].dropna().unique()
    selected_meth = st.sidebar.multiselect("Payment Method", methods, default=methods)
    df = df[df['payment_method'].isin(selected_meth)]

if 'risk_level' in df.columns:
    risks = df['risk_level'].dropna().unique()
    selected_risk = st.sidebar.multiselect("Risk Level", risks, default=risks)
    df = df[df['risk_level'].isin(selected_risk)]

# ========================
# 6. Visualizations
# ========================
row1_col1, row1_col2 = st.columns(2)

with row1_col1:
    if 'product_category' in df.columns:
        fig1 = px.bar(df, x="product_category", y="transaction_amount", 
                      title="Revenue by Product Category", color="product_category",
                      labels={'transaction_amount': 'Total Revenue', 'product_category': 'Category'},
                      template="plotly_white")
        st.plotly_chart(fig1, use_container_width=True)

with row1_col2:
    if 'customer_location' in df.columns:
        fig2 = px.pie(df, names="customer_location", title="Transactions by Location",
                      hole=0.4, template="plotly_white")
        st.plotly_chart(fig2, use_container_width=True)

row2_col1, row2_col2 = st.columns(2)

with row2_col1:
    if 'payment_method' in df.columns:
        fig3 = px.histogram(df, x="payment_method", title="Payment Method Popularity",
                            color="payment_method", template="plotly_white")
        st.plotly_chart(fig3, use_container_width=True)

with row2_col2:
    if 'risk_level' in df.columns:
        fig4 = px.pie(df, names="risk_level", title="Fraud Risk Level Analysis",
                      color_discrete_sequence=px.colors.sequential.RdBu, template="plotly_white")
        st.plotly_chart(fig4, use_container_width=True)

st.markdown("---")
st.subheader("📄 Transaction Detail Warehouse View")
st.dataframe(df, use_container_width=True)