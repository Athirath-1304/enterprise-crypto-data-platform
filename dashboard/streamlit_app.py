"""
Enhanced Streamlit Dashboard for Crypto ETL Pipeline
Shows metrics, trends, data freshness, and allows filtering by symbol and date range.
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from datetime import datetime, timedelta, date
import duckdb
import os
from pathlib import Path

# Page configuration
st.set_page_config(
    page_title="Crypto ETL Pipeline Dashboard",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS for better styling
st.markdown("""
<style>
    .main-header {
        font-size: 2.5rem;
        color: #1f77b4;
        text-align: center;
        margin-bottom: 2rem;
    }
    .metric-card {
        background-color: #f0f2f6;
        padding: 1rem;
        border-radius: 0.5rem;
        border-left: 4px solid #1f77b4;
    }
    .success-metric {
        border-left-color: #28a745;
    }
    .warning-metric {
        border-left-color: #ffc107;
    }
    .error-metric {
        border-left-color: #dc3545;
    }
</style>
""", unsafe_allow_html=True)

# Configuration
S3_BUCKET = "gde-crypto-lake-athirathb13"
S3_BASE = f"s3://{S3_BUCKET}/crypto_prices"

@st.cache_data(ttl=300)  # Cache for 5 minutes
def load_metrics_data():
    """Load metrics data from S3."""
    try:
        con = duckdb.connect()
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute("SET s3_region='us-east-2';")
        
        # Try to read metrics from S3
        metrics_query = f"""
        SELECT * FROM read_parquet('{S3_BASE}/metrics/date=*/metrics-*.parquet')
        ORDER BY created_at DESC
        """
        
        metrics_df = con.execute(metrics_query).fetchdf()
        con.close()
        
        if metrics_df.empty:
            st.warning("No metrics data found. Please ensure the ETL pipeline has run.")
            return pd.DataFrame()
        
        # Convert timestamp columns
        timestamp_cols = ['start_time', 'end_time', 'created_at', 'watermark_before', 'watermark_after']
        for col in timestamp_cols:
            if col in metrics_df.columns:
                metrics_df[col] = pd.to_datetime(metrics_df[col])
        
        return metrics_df
        
    except Exception as e:
        st.error(f"Error loading metrics data: {e}")
        return pd.DataFrame()

@st.cache_data(ttl=300)
def load_crypto_data():
    """Load crypto price data from S3."""
    try:
        con = duckdb.connect()
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute("SET s3_region='us-east-2';")
        
        # Read crypto data from S3
        crypto_query = f"""
        SELECT * FROM read_parquet('{S3_BASE}/ingestion_date=*/part-*.parquet')
        ORDER BY last_updated DESC
        """
        
        crypto_df = con.execute(crypto_query).fetchdf()
        con.close()
        
        if crypto_df.empty:
            st.warning("No crypto data found. Please ensure the ETL pipeline has run.")
            return pd.DataFrame()
        
        # Convert timestamp columns
        if 'last_updated' in crypto_df.columns:
            crypto_df['last_updated'] = pd.to_datetime(crypto_df['last_updated'])
        
        return crypto_df
        
    except Exception as e:
        st.error(f"Error loading crypto data: {e}")
        return pd.DataFrame()

@st.cache_data(ttl=300)
def load_watermark():
    """Load current watermark from S3."""
    try:
        con = duckdb.connect()
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute("SET s3_region='us-east-2';")
        
        watermark_query = f"SELECT * FROM read_json_auto('{S3_BASE}/_state/watermark.json')"
        watermark_df = con.execute(watermark_query).fetchdf()
        con.close()
        
        if not watermark_df.empty:
            return pd.to_datetime(watermark_df.iloc[0]['watermark'])
        return None
        
    except Exception as e:
        st.debug(f"Could not load watermark: {e}")
        return None

def main():
    """Main dashboard function."""
    
    # Header
    st.markdown('<h1 class="main-header">🚀 Crypto ETL Pipeline Dashboard</h1>', unsafe_allow_html=True)
    
    # Load data
    metrics_df = load_metrics_data()
    crypto_df = load_crypto_data()
    current_watermark = load_watermark()
    
    # Sidebar filters
    st.sidebar.header("📊 Dashboard Filters")
    
    # Date range filter
    if not metrics_df.empty:
        min_date = metrics_df['run_date'].min()
        max_date = metrics_df['run_date'].max()
        
        date_range = st.sidebar.date_input(
            "Select Date Range",
            value=(date.today() - timedelta(days=7), date.today()),
            min_value=pd.to_datetime(min_date).date(),
            max_value=pd.to_datetime(max_date).date()
        )
        
        if len(date_range) == 2:
            start_date, end_date = date_range
            metrics_df = metrics_df[
                (pd.to_datetime(metrics_df['run_date']).dt.date >= start_date) &
                (pd.to_datetime(metrics_df['run_date']).dt.date <= end_date)
            ]
    
    # Symbol filter for crypto data
    if not crypto_df.empty:
        available_symbols = sorted(crypto_df['symbol'].unique())
        selected_symbols = st.sidebar.multiselect(
            "Select Cryptocurrencies",
            options=available_symbols,
            default=available_symbols[:5]  # Default to first 5
        )
        
        if selected_symbols:
            crypto_df = crypto_df[crypto_df['symbol'].isin(selected_symbols)]
    
    # Main dashboard content
    col1, col2, col3, col4 = st.columns(4)
    
    # Key metrics
    if not metrics_df.empty:
        with col1:
            total_runs = len(metrics_df)
            st.metric("Total Runs", total_runs)
        
        with col2:
            success_rate = (metrics_df['success'].sum() / len(metrics_df)) * 100
            st.metric("Success Rate", f"{success_rate:.1f}%")
        
        with col3:
            avg_duration = metrics_df['execution_time_seconds'].mean()
            st.metric("Avg Duration", f"{avg_duration:.1f}s")
        
        with col4:
            total_rows = metrics_df['output_rows'].sum()
            st.metric("Total Rows", f"{total_rows:,}")
    
    # Data freshness indicator
    if current_watermark:
        st.markdown("### 📅 Data Freshness")
        time_since_update = datetime.now(current_watermark.tzinfo) - current_watermark
        
        if time_since_update.total_seconds() < 3600:  # Less than 1 hour
            freshness_status = "🟢 Fresh"
            freshness_color = "success"
        elif time_since_update.total_seconds() < 86400:  # Less than 24 hours
            freshness_status = "🟡 Stale"
            freshness_color = "warning"
        else:
            freshness_status = "🔴 Outdated"
            freshness_color = "error"
        
        st.markdown(f"""
        <div class="metric-card {freshness_color}-metric">
            <h4>Last Update: {freshness_status}</h4>
            <p>Watermark: {current_watermark.strftime('%Y-%m-%d %H:%M:%S UTC')}</p>
            <p>Time since update: {time_since_update}</p>
        </div>
        """, unsafe_allow_html=True)
    
    # Charts section
    st.markdown("### 📈 Performance Trends")
    
    if not metrics_df.empty:
        # Row count trend
        fig_rows = px.line(
            metrics_df,
            x='run_date',
            y='output_rows',
            title='Daily Row Counts (Last 7 Days)',
            labels={'output_rows': 'Rows Processed', 'run_date': 'Date'}
        )
        fig_rows.update_layout(height=400)
        st.plotly_chart(fig_rows, use_container_width=True)
        
        # Success vs Failure trend
        success_failure_df = metrics_df.groupby(['run_date', 'success']).size().unstack(fill_value=0)
        fig_success = px.bar(
            success_failure_df,
            title='Success vs Failure Counts',
            labels={'value': 'Count', 'run_date': 'Date'}
        )
        fig_success.update_layout(height=400)
        st.plotly_chart(fig_success, use_container_width=True)
        
        # Execution time trend
        fig_duration = px.scatter(
            metrics_df,
            x='run_date',
            y='execution_time_seconds',
            title='Execution Time Trend',
            labels={'execution_time_seconds': 'Duration (seconds)', 'run_date': 'Date'}
        )
        fig_duration.update_layout(height=400)
        st.plotly_chart(fig_duration, use_container_width=True)
    
    # Crypto data visualization
    if not crypto_df.empty:
        st.markdown("### 💰 Cryptocurrency Data")
        
        # Price comparison
        fig_prices = px.bar(
            crypto_df,
            x='symbol',
            y='price',
            title='Current Crypto Prices',
            labels={'price': 'Price (USD)', 'symbol': 'Symbol'}
        )
        fig_prices.update_layout(height=400)
        st.plotly_chart(fig_prices, use_container_width=True)
        
        # Market cap vs volume
        fig_market = px.scatter(
            crypto_df,
            x='market_cap',
            y='volume_24h',
            size='price',
            color='symbol',
            title='Market Cap vs 24h Volume',
            labels={'market_cap': 'Market Cap (USD)', 'volume_24h': '24h Volume (USD)'}
        )
        fig_market.update_layout(height=400)
        st.plotly_chart(fig_market, use_container_width=True)
    
    # Recent runs table
    if not metrics_df.empty:
        st.markdown("### 📋 Recent Pipeline Runs")
        
        # Display recent runs
        recent_runs = metrics_df.head(10)[[
            'dag_run_id', 'task_id', 'run_date', 'execution_time_seconds',
            'input_rows', 'output_rows', 'success', 'created_at'
        ]].copy()
        
        # Format columns
        recent_runs['execution_time_seconds'] = recent_runs['execution_time_seconds'].round(2)
        recent_runs['created_at'] = pd.to_datetime(recent_runs['created_at']).dt.strftime('%Y-%m-%d %H:%M:%S')
        
        st.dataframe(recent_runs, use_container_width=True)
    
    # Footer
    st.markdown("---")
    st.markdown("""
    <div style='text-align: center; color: #666;'>
        <p>🔄 Data refreshes every 5 minutes | 📊 Powered by Streamlit & Plotly</p>
    </div>
    """, unsafe_allow_html=True)

if __name__ == "__main__":
    main()
