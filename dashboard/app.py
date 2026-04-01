"""
Employee Data Dashboard
Streamlit app for visualizing employee salary data
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from sqlalchemy import create_engine
import os

# Page config
st.set_page_config(
    page_title="Employee Salary Dashboard",
    page_icon="",
    layout="wide"
)

# Database connection
@st.cache_resource
def get_engine():
    db_url = os.getenv(
        'DATABASE_URL',
        'mysql+pymysql://root:password@localhost:3306/employee_db'
    )
    return create_engine(db_url)

@st.cache_data(ttl=300)
def load_data():
    """Load employee data from MySQL"""
    engine = get_engine()
    query = "SELECT * FROM employees ORDER BY processed_at DESC LIMIT 1000"
    return pd.read_sql(query, engine)

@st.cache_data(ttl=300)
def load_summary():
    """Load summary statistics"""
    engine = get_engine()
    query = "SELECT * FROM employee_summary"
    return pd.read_sql(query, engine)

def main():
    st.title("Employee Salary Dashboard")
    st.markdown("HR Analytics with Final Salary Calculations")
    
    # Load data
    try:
        df = load_data()
        summary = load_summary()
    except Exception as e:
        st.error(f"Error loading data: {e}")
        st.info("Ensure the ETL pipeline has run and MySQL is accessible")
        return
    
    # Sidebar filters (Task 7: Filter and search)
    st.sidebar.header("Search & Filter")
    
    # Search by name
    search_name = st.sidebar.text_input("Search by Name")
    
    # Filter by team
    teams = ['All'] + sorted(df['team'].unique().tolist())
    selected_team = st.sidebar.selectbox("Filter by Team", teams)
    
    # Salary range filter
    min_salary = int(df['final_salary'].min())
    max_salary = int(df['final_salary'].max())
    salary_range = st.sidebar.slider(
        "Final Salary Range",
        min_salary, max_salary,
        (min_salary, max_salary)
    )
    
    # Apply filters
    filtered_df = df.copy()
    
    if search_name:
        filtered_df = filtered_df[
            filtered_df['first_name'].str.contains(search_name, case=False, na=False)
        ]
    
    if selected_team != 'All':
        filtered_df = filtered_df[filtered_df['team'] == selected_team]
    
    filtered_df = filtered_df[
        (filtered_df['final_salary'] >= salary_range[0]) &
        (filtered_df['final_salary'] <= salary_range[1])
    ]
    
    # Metrics
    st.header("Key Metrics")
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        st.metric("Total Employees", len(filtered_df))
    with col2:
        st.metric("Avg Final Salary", f"${filtered_df['final_salary'].mean():,.0f}")
    with col3:
        st.metric("Total Payroll", f"${filtered_df['final_salary'].sum():,.0f}")
    with col4:
        st.metric("Avg Bonus %", f"{filtered_df['bonus_pct'].mean():.1f}%")
    
    # Charts
    st.header("Visualizations")
    
    col1, col2 = st.columns(2)
    
    with col1:
        # Salary by team
        fig1 = px.box(
            filtered_df,
            x='team',
            y='final_salary',
            title='Final Salary Distribution by Team',
            color='team'
        )
        st.plotly_chart(fig1, use_container_width=True)
    
    with col2:
        # Bonus % distribution
        fig2 = px.histogram(
            filtered_df,
            x='bonus_pct',
            nbins=20,
            title='Bonus % Distribution',
            color='senior_management'
        )
        st.plotly_chart(fig2, use_container_width=True)
    
    # Scatter plot: Base vs Final Salary
    st.header("Salary Comparison")
    fig3 = px.scatter(
        filtered_df,
        x='salary',
        y='final_salary',
        color='team',
        size='bonus_pct',
        hover_data=['first_name', 'gender'],
        title='Base Salary vs Final Salary (with Bonus)'
    )
    # Add diagonal line
    fig3.add_shape(
        type="line", line=dict(dash="dash"),
        x0=filtered_df['salary'].min(), y0=filtered_df['salary'].min(),
        x1=filtered_df['salary'].max(), y1=filtered_df['salary'].max()
    )
    st.plotly_chart(fig3, use_container_width=True)
    
    # Team summary
    st.header("Team Summary")
    if not summary.empty:
        st.dataframe(
            summary.style.format({
                'avg_base_salary': '${:,.2f}',
                'avg_final_salary': '${:,.2f}',
                'total_payroll': '${:,.2f}',
                'avg_bonus_pct': '{:.2f}%'
            }),
            use_container_width=True
        )
    
    # Employee table
    st.header("Employee Details")
    display_cols = [
        'first_name', 'gender', 'team', 'salary',
        'bonus_pct', 'final_salary', 'senior_management'
    ]
    
    # Format for display
    display_df = filtered_df[display_cols].copy()
    display_df['salary'] = display_df['salary'].apply(lambda x: f"${x:,.2f}")
    display_df['final_salary'] = display_df['final_salary'].apply(lambda x: f"${x:,.2f}")
    display_df['bonus_pct'] = display_df['bonus_pct'].apply(lambda x: f"{x:.2f}%")
    
    st.dataframe(display_df, use_container_width=True)
    
    # Download button
    csv = filtered_df.to_csv(index=False)
    st.download_button(
        "Download Filtered Data",
        csv,
        "employees_filtered.csv",
        "text/csv"
    )

if __name__ == "__main__":
    main()