"""
DAG to fetch stock market data from Alpha Vantage API and load into Snowflake
using full refresh pattern with SQL transactions.

Place this file in: dags/market_data_dag.py
"""
from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime, timedelta
import requests
import logging

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

@dag(
    dag_id='market_data_full_refresh',
    default_args=default_args,
    description='Fetch market data from Alpha Vantage and load to Snowflake with full refresh',
    schedule_interval='0 18 * * 1-5',  # Run at 6 PM on weekdays (after market close)
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['market_data', 'alpha_vantage', 'snowflake'],
)
def market_data_pipeline():
    """
    Main DAG for market data pipeline with full refresh pattern.
    """
    
    @task()
    def validate_setup():
        """
        Validate that all required variables and connections are set up.
        """
        logging.info("Validating setup...")
        
        # Check if API key variable exists
        try:
            api_key = Variable.get("alpha_vantage_api_key")
            logging.info("✓ Alpha Vantage API key found")
        except KeyError:
            raise ValueError("Alpha Vantage API key not found in Airflow Variables!")
        
        # Check Snowflake connection
        try:
            hook = SnowflakeHook(snowflake_conn_id='snowflake_default')
            logging.info("✓ Snowflake connection configured")
        except Exception as e:
            raise ValueError(f"Snowflake connection error: {e}")
        
        return {"status": "validated", "api_key_exists": True}
    
    @task()
    def create_or_verify_table():
        """
        Ensure the target table exists in Snowflake with proper structure.
        """
        logging.info("Creating or verifying table structure...")
        
        table_name = "RAW.MARKET_APII"
        pk_name = f"PK_{table_name.split('.')[-1]}"
        
        ddl = f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            SYMBOL STRING NOT NULL,
            DATE   DATE   NOT NULL,
            OPEN   NUMBER(18,4),
            CLOSE  NUMBER(18,4),
            HIGH   NUMBER(18,4),
            LOW    NUMBER(18,4),
            VOLUME NUMBER(38,0),
            CONSTRAINT {pk_name} PRIMARY KEY (SYMBOL, DATE)
        );
        """
        
        hook = SnowflakeHook(snowflake_conn_id='snowflake_default')
        hook.run(ddl)
        
        logging.info(f"✓ Table {table_name} is ready")
        return {"table_name": table_name}
    
    @task()
    def fetch_market_data(symbol: str = "NVDA"):
        """
        Fetch last 90 days of market data from Alpha Vantage API.
        
        Args:
            symbol: Stock ticker symbol to fetch
            
        Returns:
            List of dictionaries with market data
        """
        logging.info(f"Fetching market data for {symbol}...")
        
        # Get API key from Airflow Variables
        api_key = Variable.get("alpha_vantage_api_key")
        
        url = (f"https://www.alphavantage.co/query?function=TIME_SERIES_DAILY"
               f"&symbol={symbol}&apikey={api_key}&outputsize=compact")
        
        try:
            response = requests.get(url, timeout=30)
            response.raise_for_status()
            data = response.json()
        except requests.exceptions.RequestException as e:
            raise ValueError(f"API request failed: {e}")
        
        # Parse time series data
        time_series = data.get("Time Series (Daily)")
        if not time_series:
            error_msg = data.get("Note") or data.get("Error Message") or "Unknown error"
            raise ValueError(f"No time series data returned: {error_msg}")
        
        # Filter last 90 days
        cutoff_date = datetime.now().date() - timedelta(days=90)
        
        market_data = []
        for date_str, values in time_series.items():
            date_obj = datetime.fromisoformat(date_str).date()
            if date_obj >= cutoff_date:
                market_data.append({
                    "symbol": symbol,
                    "date": date_str,
                    "open": float(values["1. open"]),
                    "high": float(values["2. high"]),
                    "low": float(values["3. low"]),
                    "close": float(values["4. close"]),
                    "volume": int(values["5. volume"])
                })
        
        # Sort by date (newest first)
        market_data.sort(key=lambda x: x["date"], reverse=True)
        
        logging.info(f"✓ Fetched {len(market_data)} records for {symbol}")
        return market_data
    
    @task()
    def load_to_snowflake_full_refresh(market_data: list, table_info: dict):
        """
        Load market data to Snowflake using full refresh pattern with SQL transaction.
        This implements DELETE ALL + INSERT pattern within a single transaction.
        
        Args:
            market_data: List of market data dictionaries
            table_info: Dictionary with table name
        """
        if not market_data:
            logging.warning("No data to load")
            return {"rows_loaded": 0}
        
        table_name = table_info["table_name"]
        logging.info(f"Loading {len(market_data)} rows to {table_name} with full refresh...")
        
        # Get Snowflake hook
        hook = SnowflakeHook(snowflake_conn_id='snowflake_default')
        
        # Prepare INSERT statement
        insert_sql = f"""
        INSERT INTO {table_name}
        (SYMBOL, DATE, OPEN, CLOSE, HIGH, LOW, VOLUME)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        """
        
        # Convert to tuples for batch insert
        data_tuples = [
            (
                row["symbol"],
                row["date"],
                row["open"],
                row["close"],
                row["high"],
                row["low"],
                row["volume"]
            )
            for row in market_data
        ]
        
        # Execute full refresh within a transaction
        try:
            conn = hook.get_conn()
            cursor = conn.cursor()
            
            # Start transaction
            cursor.execute("BEGIN")
            logging.info("Transaction started")
            
            # Delete all existing records
            delete_sql = f"DELETE FROM {table_name}"
            cursor.execute(delete_sql)
            logging.info(f"Deleted all existing records from {table_name}")
            
            # Insert new records
            cursor.executemany(insert_sql, data_tuples)
            logging.info(f"Inserted {len(data_tuples)} new records")
            
            # Commit transaction
            cursor.execute("COMMIT")
            logging.info("Transaction committed successfully")
            
            cursor.close()
            conn.close()
            
            logging.info(f"✓ Successfully loaded {len(data_tuples)} rows with full refresh")
            return {
                "rows_loaded": len(data_tuples),
                "table": table_name,
                "refresh_type": "full"
            }
            
        except Exception as e:
            # Rollback on error
            try:
                cursor.execute("ROLLBACK")
                logging.error("Transaction rolled back due to error")
            except:
                pass
            raise ValueError(f"Failed to load data: {e}")
    
    @task()
    def verify_data_load(load_result: dict):
        """
        Verify that data was loaded successfully by checking row count.
        
        Args:
            load_result: Result dictionary from load operation
        """
        logging.info("Verifying data load...")
        
        table_name = load_result["table"]
        expected_rows = load_result["rows_loaded"]
        
        hook = SnowflakeHook(snowflake_conn_id='snowflake_default')
        
        # Check row count
        count_sql = f"SELECT COUNT(*) FROM {table_name}"
        result = hook.get_first(count_sql)
        actual_rows = result[0] if result else 0
        
        logging.info(f"Expected rows: {expected_rows}, Actual rows: {actual_rows}")
        
        if actual_rows != expected_rows:
            raise ValueError(
                f"Data verification failed! Expected {expected_rows} rows but found {actual_rows}"
            )
        
        # Get sample data
        sample_sql = f"SELECT * FROM {table_name} ORDER BY DATE DESC LIMIT 5"
        sample_data = hook.get_records(sample_sql)
        
        logging.info("Sample data (latest 5 records):")
        for row in sample_data:
            logging.info(f"  {row}")
        
        logging.info("✓ Data verification successful")
        return {
            "verified": True,
            "row_count": actual_rows,
            "sample_size": len(sample_data)
        }
    
    # Define task dependencies
    validation = validate_setup()
    table_ready = create_or_verify_table()
    market_data = fetch_market_data(symbol="NVDA")
    load_result = load_to_snowflake_full_refresh(market_data, table_ready)
    verification = verify_data_load(load_result)
    
    # Set up the task flow
    validation >> table_ready >> market_data >> load_result >> verification

# Instantiate the DAG
dag_instance = market_data_pipeline()