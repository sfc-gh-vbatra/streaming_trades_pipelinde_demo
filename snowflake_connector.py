"""
Snowflake database connector and setup utilities.
"""

import snowflake.connector
import pandas as pd
from snowflake.connector.pandas_tools import write_pandas
from sqlalchemy import create_engine, text
from snowflake.sqlalchemy import URL
from typing import List, Dict, Any, Optional
from contextlib import contextmanager
from pathlib import Path
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from loguru import logger
from config import settings


class SnowflakeConnector:
    """Handles Snowflake database connections and operations."""
    
    def __init__(self):
        self.connection_params = self._prepare_connection_params()
        self._engine = None
    
    def _load_private_key(self, private_key_path: str, passphrase: Optional[str] = None):
        """Load and parse the RSA private key from file."""
        try:
            key_path = Path(private_key_path)
            
            if not key_path.exists():
                raise FileNotFoundError(f"Private key file not found: {private_key_path}")
            
            with open(key_path, 'rb') as key_file:
                private_key_data = key_file.read()
            
            # Parse the private key
            if passphrase:
                passphrase_bytes = passphrase.encode('utf-8')
            else:
                passphrase_bytes = None
            
            private_key = serialization.load_pem_private_key(
                private_key_data,
                password=passphrase_bytes
            )
            
            # Convert to DER format for Snowflake
            private_key_der = private_key.private_bytes(
                encoding=serialization.Encoding.DER,
                format=serialization.PrivateFormat.PKCS8,
                encryption_algorithm=serialization.NoEncryption()
            )
            
            return private_key_der
            
        except Exception as e:
            logger.error(f"Failed to load private key from {private_key_path}: {e}")
            raise
    
    def _prepare_connection_params(self) -> dict:
        """Prepare connection parameters with private key authentication."""
        # Get base connection parameters
        base_params = settings.snowflake_connection_params.copy()
        
        # Remove private_key_path and private_key_passphrase from params
        private_key_path = base_params.pop('private_key_path')
        private_key_passphrase = base_params.pop('private_key_passphrase', None)
        
        # Load the private key
        private_key_der = self._load_private_key(private_key_path, private_key_passphrase)
        
        # Add the private key to connection params
        base_params['private_key'] = private_key_der
        
        return base_params
    
    @property
    def engine(self):
        """SQLAlchemy engine for Snowflake connection."""
        if self._engine is None:
            # For key pair authentication, we need to handle the private key differently
            # SQLAlchemy URL doesn't support private_key directly, so we'll use a custom creator
            from sqlalchemy import create_engine
            
            def creator():
                return snowflake.connector.connect(**self.connection_params)
            
            self._engine = create_engine(
                f"snowflake://{settings.snowflake_user}@{settings.snowflake_account}/"
                f"{settings.snowflake_database}/{settings.snowflake_schema}",
                creator=creator,
                pool_pre_ping=True
            )
        return self._engine
    
    @contextmanager
    def get_connection(self):
        """Context manager for Snowflake connection."""
        conn = None
        try:
            conn = snowflake.connector.connect(**self.connection_params)
            yield conn
        except Exception as e:
            logger.error(f"Snowflake connection error: {e}")
            raise
        finally:
            if conn:
                conn.close()
    
    def execute_sql(self, sql: str, params: Optional[Dict] = None) -> None:
        """Execute SQL statement."""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            try:
                if params:
                    cursor.execute(sql, params)
                else:
                    cursor.execute(sql)
                logger.debug(f"Executed SQL: {sql[:100]}...")
            except Exception as e:
                logger.error(f"SQL execution error: {e}")
                raise
            finally:
                cursor.close()
    
    def fetch_data(self, sql: str, params: Optional[Dict] = None) -> pd.DataFrame:
        """Execute SQL query and return results as DataFrame."""
        with self.get_connection() as conn:
            try:
                if params:
                    df = pd.read_sql(sql, conn, params=params)
                else:
                    df = pd.read_sql(sql, conn)
                logger.debug(f"Fetched {len(df)} rows")
                return df
            except Exception as e:
                logger.error(f"SQL fetch error: {e}")
                raise
    
    def write_dataframe(self, df: pd.DataFrame, table_name: str, 
                       schema: Optional[str] = None, if_exists: str = 'append') -> bool:
        """Write DataFrame to Snowflake table."""
        full_table_name = f"{schema}.{table_name}" if schema else table_name
        
        with self.get_connection() as conn:
            try:
                success, nchunks, nrows, _ = write_pandas(
                    conn=conn,
                    df=df,
                    table_name=table_name.upper(),
                    schema=schema.upper() if schema else settings.snowflake_schema.upper(),
                    database=settings.snowflake_database.upper(),
                    auto_create_table=True,
                    overwrite=(if_exists == 'replace'),
                    use_logical_type=True
                )
                
                if success:
                    logger.info(f"Successfully wrote {nrows} rows to {full_table_name}")
                    return True
                else:
                    logger.error(f"Failed to write to {full_table_name}")
                    return False
                    
            except Exception as e:
                logger.error(f"Error writing DataFrame to {full_table_name}: {e}")
                return False


class SnowflakeSetup:
    """Handles Snowflake database and schema setup."""
    
    def __init__(self, connector: SnowflakeConnector):
        self.connector = connector
    
    def setup_database_and_schema(self) -> None:
        """Create database and schema if they don't exist."""
        logger.info("Setting up Snowflake database and schema")
        
        # Create database
        create_db_sql = f"CREATE DATABASE IF NOT EXISTS {settings.snowflake_database}"
        self.connector.execute_sql(create_db_sql)
        
        # Use database
        use_db_sql = f"USE DATABASE {settings.snowflake_database}"
        self.connector.execute_sql(use_db_sql)
        
        # Create schema for raw data
        create_schema_sql = f"CREATE SCHEMA IF NOT EXISTS {settings.snowflake_schema}"
        self.connector.execute_sql(create_schema_sql)
        
        # Create schema for transformed data
        create_analytics_schema_sql = "CREATE SCHEMA IF NOT EXISTS ANALYTICS"
        self.connector.execute_sql(create_analytics_schema_sql)
        
        logger.info("Database and schema setup completed")
    
    def create_raw_tables(self) -> None:
        """Create raw data tables for streaming ingestion."""
        logger.info("Creating raw data tables")
        
        # Raw trades table with JSON format
        raw_trades_sql = f"""
        CREATE TABLE IF NOT EXISTS {settings.snowflake_schema}.RAW_TRADES (
            TRADE_ID VARCHAR(50) NOT NULL,
            TRADE_DATA VARIANT NOT NULL,
            INGESTION_TIME TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
            BATCH_ID VARCHAR(50),
            SOURCE_SYSTEM VARCHAR(20) DEFAULT 'TRADING_SIMULATOR'
        )
        """
        self.connector.execute_sql(raw_trades_sql)
        
        logger.info("Raw tables created successfully")
    
    def create_dynamic_tables(self) -> None:
        """Create Snowflake dynamic tables for real-time transformations."""
        logger.info("Creating dynamic tables for transformations")
        
        # 1. Real-time aggregated trades (1-minute windows) - JSON parsing
        minute_aggregates_sql = """
        CREATE OR REPLACE DYNAMIC TABLE ANALYTICS.TRADE_AGGREGATES_1MIN
        TARGET_LAG = '1 minute'
        WAREHOUSE = COMPUTE_WH
        AS
        WITH parsed_trades AS (
            SELECT 
                TRADE_ID,
                PARSE_JSON(TRADE_DATA):symbol::STRING AS SYMBOL,
                TO_TIMESTAMP(PARSE_JSON(TRADE_DATA):timestamp::STRING) AS TRADE_TIMESTAMP,
                PARSE_JSON(TRADE_DATA):price::FLOAT AS PRICE,
                PARSE_JSON(TRADE_DATA):volume::INTEGER AS VOLUME,
                PARSE_JSON(TRADE_DATA):bid::FLOAT AS BID,
                PARSE_JSON(TRADE_DATA):ask::FLOAT AS ASK,
                PARSE_JSON(TRADE_DATA):spread::FLOAT AS SPREAD,
                PARSE_JSON(TRADE_DATA):change_percent::FLOAT AS CHANGE_PERCENT,
                PARSE_JSON(TRADE_DATA):market_cap::BIGINT AS MARKET_CAP,
                PARSE_JSON(TRADE_DATA):exchange::STRING AS EXCHANGE,
                PARSE_JSON(TRADE_DATA):trade_type::STRING AS TRADE_TYPE,
                PARSE_JSON(TRADE_DATA):currency::STRING AS CURRENCY,
                PARSE_JSON(TRADE_DATA):market_session::STRING AS MARKET_SESSION,
                INGESTION_TIME,
                BATCH_ID
            FROM RAW_DATA.RAW_TRADES
        ),
        windowed_data AS (
            SELECT 
                SYMBOL,
                DATE_TRUNC('MINUTE', TRADE_TIMESTAMP) AS MINUTE_WINDOW,
                PRICE,
                VOLUME,
                SPREAD,
                EXCHANGE,
                TRADE_TYPE,
                CURRENCY,
                MARKET_SESSION,
                INGESTION_TIME,
                ROW_NUMBER() OVER (PARTITION BY SYMBOL, DATE_TRUNC('MINUTE', TRADE_TIMESTAMP) ORDER BY TRADE_TIMESTAMP ASC) AS first_row,
                ROW_NUMBER() OVER (PARTITION BY SYMBOL, DATE_TRUNC('MINUTE', TRADE_TIMESTAMP) ORDER BY TRADE_TIMESTAMP DESC) AS last_row
            FROM parsed_trades
        ),
        aggregated_data AS (
            SELECT 
                SYMBOL,
                MINUTE_WINDOW,
                COUNT(*) AS TRADE_COUNT,
                AVG(PRICE) AS AVG_PRICE,
                MIN(PRICE) AS MIN_PRICE,
                MAX(PRICE) AS MAX_PRICE,
                SUM(VOLUME) AS TOTAL_VOLUME,
                AVG(SPREAD) AS AVG_SPREAD,
                STDDEV(PRICE) AS PRICE_VOLATILITY,
                MAX(EXCHANGE) AS EXCHANGE,
                MAX(CURRENCY) AS CURRENCY,
                MAX(INGESTION_TIME) AS LAST_UPDATED
            FROM windowed_data
            GROUP BY SYMBOL, MINUTE_WINDOW
        ),
        open_close_prices AS (
            SELECT 
                SYMBOL,
                MINUTE_WINDOW,
                MAX(CASE WHEN first_row = 1 THEN PRICE END) AS OPEN_PRICE,
                MAX(CASE WHEN last_row = 1 THEN PRICE END) AS CLOSE_PRICE
            FROM windowed_data
            GROUP BY SYMBOL, MINUTE_WINDOW
        )
        SELECT 
            a.SYMBOL,
            a.MINUTE_WINDOW,
            a.TRADE_COUNT,
            a.AVG_PRICE,
            a.MIN_PRICE,
            a.MAX_PRICE,
            COALESCE(oc.OPEN_PRICE, a.AVG_PRICE) AS OPEN_PRICE,
            COALESCE(oc.CLOSE_PRICE, a.AVG_PRICE) AS CLOSE_PRICE,
            a.TOTAL_VOLUME,
            a.AVG_SPREAD,
            a.PRICE_VOLATILITY,
            a.EXCHANGE,
            a.CURRENCY,
            a.LAST_UPDATED
        FROM aggregated_data a
        LEFT JOIN open_close_prices oc ON a.SYMBOL = oc.SYMBOL AND a.MINUTE_WINDOW = oc.MINUTE_WINDOW
        """
        self.connector.execute_sql(minute_aggregates_sql)
        
        # 2. Moving averages and technical indicators
        technical_indicators_sql = """
        CREATE OR REPLACE DYNAMIC TABLE ANALYTICS.TECHNICAL_INDICATORS
        TARGET_LAG = '1 minute'
        WAREHOUSE = COMPUTE_WH
        AS
        SELECT 
            SYMBOL,
            MINUTE_WINDOW,
            AVG_PRICE,
            AVG(AVG_PRICE) OVER (
                PARTITION BY SYMBOL 
                ORDER BY MINUTE_WINDOW 
                ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
            ) AS MA_5MIN,
            AVG(AVG_PRICE) OVER (
                PARTITION BY SYMBOL 
                ORDER BY MINUTE_WINDOW 
                ROWS BETWEEN 14 PRECEDING AND CURRENT ROW
            ) AS MA_15MIN,
            AVG(AVG_PRICE) OVER (
                PARTITION BY SYMBOL 
                ORDER BY MINUTE_WINDOW 
                ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
            ) AS MA_30MIN,
            (AVG_PRICE - AVG(AVG_PRICE) OVER (
                PARTITION BY SYMBOL 
                ORDER BY MINUTE_WINDOW 
                ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
            )) / AVG(AVG_PRICE) OVER (
                PARTITION BY SYMBOL 
                ORDER BY MINUTE_WINDOW 
                ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
            ) * 100 AS PRICE_MOMENTUM_5MIN,
            TOTAL_VOLUME,
            AVG(TOTAL_VOLUME) OVER (
                PARTITION BY SYMBOL 
                ORDER BY MINUTE_WINDOW 
                ROWS BETWEEN 14 PRECEDING AND CURRENT ROW
            ) AS AVG_VOLUME_15MIN,
            PRICE_VOLATILITY
        FROM ANALYTICS.TRADE_AGGREGATES_1MIN
        """
        self.connector.execute_sql(technical_indicators_sql)
        
        # 3. Market summary and rankings
        market_summary_sql = """
        CREATE OR REPLACE DYNAMIC TABLE ANALYTICS.MARKET_SUMMARY
        TARGET_LAG = '2 minutes'
        WAREHOUSE = COMPUTE_WH
        AS
        WITH latest_prices AS (
            SELECT 
                SYMBOL,
                AVG_PRICE,
                TOTAL_VOLUME,
                PRICE_VOLATILITY,
                MINUTE_WINDOW,
                ROW_NUMBER() OVER (PARTITION BY SYMBOL ORDER BY MINUTE_WINDOW DESC) as rn
            FROM ANALYTICS.TRADE_AGGREGATES_1MIN
        ),
        daily_stats AS (
            SELECT 
                SYMBOL,
                DATE(MINUTE_WINDOW) AS TRADE_DATE,
                MIN(MIN_PRICE) AS DAY_LOW,
                MAX(MAX_PRICE) AS DAY_HIGH,
                SUM(TOTAL_VOLUME) AS DAY_VOLUME
            FROM ANALYTICS.TRADE_AGGREGATES_1MIN
            WHERE DATE(MINUTE_WINDOW) = CURRENT_DATE()
            GROUP BY SYMBOL, DATE(MINUTE_WINDOW)
        ),
        day_open_prices AS (
            SELECT 
                SYMBOL,
                DATE(MINUTE_WINDOW) AS TRADE_DATE,
                OPEN_PRICE AS DAY_OPEN,
                ROW_NUMBER() OVER (PARTITION BY SYMBOL, DATE(MINUTE_WINDOW) ORDER BY MINUTE_WINDOW ASC) AS rn
            FROM ANALYTICS.TRADE_AGGREGATES_1MIN
            WHERE DATE(MINUTE_WINDOW) = CURRENT_DATE()
        )
        SELECT 
            lp.SYMBOL,
            lp.AVG_PRICE AS CURRENT_PRICE,
            dop.DAY_OPEN,
            ds.DAY_HIGH,
            ds.DAY_LOW,
            (lp.AVG_PRICE - dop.DAY_OPEN) / NULLIF(dop.DAY_OPEN, 0) * 100 AS DAY_CHANGE_PCT,
            lp.TOTAL_VOLUME AS CURRENT_VOLUME,
            ds.DAY_VOLUME,
            lp.PRICE_VOLATILITY,
            RANK() OVER (ORDER BY (lp.AVG_PRICE - dop.DAY_OPEN) / NULLIF(dop.DAY_OPEN, 0) DESC) AS PERFORMANCE_RANK,
            RANK() OVER (ORDER BY ds.DAY_VOLUME DESC) AS VOLUME_RANK,
            CURRENT_TIMESTAMP() AS LAST_UPDATED
        FROM latest_prices lp
        JOIN daily_stats ds ON lp.SYMBOL = ds.SYMBOL
        LEFT JOIN day_open_prices dop ON lp.SYMBOL = dop.SYMBOL AND dop.rn = 1
        WHERE lp.rn = 1
        """
        self.connector.execute_sql(market_summary_sql)
        
        # 4. Anomaly detection for unusual trading activity
        anomaly_detection_sql = """
        CREATE OR REPLACE DYNAMIC TABLE ANALYTICS.TRADING_ANOMALIES
        TARGET_LAG = '1 minute'
        WAREHOUSE = COMPUTE_WH
        AS
        WITH trading_stats AS (
            SELECT 
                SYMBOL,
                MINUTE_WINDOW,
                AVG_PRICE,
                TOTAL_VOLUME,
                PRICE_VOLATILITY,
                AVG(TOTAL_VOLUME) OVER (
                    PARTITION BY SYMBOL 
                    ORDER BY MINUTE_WINDOW 
                    ROWS BETWEEN 59 PRECEDING AND 1 PRECEDING
                ) AS AVG_VOLUME_1H,
                STDDEV(TOTAL_VOLUME) OVER (
                    PARTITION BY SYMBOL 
                    ORDER BY MINUTE_WINDOW 
                    ROWS BETWEEN 59 PRECEDING AND 1 PRECEDING
                ) AS STDDEV_VOLUME_1H,
                AVG(PRICE_VOLATILITY) OVER (
                    PARTITION BY SYMBOL 
                    ORDER BY MINUTE_WINDOW 
                    ROWS BETWEEN 59 PRECEDING AND 1 PRECEDING
                ) AS AVG_VOLATILITY_1H
            FROM ANALYTICS.TRADE_AGGREGATES_1MIN
        )
        SELECT 
            SYMBOL,
            MINUTE_WINDOW,
            AVG_PRICE,
            TOTAL_VOLUME,
            PRICE_VOLATILITY,
            CASE 
                WHEN TOTAL_VOLUME > AVG_VOLUME_1H + (2 * STDDEV_VOLUME_1H) THEN 'HIGH_VOLUME'
                WHEN TOTAL_VOLUME < AVG_VOLUME_1H - (2 * STDDEV_VOLUME_1H) THEN 'LOW_VOLUME'
                ELSE 'NORMAL'
            END AS VOLUME_ANOMALY,
            CASE 
                WHEN PRICE_VOLATILITY > AVG_VOLATILITY_1H * 2 THEN 'HIGH_VOLATILITY'
                ELSE 'NORMAL'
            END AS VOLATILITY_ANOMALY,
            (TOTAL_VOLUME - AVG_VOLUME_1H) / NULLIF(STDDEV_VOLUME_1H, 0) AS VOLUME_Z_SCORE,
            CURRENT_TIMESTAMP() AS DETECTION_TIME
        FROM trading_stats
        WHERE AVG_VOLUME_1H IS NOT NULL
            AND (TOTAL_VOLUME > AVG_VOLUME_1H + (2 * STDDEV_VOLUME_1H) 
                 OR PRICE_VOLATILITY > AVG_VOLATILITY_1H * 2)
        """
        self.connector.execute_sql(anomaly_detection_sql)
        
        # 5. Downstream table: Hourly aggregations
        hourly_aggregates_sql = """
        CREATE OR REPLACE DYNAMIC TABLE ANALYTICS.TRADE_AGGREGATES_1HOUR
        TARGET_LAG = '5 minutes'
        WAREHOUSE = COMPUTE_WH
        AS
        WITH hourly_base AS (
            SELECT 
                SYMBOL,
                DATE_TRUNC('HOUR', MINUTE_WINDOW) AS HOUR_WINDOW,
                MINUTE_WINDOW,
                TRADE_COUNT,
                AVG_PRICE,
                MIN_PRICE,
                MAX_PRICE,
                OPEN_PRICE,
                CLOSE_PRICE,
                TOTAL_VOLUME,
                AVG_SPREAD,
                PRICE_VOLATILITY,
                EXCHANGE,
                CURRENCY,
                LAST_UPDATED,
                ROW_NUMBER() OVER (PARTITION BY SYMBOL, DATE_TRUNC('HOUR', MINUTE_WINDOW) ORDER BY MINUTE_WINDOW ASC) AS first_row,
                ROW_NUMBER() OVER (PARTITION BY SYMBOL, DATE_TRUNC('HOUR', MINUTE_WINDOW) ORDER BY MINUTE_WINDOW DESC) AS last_row
            FROM ANALYTICS.TRADE_AGGREGATES_1MIN
        ),
        hourly_aggregated AS (
            SELECT 
                SYMBOL,
                HOUR_WINDOW,
                COUNT(*) AS MINUTE_COUNT,
                SUM(TRADE_COUNT) AS TOTAL_TRADES,
                AVG(AVG_PRICE) AS HOUR_AVG_PRICE,
                MIN(MIN_PRICE) AS HOUR_LOW,
                MAX(MAX_PRICE) AS HOUR_HIGH,
                SUM(TOTAL_VOLUME) AS HOUR_VOLUME,
                AVG(AVG_SPREAD) AS HOUR_AVG_SPREAD,
                AVG(PRICE_VOLATILITY) AS HOUR_VOLATILITY,
                MAX(EXCHANGE) AS EXCHANGE,
                MAX(CURRENCY) AS CURRENCY,
                MAX(LAST_UPDATED) AS LAST_UPDATED
            FROM hourly_base
            GROUP BY SYMBOL, HOUR_WINDOW
        ),
        hourly_open_close AS (
            SELECT 
                SYMBOL,
                HOUR_WINDOW,
                MAX(CASE WHEN first_row = 1 THEN OPEN_PRICE END) AS HOUR_OPEN,
                MAX(CASE WHEN last_row = 1 THEN CLOSE_PRICE END) AS HOUR_CLOSE
            FROM hourly_base
            GROUP BY SYMBOL, HOUR_WINDOW
        )
        SELECT 
            ha.SYMBOL,
            ha.HOUR_WINDOW,
            ha.MINUTE_COUNT,
            ha.TOTAL_TRADES,
            ha.HOUR_AVG_PRICE,
            ha.HOUR_LOW,
            ha.HOUR_HIGH,
            COALESCE(hoc.HOUR_OPEN, ha.HOUR_AVG_PRICE) AS HOUR_OPEN,
            COALESCE(hoc.HOUR_CLOSE, ha.HOUR_AVG_PRICE) AS HOUR_CLOSE,
            ha.HOUR_VOLUME,
            ha.HOUR_AVG_SPREAD,
            ha.HOUR_VOLATILITY,
            ha.EXCHANGE,
            ha.CURRENCY,
            ha.LAST_UPDATED
        FROM hourly_aggregated ha
        LEFT JOIN hourly_open_close hoc ON ha.SYMBOL = hoc.SYMBOL AND ha.HOUR_WINDOW = hoc.HOUR_WINDOW
        """
        self.connector.execute_sql(hourly_aggregates_sql)
        
        # 6. Downstream table: Daily market summary
        daily_summary_sql = """
        CREATE OR REPLACE DYNAMIC TABLE ANALYTICS.DAILY_MARKET_SUMMARY
        TARGET_LAG = '10 minutes'
        WAREHOUSE = COMPUTE_WH
        AS
        WITH daily_base AS (
            SELECT 
                SYMBOL,
                DATE(HOUR_WINDOW) AS TRADE_DATE,
                HOUR_WINDOW,
                HOUR_LOW,
                HOUR_HIGH,
                HOUR_OPEN,
                HOUR_CLOSE,
                HOUR_VOLUME,
                HOUR_AVG_PRICE,
                TOTAL_TRADES,
                HOUR_VOLATILITY,
                EXCHANGE,
                CURRENCY,
                LAST_UPDATED,
                ROW_NUMBER() OVER (PARTITION BY SYMBOL, DATE(HOUR_WINDOW) ORDER BY HOUR_WINDOW ASC) AS first_hour,
                ROW_NUMBER() OVER (PARTITION BY SYMBOL, DATE(HOUR_WINDOW) ORDER BY HOUR_WINDOW DESC) AS last_hour
            FROM ANALYTICS.TRADE_AGGREGATES_1HOUR
        ),
        daily_aggregated AS (
            SELECT 
                SYMBOL,
                TRADE_DATE,
                MIN(HOUR_LOW) AS DAY_LOW,
                MAX(HOUR_HIGH) AS DAY_HIGH,
                SUM(HOUR_VOLUME) AS DAY_VOLUME,
                AVG(HOUR_AVG_PRICE) AS DAY_AVG_PRICE,
                SUM(TOTAL_TRADES) AS DAY_TOTAL_TRADES,
                AVG(HOUR_VOLATILITY) AS DAY_VOLATILITY,
                MAX(EXCHANGE) AS EXCHANGE,
                MAX(CURRENCY) AS CURRENCY,
                MAX(LAST_UPDATED) AS LAST_UPDATED
            FROM daily_base
            GROUP BY SYMBOL, TRADE_DATE
        ),
        daily_open_close AS (
            SELECT 
                SYMBOL,
                TRADE_DATE,
                MAX(CASE WHEN first_hour = 1 THEN HOUR_OPEN END) AS DAY_OPEN,
                MAX(CASE WHEN last_hour = 1 THEN HOUR_CLOSE END) AS DAY_CLOSE
            FROM daily_base
            GROUP BY SYMBOL, TRADE_DATE
        )
        SELECT 
            da.SYMBOL,
            da.TRADE_DATE,
            da.DAY_LOW,
            da.DAY_HIGH,
            COALESCE(doc.DAY_OPEN, da.DAY_AVG_PRICE) AS DAY_OPEN,
            COALESCE(doc.DAY_CLOSE, da.DAY_AVG_PRICE) AS DAY_CLOSE,
            (COALESCE(doc.DAY_CLOSE, da.DAY_AVG_PRICE) - COALESCE(doc.DAY_OPEN, da.DAY_AVG_PRICE)) / NULLIF(COALESCE(doc.DAY_OPEN, da.DAY_AVG_PRICE), 0) * 100 AS DAY_CHANGE_PCT,
            da.DAY_VOLUME,
            da.DAY_AVG_PRICE,
            da.DAY_TOTAL_TRADES,
            da.DAY_VOLATILITY,
            da.EXCHANGE,
            da.CURRENCY,
            RANK() OVER (ORDER BY (COALESCE(doc.DAY_CLOSE, da.DAY_AVG_PRICE) - COALESCE(doc.DAY_OPEN, da.DAY_AVG_PRICE)) / NULLIF(COALESCE(doc.DAY_OPEN, da.DAY_AVG_PRICE), 0) * 100 DESC) AS PERFORMANCE_RANK,
            RANK() OVER (ORDER BY da.DAY_VOLUME DESC) AS VOLUME_RANK,
            CASE 
                WHEN (COALESCE(doc.DAY_CLOSE, da.DAY_AVG_PRICE) - COALESCE(doc.DAY_OPEN, da.DAY_AVG_PRICE)) / NULLIF(COALESCE(doc.DAY_OPEN, da.DAY_AVG_PRICE), 0) * 100 > 5 THEN 'STRONG_GAIN'
                WHEN (COALESCE(doc.DAY_CLOSE, da.DAY_AVG_PRICE) - COALESCE(doc.DAY_OPEN, da.DAY_AVG_PRICE)) / NULLIF(COALESCE(doc.DAY_OPEN, da.DAY_AVG_PRICE), 0) * 100 > 2 THEN 'MODERATE_GAIN'
                WHEN (COALESCE(doc.DAY_CLOSE, da.DAY_AVG_PRICE) - COALESCE(doc.DAY_OPEN, da.DAY_AVG_PRICE)) / NULLIF(COALESCE(doc.DAY_OPEN, da.DAY_AVG_PRICE), 0) * 100 > -2 THEN 'FLAT'
                WHEN (COALESCE(doc.DAY_CLOSE, da.DAY_AVG_PRICE) - COALESCE(doc.DAY_OPEN, da.DAY_AVG_PRICE)) / NULLIF(COALESCE(doc.DAY_OPEN, da.DAY_AVG_PRICE), 0) * 100 > -5 THEN 'MODERATE_LOSS'
                ELSE 'STRONG_LOSS'
            END AS PERFORMANCE_CATEGORY,
            da.LAST_UPDATED
        FROM daily_aggregated da
        LEFT JOIN daily_open_close doc ON da.SYMBOL = doc.SYMBOL AND da.TRADE_DATE = doc.TRADE_DATE
        """
        self.connector.execute_sql(daily_summary_sql)
        
        # 7. Downstream table: Cross-symbol correlations
        correlation_analysis_sql = """
        CREATE OR REPLACE DYNAMIC TABLE ANALYTICS.SYMBOL_CORRELATIONS
        TARGET_LAG = '15 minutes'
        WAREHOUSE = COMPUTE_WH
        AS
        WITH price_data AS (
            SELECT 
                MINUTE_WINDOW,
                SYMBOL,
                AVG_PRICE,
                LAG(AVG_PRICE) OVER (PARTITION BY SYMBOL ORDER BY MINUTE_WINDOW) AS PREV_PRICE
            FROM ANALYTICS.TRADE_AGGREGATES_1MIN
            WHERE MINUTE_WINDOW >= DATEADD(hour, -24, CURRENT_TIMESTAMP())
        ),
        returns_data AS (
            SELECT 
                MINUTE_WINDOW,
                SYMBOL,
                (AVG_PRICE - PREV_PRICE) / NULLIF(PREV_PRICE, 0) AS PRICE_RETURN
            FROM price_data
            WHERE PREV_PRICE IS NOT NULL
        ),
        symbol_pairs AS (
            SELECT DISTINCT 
                a.SYMBOL AS SYMBOL_A,
                b.SYMBOL AS SYMBOL_B
            FROM returns_data a
            CROSS JOIN returns_data b
            WHERE a.SYMBOL < b.SYMBOL  -- Avoid duplicate pairs
        )
        SELECT 
            sp.SYMBOL_A,
            sp.SYMBOL_B,
            CORR(a.PRICE_RETURN, b.PRICE_RETURN) AS CORRELATION_COEFFICIENT,
            COUNT(*) AS SAMPLE_SIZE,
            CURRENT_TIMESTAMP() AS CALCULATION_TIME
        FROM symbol_pairs sp
        JOIN returns_data a ON sp.SYMBOL_A = a.SYMBOL
        JOIN returns_data b ON sp.SYMBOL_B = b.SYMBOL AND a.MINUTE_WINDOW = b.MINUTE_WINDOW
        GROUP BY sp.SYMBOL_A, sp.SYMBOL_B
        HAVING COUNT(*) >= 60  -- At least 1 hour of data
        """
        self.connector.execute_sql(correlation_analysis_sql)
        
        logger.info("Dynamic tables created successfully")
    
    def setup_all(self) -> None:
        """Run complete Snowflake setup."""
        logger.info("Starting complete Snowflake setup")
        
        try:
            self.setup_database_and_schema()
            self.create_raw_tables()
            self.create_dynamic_tables()
            logger.info("Snowflake setup completed successfully")
            
        except Exception as e:
            logger.error(f"Snowflake setup failed: {e}")
            raise


if __name__ == "__main__":
    # Test the Snowflake connector
    logger.info("Testing Snowflake connector")
    
    try:
        connector = SnowflakeConnector()
        setup = SnowflakeSetup(connector)
        
        # Test connection
        with connector.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT CURRENT_VERSION()")
            version = cursor.fetchone()
            logger.info(f"Connected to Snowflake version: {version[0]}")
        
        # Run setup
        setup.setup_all()
        
        logger.info("Snowflake connector test completed successfully")
        
    except Exception as e:
        logger.error(f"Snowflake connector test failed: {e}")
        raise
