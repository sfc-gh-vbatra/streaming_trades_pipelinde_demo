"""
Main streaming pipeline for ingesting trading data into Snowflake.
"""

import uuid
import time
import signal
import sys
from datetime import datetime, timezone
from typing import List, Optional
from dataclasses import asdict
from concurrent.futures import ThreadPoolExecutor
from loguru import logger

from data_generator import TradingDataGenerator, TradeData, trades_to_dataframe
from snowflake_connector import SnowflakeConnector, SnowflakeSetup
from config import settings


class StreamingPipeline:
    """Main pipeline for streaming trading data to Snowflake."""
    
    def __init__(self):
        self.generator = TradingDataGenerator(settings.symbol_list)
        self.snowflake = SnowflakeConnector()
        self.is_running = False
        self.batch_count = 0
        self.total_records = 0
        self._setup_signal_handlers()
    
    def _setup_signal_handlers(self):
        """Setup signal handlers for graceful shutdown."""
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals."""
        logger.info(f"Received signal {signum}, shutting down gracefully...")
        self.stop()
    
    def setup_snowflake(self) -> None:
        """Initialize Snowflake database and tables."""
        logger.info("Setting up Snowflake environment")
        
        try:
            setup = SnowflakeSetup(self.snowflake)
            setup.setup_all()
            logger.info("Snowflake setup completed")
            
        except Exception as e:
            logger.error(f"Failed to setup Snowflake: {e}")
            raise
    
    def validate_connection(self) -> bool:
        """Validate Snowflake connection."""
        try:
            with self.snowflake.get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT CURRENT_TIMESTAMP()")
                result = cursor.fetchone()
                logger.info(f"Snowflake connection validated at {result[0]}")
                return True
                
        except Exception as e:
            logger.error(f"Snowflake connection validation failed: {e}")
            return False
    
    def process_batch(self, trades: List[TradeData], batch_id: str) -> bool:
        """Process a batch of trades and write to Snowflake."""
        try:
            # Convert trades to DataFrame
            df = trades_to_dataframe(trades)
            
            # Add metadata
            df['INGESTION_TIME'] = datetime.now(timezone.utc).replace(tzinfo=None)
            df['BATCH_ID'] = batch_id
            
            # Write to Snowflake
            success = self.snowflake.write_dataframe(
                df=df,
                table_name='RAW_TRADES',
                schema=settings.snowflake_schema,
                if_exists='append'
            )
            
            if success:
                self.batch_count += 1
                self.total_records += len(trades)
                logger.info(f"Batch {batch_id}: {len(trades)} trades ingested successfully "
                           f"(Total: {self.total_records} records, {self.batch_count} batches)")
                return True
            else:
                logger.error(f"Failed to ingest batch {batch_id}")
                return False
                
        except Exception as e:
            logger.error(f"Error processing batch {batch_id}: {e}")
            return False
    
    def get_pipeline_stats(self) -> dict:
        """Get current pipeline statistics."""
        return {
            'is_running': self.is_running,
            'batch_count': self.batch_count,
            'total_records': self.total_records,
            'symbols': settings.symbol_list,
            'batch_size': settings.batch_size,
            'interval_seconds': settings.streaming_interval_seconds
        }
    
    def run_batch_mode(self, num_batches: int = 10) -> None:
        """Run pipeline in batch mode for testing."""
        logger.info(f"Running pipeline in batch mode: {num_batches} batches")
        
        for i in range(num_batches):
            batch_id = f"batch_{i+1}_{uuid.uuid4().hex[:8]}"
            trades = self.generator.generate_batch(settings.batch_size)
            
            success = self.process_batch(trades, batch_id)
            if not success:
                logger.error(f"Failed to process batch {i+1}")
                break
            
            # Wait between batches
            if i < num_batches - 1:  # Don't wait after the last batch
                time.sleep(settings.streaming_interval_seconds)
        
        logger.info(f"Batch mode completed: {self.batch_count} batches processed")
    
    def run_streaming_mode(self) -> None:
        """Run pipeline in continuous streaming mode."""
        logger.info("Starting streaming pipeline")
        
        if not self.validate_connection():
            logger.error("Cannot start streaming: Snowflake connection failed")
            return
        
        self.is_running = True
        
        try:
            for trades in self.generator.stream_trades(
                interval_seconds=settings.streaming_interval_seconds,
                batch_size=settings.batch_size
            ):
                if not self.is_running:
                    break
                
                batch_id = f"stream_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
                
                success = self.process_batch(trades, batch_id)
                if not success:
                    logger.warning(f"Batch {batch_id} failed, continuing...")
                
                # Log periodic stats
                if self.batch_count % 10 == 0:
                    stats = self.get_pipeline_stats()
                    logger.info(f"Pipeline stats: {stats}")
                    
        except KeyboardInterrupt:
            logger.info("Streaming stopped by user")
        except Exception as e:
            logger.error(f"Streaming pipeline error: {e}")
        finally:
            self.is_running = False
            logger.info(f"Streaming pipeline stopped. Final stats: {self.get_pipeline_stats()}")
    
    def stop(self) -> None:
        """Stop the streaming pipeline."""
        self.is_running = False
        logger.info("Pipeline stop requested")


class PipelineMonitor:
    """Monitor pipeline performance and health."""
    
    def __init__(self, snowflake: SnowflakeConnector):
        self.snowflake = snowflake
    
    def get_ingestion_stats(self, hours: int = 1) -> dict:
        """Get ingestion statistics for the last N hours."""
        sql = f"""
        SELECT 
            COUNT(*) as total_records,
            COUNT(DISTINCT BATCH_ID) as total_batches,
            COUNT(DISTINCT PARSE_JSON(TRADE_DATA):symbol::STRING) as unique_symbols,
            MIN(INGESTION_TIME) as first_ingestion,
            MAX(INGESTION_TIME) as last_ingestion,
            AVG(PARSE_JSON(TRADE_DATA):price::FLOAT) as avg_price,
            SUM(PARSE_JSON(TRADE_DATA):volume::INTEGER) as total_volume
        FROM {settings.snowflake_schema}.RAW_TRADES
        WHERE INGESTION_TIME >= DATEADD(hour, -{hours}, CURRENT_TIMESTAMP())
        """
        
        try:
            df = self.snowflake.fetch_data(sql)
            return df.to_dict('records')[0] if not df.empty else {}
        except Exception as e:
            logger.error(f"Error fetching ingestion stats: {e}")
            return {}
    
    def get_symbol_stats(self, hours: int = 1) -> List[dict]:
        """Get per-symbol statistics."""
        sql = f"""
        SELECT 
            SYMBOL,
            COUNT(*) as record_count,
            AVG(PRICE) as avg_price,
            MIN(PRICE) as min_price,
            MAX(PRICE) as max_price,
            SUM(VOLUME) as total_volume,
            MAX(INGESTION_TIME) as last_seen
        FROM {settings.snowflake_schema}.RAW_TRADES
        WHERE INGESTION_TIME >= DATEADD(hour, -{hours}, CURRENT_TIMESTAMP())
        GROUP BY SYMBOL
        ORDER BY record_count DESC
        """
        
        try:
            df = self.snowflake.fetch_data(sql)
            return df.to_dict('records')
        except Exception as e:
            logger.error(f"Error fetching symbol stats: {e}")
            return []
    
    def check_data_freshness(self, max_minutes: int = 5) -> bool:
        """Check if data is fresh (ingested within max_minutes)."""
        sql = f"""
        SELECT 
            MAX(INGESTION_TIME) as last_ingestion,
            DATEDIFF(minute, MAX(INGESTION_TIME), CURRENT_TIMESTAMP()) as minutes_ago
        FROM {settings.snowflake_schema}.RAW_TRADES
        """
        
        try:
            df = self.snowflake.fetch_data(sql)
            if df.empty:
                return False
            
            minutes_ago = df.iloc[0]['MINUTES_AGO']
            is_fresh = minutes_ago <= max_minutes
            
            if not is_fresh:
                logger.warning(f"Data is stale: last ingestion {minutes_ago} minutes ago")
            
            return is_fresh
            
        except Exception as e:
            logger.error(f"Error checking data freshness: {e}")
            return False


def main():
    """Main entry point for the streaming pipeline."""
    import argparse
    
    parser = argparse.ArgumentParser(description='Trading Data Streaming Pipeline')
    parser.add_argument('--mode', choices=['stream', 'batch', 'setup', 'monitor'], 
                       default='stream', help='Pipeline mode')
    parser.add_argument('--batches', type=int, default=10, 
                       help='Number of batches for batch mode')
    parser.add_argument('--setup-only', action='store_true', 
                       help='Only setup Snowflake, don\'t run pipeline')
    
    args = parser.parse_args()
    
    # Configure logging
    logger.add(sys.stderr, level="INFO")
    logger.add("pipeline.log", rotation="10 MB", level="DEBUG")
    
    pipeline = StreamingPipeline()
    
    try:
        if args.mode == 'setup' or args.setup_only:
            pipeline.setup_snowflake()
            if args.setup_only:
                return
        
        if args.mode == 'batch':
            pipeline.setup_snowflake()
            pipeline.run_batch_mode(args.batches)
            
        elif args.mode == 'stream':
            pipeline.setup_snowflake()
            pipeline.run_streaming_mode()
            
        elif args.mode == 'monitor':
            monitor = PipelineMonitor(pipeline.snowflake)
            
            # Display stats
            print("\n=== Ingestion Stats (Last Hour) ===")
            stats = monitor.get_ingestion_stats(1)
            for key, value in stats.items():
                print(f"{key}: {value}")
            
            print("\n=== Symbol Stats (Last Hour) ===")
            symbol_stats = monitor.get_symbol_stats(1)
            for stat in symbol_stats[:10]:  # Top 10
                print(f"{stat['SYMBOL']}: {stat['RECORD_COUNT']} records, "
                      f"avg ${stat['AVG_PRICE']:.2f}")
            
            print(f"\n=== Data Freshness ===")
            is_fresh = monitor.check_data_freshness(5)
            print(f"Data is {'fresh' if is_fresh else 'stale'}")
    
    except Exception as e:
        logger.error(f"Pipeline failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
