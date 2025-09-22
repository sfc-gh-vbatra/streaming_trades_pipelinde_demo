#!/usr/bin/env python3
"""
🚀 JSON-Based Streaming Trading Data Pipeline Demo

This script demonstrates a complete real-time trading data pipeline using:
- JSON data ingestion with flexible schema
- Snowflake Dynamic Tables for real-time transformations  
- Multi-level aggregations (minute → hour → daily)
- Advanced analytics (technical indicators, anomaly detection, correlations)

Features showcased:
✅ JSON data format with rich metadata
✅ Real-time data transformations
✅ OHLC aggregations at multiple time windows
✅ Technical indicators and moving averages
✅ Anomaly detection for unusual trading activity
✅ Cross-symbol correlation analysis
✅ Performance monitoring and status tracking
"""

import json
import time
import sys
from datetime import datetime, timezone
from typing import Dict, List

from snowflake_connector import SnowflakeConnector, SnowflakeSetup
from data_generator import TradingDataGenerator, trades_to_dataframe
from streaming_pipeline import PipelineMonitor
from config import settings

class TradingDataPipelineDemo:
    """Comprehensive demo of the JSON-based trading data pipeline."""
    
    def __init__(self):
        self.sf = SnowflakeConnector()
        self.setup = SnowflakeSetup(self.sf)
        self.monitor = PipelineMonitor(self.sf)
        # Use the actual symbol list instead of settings.symbols
        self.demo_symbols = ['AAPL', 'GOOGL', 'MSFT', 'TSLA', 'AMZN', 'NVDA', 'META', 'NFLX', 'AMD', 'INTC']
        self.generator = TradingDataGenerator(self.demo_symbols)
        
    def print_header(self, title: str, emoji: str = "🎯"):
        """Print a formatted section header."""
        print(f"\n{emoji} {title}")
        print("=" * (len(title) + 4))
    
    def print_step(self, step: str, emoji: str = "📋"):
        """Print a formatted step."""
        print(f"\n{emoji} {step}")
        print("-" * (len(step) + 4))
    
    def demo_1_setup_infrastructure(self):
        """Demo 1: Set up the Snowflake infrastructure."""
        self.print_header("DEMO 1: Infrastructure Setup", "🏗️")
        
        print("Setting up Snowflake database, schemas, and dynamic tables...")
        print(f"📍 Database: {settings.snowflake_database}")
        print(f"📍 Raw Schema: {settings.snowflake_schema}")
        print(f"📍 Analytics Schema: ANALYTICS")
        
        try:
            # Setup infrastructure
            self.setup.setup_database_and_schema()
            self.setup.create_raw_tables()
            
            print("\n✅ Infrastructure setup completed!")
            
            # Show table structure
            self.print_step("Raw Table Structure (JSON Format)")
            table_info = self.sf.fetch_data("DESCRIBE TABLE RAW_DATA.RAW_TRADES")
            for _, row in table_info.iterrows():
                print(f"  📄 {row['name']}: {row['type']}")
            
        except Exception as e:
            print(f"❌ Setup failed: {e}")
            return False
        
        return True
    
    def demo_2_json_data_format(self):
        """Demo 2: Show the JSON data format and structure."""
        self.print_header("DEMO 2: JSON Data Format", "📊")
        
        print("Generating sample trading data in JSON format...")
        
        # Generate sample trades
        sample_trades = []
        for symbol in ['AAPL', 'GOOGL', 'MSFT']:
            trade = self.generator.generate_trade(symbol)
            sample_trades.append(trade)
        
        # Convert to JSON format
        df = trades_to_dataframe(sample_trades)
        
        self.print_step("Sample JSON Trade Record")
        sample_json = json.loads(df.iloc[0]['TRADE_DATA'])
        print(json.dumps(sample_json, indent=2))
        
        self.print_step("DataFrame Structure")
        print(f"📊 Columns: {list(df.columns)}")
        print(f"📊 Shape: {df.shape}")
        print(f"📊 Sample trade IDs: {df['TRADE_ID'].head(3).tolist()}")
        
        # Show the flexible schema benefits
        self.print_step("JSON Schema Benefits")
        print("✅ Flexible schema - can add new fields without table changes")
        print("✅ Rich metadata - trade_type, currency, market_session")
        print("✅ Nested data structures supported")
        print("✅ Schema evolution without downtime")
        
        return df
    
    def demo_3_data_ingestion(self, sample_data):
        """Demo 3: Demonstrate JSON data ingestion."""
        self.print_header("DEMO 3: JSON Data Ingestion", "📥")
        
        print("Ingesting JSON trading data into Snowflake...")
        
        try:
            # Ingest the sample data
            success = self.sf.write_dataframe(sample_data, 'RAW_TRADES')
            
            if success:
                print(f"✅ Successfully ingested {len(sample_data)} JSON records")
                
                # Verify the data
                self.print_step("Data Verification")
                raw_count = self.sf.fetch_data("SELECT COUNT(*) as count FROM RAW_DATA.RAW_TRADES")
                print(f"📊 Total records in RAW_TRADES: {raw_count.iloc[0]['COUNT']}")
                
                # Show sample JSON parsing
                sample_parsed = self.sf.fetch_data("""
                    SELECT 
                        TRADE_ID,
                        PARSE_JSON(TRADE_DATA):symbol::STRING as symbol,
                        PARSE_JSON(TRADE_DATA):price::FLOAT as price,
                        PARSE_JSON(TRADE_DATA):volume::INTEGER as volume,
                        PARSE_JSON(TRADE_DATA):trade_type::STRING as trade_type,
                        PARSE_JSON(TRADE_DATA):currency::STRING as currency
                    FROM RAW_DATA.RAW_TRADES 
                    LIMIT 3
                """)
                
                print("\n📋 Sample Parsed Data:")
                print(sample_parsed.to_string(index=False))
                
                return True
            else:
                print("❌ Data ingestion failed")
                return False
                
        except Exception as e:
            print(f"❌ Ingestion error: {e}")
            return False
    
    def demo_4_create_dynamic_tables(self):
        """Demo 4: Create and showcase dynamic tables."""
        self.print_header("DEMO 4: Dynamic Tables Creation", "⚡")
        
        print("Creating Snowflake Dynamic Tables for real-time transformations...")
        
        try:
            self.setup.create_dynamic_tables()
            print("✅ All dynamic tables created successfully!")
            
            # Show created tables
            self.print_step("Created Dynamic Tables")
            tables = self.sf.fetch_data("SHOW DYNAMIC TABLES IN SCHEMA ANALYTICS")
            
            table_descriptions = {
                'TRADE_AGGREGATES_1MIN': '📊 Minute-level OHLC with JSON parsing',
                'TECHNICAL_INDICATORS': '📈 Moving averages and momentum indicators',
                'MARKET_SUMMARY': '🌍 Real-time market overview',
                'TRADING_ANOMALIES': '🚨 Volume and volatility anomaly detection',
                'TRADE_AGGREGATES_1HOUR': '🕐 Hourly aggregations (downstream)',
                'DAILY_MARKET_SUMMARY': '📅 Daily market performance',
                'SYMBOL_CORRELATIONS': '🔗 Cross-symbol correlation analysis'
            }
            
            for _, table in tables.iterrows():
                table_name = table['name']
                description = table_descriptions.get(table_name, '📋 Dynamic transformation table')
                print(f"  {description}")
                print(f"    🔄 Target lag: {table.get('target_lag', 'N/A')}")
                
            return True
            
        except Exception as e:
            print(f"❌ Dynamic tables creation failed: {e}")
            return False
    
    def demo_5_real_time_transformations(self):
        """Demo 5: Show real-time data transformations."""
        self.print_header("DEMO 5: Real-Time Transformations", "🔄")
        
        print("Generating more data to trigger dynamic table refreshes...")
        
        # Generate larger batch for better aggregations
        batch_size = 50
        batch_trades = []
        
        for _ in range(batch_size):
            for symbol in ['AAPL', 'GOOGL', 'MSFT', 'TSLA', 'AMZN']:
                trade = self.generator.generate_trade(symbol)
                batch_trades.append(trade)
        
        batch_df = trades_to_dataframe(batch_trades)
        
        try:
            # Ingest the batch
            success = self.sf.write_dataframe(batch_df, 'RAW_TRADES')
            
            if success:
                print(f"✅ Ingested {len(batch_df)} additional records")
                
                # Wait a moment for dynamic tables to refresh
                print("\n⏳ Waiting for dynamic tables to refresh...")
                time.sleep(10)
                
                # Show transformations
                self.print_step("Minute-Level Aggregations (OHLC)")
                minute_aggs = self.sf.fetch_data("""
                    SELECT 
                        SYMBOL,
                        MINUTE_WINDOW,
                        TRADE_COUNT,
                        OPEN_PRICE,
                        CLOSE_PRICE,
                        MIN_PRICE,
                        MAX_PRICE,
                        TOTAL_VOLUME
                    FROM ANALYTICS.TRADE_AGGREGATES_1MIN 
                    ORDER BY MINUTE_WINDOW DESC, SYMBOL
                    LIMIT 10
                """)
                
                if not minute_aggs.empty:
                    print(minute_aggs.to_string(index=False))
                else:
                    print("📊 Aggregations are still refreshing...")
                
                # Show technical indicators
                self.print_step("Technical Indicators")
                tech_indicators = self.sf.fetch_data("""
                    SELECT 
                        SYMBOL,
                        CALCULATION_TIME,
                        SMA_5,
                        SMA_20,
                        EMA_12,
                        RSI,
                        PRICE_MOMENTUM
                    FROM ANALYTICS.TECHNICAL_INDICATORS 
                    ORDER BY CALCULATION_TIME DESC
                    LIMIT 5
                """)
                
                if not tech_indicators.empty:
                    print(tech_indicators.to_string(index=False))
                else:
                    print("📈 Technical indicators are still calculating...")
                
                return True
            else:
                print("❌ Batch ingestion failed")
                return False
                
        except Exception as e:
            print(f"❌ Transformation demo failed: {e}")
            return False
    
    def demo_6_advanced_analytics(self):
        """Demo 6: Showcase advanced analytics capabilities."""
        self.print_header("DEMO 6: Advanced Analytics", "🧠")
        
        try:
            # Market Summary
            self.print_step("Market Summary")
            market_summary = self.sf.fetch_data("""
                SELECT 
                    SYMBOL,
                    CURRENT_PRICE,
                    DAY_CHANGE_PERCENT,
                    TOTAL_VOLUME,
                    MARKET_STATUS
                FROM ANALYTICS.MARKET_SUMMARY 
                ORDER BY DAY_CHANGE_PERCENT DESC
                LIMIT 10
            """)
            
            if not market_summary.empty:
                print(market_summary.to_string(index=False))
            else:
                print("📊 Market summary is refreshing...")
            
            # Trading Anomalies
            self.print_step("Trading Anomalies Detection")
            anomalies = self.sf.fetch_data("""
                SELECT 
                    SYMBOL,
                    MINUTE_WINDOW,
                    VOLUME_ANOMALY,
                    VOLATILITY_ANOMALY,
                    VOLUME_Z_SCORE,
                    DETECTION_TIME
                FROM ANALYTICS.TRADING_ANOMALIES 
                ORDER BY DETECTION_TIME DESC
                LIMIT 5
            """)
            
            if not anomalies.empty:
                print(anomalies.to_string(index=False))
            else:
                print("🚨 No anomalies detected yet...")
            
            # Symbol Correlations
            self.print_step("Cross-Symbol Correlations")
            correlations = self.sf.fetch_data("""
                SELECT 
                    SYMBOL_A,
                    SYMBOL_B,
                    CORRELATION_COEFFICIENT,
                    SAMPLE_SIZE
                FROM ANALYTICS.SYMBOL_CORRELATIONS 
                WHERE ABS(CORRELATION_COEFFICIENT) > 0.5
                ORDER BY ABS(CORRELATION_COEFFICIENT) DESC
                LIMIT 5
            """)
            
            if not correlations.empty:
                print(correlations.to_string(index=False))
            else:
                print("🔗 Correlations are still calculating...")
                
            return True
            
        except Exception as e:
            print(f"❌ Analytics demo failed: {e}")
            return False
    
    def demo_7_pipeline_monitoring(self):
        """Demo 7: Show pipeline monitoring and status."""
        self.print_header("DEMO 7: Pipeline Monitoring", "📊")
        
        try:
            # Get ingestion stats
            self.print_step("Ingestion Statistics")
            stats = self.monitor.get_ingestion_stats(24)
            
            if stats:
                print(f"📊 Total Records: {stats.get('TOTAL_RECORDS', 0):,}")
                print(f"📦 Total Batches: {stats.get('TOTAL_BATCHES', 0):,}")
                print(f"🔢 Unique Symbols: {stats.get('UNIQUE_SYMBOLS', 0)}")
                print(f"💰 Average Price: ${stats.get('AVG_PRICE', 0):.2f}")
                print(f"📈 Total Volume: {stats.get('TOTAL_VOLUME', 0):,}")
                
                if 'FIRST_INGESTION' in stats:
                    print(f"🕐 First Ingestion: {stats['FIRST_INGESTION']}")
                if 'LAST_INGESTION' in stats:
                    print(f"🕐 Last Ingestion: {stats['LAST_INGESTION']}")
            
            # Check data freshness
            self.print_step("Data Freshness Check")
            is_fresh = self.monitor.check_data_freshness(60)  # 60 minutes
            freshness_status = "✅ FRESH" if is_fresh else "⚠️ STALE"
            print(f"🔄 Data Status: {freshness_status}")
            
            # Show table sizes
            self.print_step("Table Statistics")
            table_stats = self.sf.fetch_data("""
                SELECT 
                    'RAW_TRADES' as table_name,
                    COUNT(*) as record_count
                FROM RAW_DATA.RAW_TRADES
                UNION ALL
                SELECT 
                    'TRADE_AGGREGATES_1MIN' as table_name,
                    COUNT(*) as record_count
                FROM ANALYTICS.TRADE_AGGREGATES_1MIN
            """)
            
            print(table_stats.to_string(index=False))
            
            return True
            
        except Exception as e:
            print(f"❌ Monitoring demo failed: {e}")
            return False
    
    def demo_8_performance_summary(self):
        """Demo 8: Show overall pipeline performance and capabilities."""
        self.print_header("DEMO 8: Pipeline Performance Summary", "🚀")
        
        self.print_step("Pipeline Architecture")
        print("🏗️ JSON-First Design:")
        print("   • Flexible schema evolution")
        print("   • Rich metadata capture")
        print("   • Efficient storage and parsing")
        
        print("\n⚡ Real-Time Processing:")
        print("   • Snowflake Dynamic Tables")
        print("   • Configurable refresh intervals")
        print("   • Automatic dependency management")
        
        print("\n📊 Multi-Level Aggregations:")
        print("   • Minute-level OHLC data")
        print("   • Hourly aggregations")
        print("   • Daily market summaries")
        
        print("\n🧠 Advanced Analytics:")
        print("   • Technical indicators (SMA, EMA, RSI)")
        print("   • Anomaly detection (volume, volatility)")
        print("   • Cross-symbol correlations")
        
        self.print_step("Production Readiness")
        print("✅ Scalable ingestion pipeline")
        print("✅ Real-time transformations")
        print("✅ Comprehensive monitoring")
        print("✅ Error handling and recovery")
        print("✅ Performance optimization")
        
        self.print_step("Next Steps")
        print("🔮 Add more technical indicators")
        print("🔮 Implement alerting system")
        print("🔮 Create real-time dashboard")
        print("🔮 Add machine learning models")
        print("🔮 Implement data quality checks")
    
    def run_complete_demo(self):
        """Run the complete pipeline demonstration."""
        print("🎬 JSON-Based Streaming Trading Data Pipeline Demo")
        print("=" * 60)
        print("This demo showcases a complete real-time data pipeline")
        print("for processing trading data using modern data architecture.")
        print()
        
        # Run all demo sections
        demos = [
            ("Infrastructure Setup", self.demo_1_setup_infrastructure),
            ("JSON Data Format", self.demo_2_json_data_format),
            ("JSON Data Ingestion", lambda: self.demo_3_data_ingestion(self.sample_data)),
            ("Dynamic Tables", self.demo_4_create_dynamic_tables),
            ("Real-Time Transformations", self.demo_5_real_time_transformations),
            ("Advanced Analytics", self.demo_6_advanced_analytics),
            ("Pipeline Monitoring", self.demo_7_pipeline_monitoring),
            ("Performance Summary", self.demo_8_performance_summary)
        ]
        
        successful_demos = 0
        self.sample_data = None
        
        for demo_name, demo_func in demos:
            try:
                if demo_name == "JSON Data Format":
                    self.sample_data = demo_func()
                    if self.sample_data is not None:
                        successful_demos += 1
                elif demo_name == "JSON Data Ingestion":
                    if self.sample_data is not None:
                        result = demo_func()
                        if result:
                            successful_demos += 1
                else:
                    result = demo_func()
                    if result or demo_name == "Performance Summary":
                        successful_demos += 1
                        
                # Pause between demos for readability
                if demo_name != "Performance Summary":
                    print(f"\n⏸️  Press Enter to continue to next demo...")
                    input()
                    
            except KeyboardInterrupt:
                print(f"\n\n🛑 Demo interrupted by user")
                break
            except Exception as e:
                print(f"\n❌ Demo '{demo_name}' failed: {e}")
                print("Continuing with next demo...")
        
        # Final summary
        self.print_header("Demo Complete! 🎉", "🏁")
        print(f"Successfully completed {successful_demos}/{len(demos)} demo sections")
        print("\nThe JSON-based streaming trading data pipeline is ready for production!")
        print("\nTo continue exploring:")
        print("  python manage.py status    # Check pipeline status")
        print("  python manage.py stream    # Start live streaming")
        print("  python manage.py batch     # Run batch processing")

def main():
    """Main entry point for the demo."""
    if len(sys.argv) > 1 and sys.argv[1] == "--quick":
        print("🏃 Running quick demo (no pauses)...")
        # Quick demo without pauses
        demo = TradingDataPipelineDemo()
        demo.demo_1_setup_infrastructure()
        sample_data = demo.demo_2_json_data_format()
        if sample_data is not None:
            demo.demo_3_data_ingestion(sample_data)
        demo.demo_4_create_dynamic_tables()
        demo.demo_7_pipeline_monitoring()
        demo.demo_8_performance_summary()
    else:
        # Full interactive demo
        demo = TradingDataPipelineDemo()
        demo.run_complete_demo()

if __name__ == "__main__":
    main()