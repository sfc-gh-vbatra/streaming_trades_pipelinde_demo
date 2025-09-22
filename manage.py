#!/usr/bin/env python3
"""
Management utility for the Trading Data Pipeline.
Provides easy commands for common operations.
"""

import sys
import subprocess
import argparse
from pathlib import Path
from loguru import logger


class PipelineManager:
    """Management utility for the trading data pipeline."""
    
    def __init__(self):
        self.project_dir = Path(__file__).parent
    
    def run_command(self, command: list, capture_output: bool = False):
        """Run a command with proper error handling."""
        try:
            if capture_output:
                result = subprocess.run(command, capture_output=True, text=True, cwd=self.project_dir)
                return result.returncode == 0, result.stdout, result.stderr
            else:
                result = subprocess.run(command, cwd=self.project_dir)
                return result.returncode == 0
        except Exception as e:
            logger.error(f"Command failed: {e}")
            return False
    
    def setup(self):
        """Set up the Snowflake environment."""
        logger.info("Setting up Snowflake environment...")
        success = self.run_command([sys.executable, "streaming_pipeline.py", "--mode", "setup"])
        if success:
            logger.info("✅ Snowflake setup completed successfully")
        else:
            logger.error("❌ Snowflake setup failed")
        return success
    
    def start_streaming(self):
        """Start the streaming pipeline."""
        logger.info("Starting streaming pipeline...")
        logger.info("Press Ctrl+C to stop")
        self.run_command([sys.executable, "streaming_pipeline.py", "--mode", "stream"])
    
    def run_batch(self, num_batches: int = 5):
        """Run pipeline in batch mode."""
        logger.info(f"Running {num_batches} batches...")
        success = self.run_command([
            sys.executable, "streaming_pipeline.py", 
            "--mode", "batch", "--batches", str(num_batches)
        ])
        if success:
            logger.info(f"✅ Completed {num_batches} batches successfully")
        else:
            logger.error("❌ Batch processing failed")
        return success
    
    def show_dashboard(self, auto_refresh: bool = False):
        """Show the analytics dashboard."""
        logger.info("Starting analytics dashboard...")
        logger.info("Press Ctrl+C to stop")
        
        cmd = [sys.executable, "analytics_dashboard.py", "--mode", "dashboard"]
        if auto_refresh:
            cmd.append("--auto-refresh")
        
        self.run_command(cmd)
    
    def start_alerts(self):
        """Start the alert monitoring system."""
        logger.info("Starting alert monitoring...")
        logger.info("Press Ctrl+C to stop")
        self.run_command([sys.executable, "analytics_dashboard.py", "--mode", "alerts"])
    
    def show_status(self):
        """Show pipeline status and health."""
        logger.info("Checking pipeline status...")
        
        try:
            # Import required modules
            sys.path.append(str(self.project_dir))
            from snowflake_connector import SnowflakeConnector
            from streaming_pipeline import PipelineMonitor
            
            print("=== PIPELINE STATUS ===")
            
            # Check Snowflake connection
            try:
                sf = SnowflakeConnector()
                with sf.get_connection() as conn:
                    cursor = conn.cursor()
                    cursor.execute('SELECT CURRENT_TIMESTAMP()')
                    result = cursor.fetchone()
                    print("✅ Snowflake connection: OK")
                    print(f"🕐 Server time: {result[0]}")
                    cursor.close()
            except Exception as e:
                print(f"❌ Snowflake connection: FAILED - {e}")
                return
            
            # Get pipeline statistics
            try:
                monitor = PipelineMonitor(sf)
                
                # Check data freshness
                is_fresh = monitor.check_data_freshness(5)
                freshness_status = "OK" if is_fresh else "STALE"
                print(f"🔄 Data freshness: {freshness_status}")
                
                # Get ingestion stats  
                stats = monitor.get_ingestion_stats(24)  # Use 24h to handle timezone issues
                if stats and stats.get('TOTAL_RECORDS', 0) > 0:
                    print(f"📊 Records (last 24h): {stats.get('TOTAL_RECORDS', 0):,}")
                    print(f"📦 Batches (last 24h): {stats.get('TOTAL_BATCHES', 0):,}")
                    print(f"🔢 Unique symbols: {stats.get('UNIQUE_SYMBOLS', 0)}")
                    print(f"💰 Average price: ${stats.get('AVG_PRICE', 0):.2f}")
                    print(f"📈 Total volume: {stats.get('TOTAL_VOLUME', 0):,}")
                else:
                    print("📊 No recent data found")
                
                # Get total records count
                total_df = sf.fetch_data('SELECT COUNT(*) as total_count FROM RAW_DATA.RAW_TRADES')
                total_count = total_df.iloc[0]['TOTAL_COUNT'] if not total_df.empty else 0
                print(f"🗄️  Total records in table: {total_count:,}")
                
            except Exception as e:
                print(f"❌ Status check failed: {e}")
                
        except Exception as e:
            logger.error(f"Status check failed: {e}")
    
    def test_components(self):
        """Test individual components."""
        logger.info("Testing pipeline components...")
        
        # Test data generator
        logger.info("Testing data generator...")
        success = self.run_command([
            sys.executable, "-c",
            "from data_generator import TradingDataGenerator; "
            "from config import settings; "
            "gen = TradingDataGenerator(['AAPL', 'GOOGL']); "
            "trades = gen.generate_batch(5); "
            "print(f'✅ Generated {len(trades)} sample trades')"
        ])
        
        # Test Snowflake connection
        logger.info("Testing Snowflake connection...")
        success = self.run_command([
            sys.executable, "-c",
            "from snowflake_connector import SnowflakeConnector; "
            "sf = SnowflakeConnector(); "
            "with sf.get_connection() as conn: "
            "  cursor = conn.cursor(); "
            "  cursor.execute('SELECT CURRENT_VERSION()'); "
            "  version = cursor.fetchone(); "
            "  print(f'✅ Snowflake connected: {version[0]}');"
        ])
        
        # Test dashboard
        logger.info("Testing dashboard components...")
        self.run_command([sys.executable, "analytics_dashboard.py", "--mode", "test"])
    
    def install_deps(self):
        """Install required dependencies."""
        logger.info("Installing dependencies...")
        success = self.run_command([sys.executable, "-m", "pip", "install", "-r", "requirements.txt"])
        if success:
            logger.info("✅ Dependencies installed successfully")
        else:
            logger.error("❌ Failed to install dependencies")
        return success
    
    def create_env_file(self):
        """Create environment file from template."""
        env_file = self.project_dir / ".env"
        template_file = self.project_dir / "config_example.env"
        
        if env_file.exists():
            logger.warning("⚠️  .env file already exists")
            return False
        
        if template_file.exists():
            import shutil
            shutil.copy(template_file, env_file)
            logger.info("✅ Created .env file from template")
            logger.info("📝 Please edit .env with your Snowflake credentials")
            return True
        else:
            logger.error("❌ Template file not found")
            return False
    
    def setup_keypair(self):
        """Run the key pair authentication setup."""
        logger.info("Starting key pair authentication setup...")
        success = self.run_command([sys.executable, "setup_keypair.py"])
        if success:
            logger.info("✅ Key pair setup completed")
        else:
            logger.error("❌ Key pair setup failed")
        return success
    
    def run_demo(self, quick: bool = False):
        """Run the comprehensive pipeline demo."""
        logger.info("Starting pipeline demo...")
        demo_args = [sys.executable, "demo.py"]
        if quick:
            demo_args.append("--quick")
        self.run_command(demo_args)


def main():
    """Main entry point for the management utility."""
    parser = argparse.ArgumentParser(description="Trading Data Pipeline Manager")
    parser.add_argument("command", choices=[
        "setup", "stream", "batch", "dashboard", "alerts", 
        "status", "test", "install", "create-env", "setup-keypair", "demo"
    ], help="Command to execute")
    
    parser.add_argument("--batches", type=int, default=5, 
                       help="Number of batches for batch mode")
    parser.add_argument("--auto-refresh", action="store_true",
                       help="Enable auto-refresh for dashboard")
    parser.add_argument("--quick", action="store_true",
                       help="Run demo in quick mode (no pauses)")
    
    args = parser.parse_args()
    
    # Configure logging
    logger.remove()
    logger.add(sys.stderr, level="INFO", format="<green>{time:HH:mm:ss}</green> | <level>{message}</level>")
    
    manager = PipelineManager()
    
    try:
        if args.command == "setup":
            manager.setup()
            
        elif args.command == "stream":
            manager.start_streaming()
            
        elif args.command == "batch":
            manager.run_batch(args.batches)
            
        elif args.command == "dashboard":
            manager.show_dashboard(args.auto_refresh)
            
        elif args.command == "alerts":
            manager.start_alerts()
            
        elif args.command == "status":
            manager.show_status()
            
        elif args.command == "test":
            manager.test_components()
            
        elif args.command == "install":
            manager.install_deps()
            
        elif args.command == "create-env":
            manager.create_env_file()
            
        elif args.command == "setup-keypair":
            manager.setup_keypair()
            
        elif args.command == "demo":
            manager.run_demo(quick=args.quick)
            
    except KeyboardInterrupt:
        logger.info("👋 Stopped by user")
    except Exception as e:
        logger.error(f"❌ Command failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
