"""
Analytics dashboard for visualizing trading data and dynamic table results.
"""

import pandas as pd
import time
from datetime import datetime, timedelta
from typing import Dict, List, Optional
from dataclasses import dataclass
from loguru import logger

from snowflake_connector import SnowflakeConnector
from config import settings


@dataclass
class MarketMetrics:
    """Market metrics data structure."""
    symbol: str
    current_price: float
    day_change_pct: float
    volume: int
    volatility: float
    performance_rank: int
    volume_rank: int
    last_updated: datetime


@dataclass
class TechnicalIndicators:
    """Technical indicators data structure."""
    symbol: str
    current_price: float
    ma_5min: float
    ma_15min: float
    ma_30min: float
    price_momentum_5min: float
    volume: int
    avg_volume_15min: float
    volatility: float


class AnalyticsDashboard:
    """Real-time analytics dashboard using Snowflake dynamic tables."""
    
    def __init__(self):
        self.snowflake = SnowflakeConnector()
    
    def get_market_summary(self) -> List[MarketMetrics]:
        """Get current market summary from dynamic table."""
        sql = """
        SELECT 
            SYMBOL,
            CURRENT_PRICE,
            DAY_CHANGE_PCT,
            CURRENT_VOLUME,
            PRICE_VOLATILITY,
            PERFORMANCE_RANK,
            VOLUME_RANK,
            LAST_UPDATED
        FROM ANALYTICS.MARKET_SUMMARY
        ORDER BY PERFORMANCE_RANK
        """
        
        try:
            df = self.snowflake.fetch_data(sql)
            return [
                MarketMetrics(
                    symbol=row['SYMBOL'],
                    current_price=float(row['CURRENT_PRICE']),
                    day_change_pct=float(row['DAY_CHANGE_PCT']),
                    volume=int(row['CURRENT_VOLUME']),
                    volatility=float(row['PRICE_VOLATILITY']),
                    performance_rank=int(row['PERFORMANCE_RANK']),
                    volume_rank=int(row['VOLUME_RANK']),
                    last_updated=row['LAST_UPDATED']
                )
                for _, row in df.iterrows()
            ]
        except Exception as e:
            logger.error(f"Error fetching market summary: {e}")
            return []
    
    def get_technical_indicators(self, symbol: Optional[str] = None) -> List[TechnicalIndicators]:
        """Get technical indicators from dynamic table."""
        sql = """
        SELECT 
            SYMBOL,
            AVG_PRICE,
            MA_5MIN,
            MA_15MIN,
            MA_30MIN,
            PRICE_MOMENTUM_5MIN,
            TOTAL_VOLUME,
            AVG_VOLUME_15MIN,
            PRICE_VOLATILITY,
            MINUTE_WINDOW
        FROM ANALYTICS.TECHNICAL_INDICATORS
        WHERE MINUTE_WINDOW >= DATEADD(hour, -1, CURRENT_TIMESTAMP())
        """
        
        if symbol:
            sql += f" AND SYMBOL = '{symbol}'"
        
        sql += " ORDER BY SYMBOL, MINUTE_WINDOW DESC"
        
        try:
            df = self.snowflake.fetch_data(sql)
            
            # Get latest record per symbol
            latest_df = df.groupby('SYMBOL').first().reset_index()
            
            return [
                TechnicalIndicators(
                    symbol=row['SYMBOL'],
                    current_price=float(row['AVG_PRICE']),
                    ma_5min=float(row['MA_5MIN']) if row['MA_5MIN'] else 0.0,
                    ma_15min=float(row['MA_15MIN']) if row['MA_15MIN'] else 0.0,
                    ma_30min=float(row['MA_30MIN']) if row['MA_30MIN'] else 0.0,
                    price_momentum_5min=float(row['PRICE_MOMENTUM_5MIN']) if row['PRICE_MOMENTUM_5MIN'] else 0.0,
                    volume=int(row['TOTAL_VOLUME']),
                    avg_volume_15min=float(row['AVG_VOLUME_15MIN']) if row['AVG_VOLUME_15MIN'] else 0.0,
                    volatility=float(row['PRICE_VOLATILITY']) if row['PRICE_VOLATILITY'] else 0.0
                )
                for _, row in latest_df.iterrows()
            ]
        except Exception as e:
            logger.error(f"Error fetching technical indicators: {e}")
            return []
    
    def get_trading_anomalies(self, hours: int = 1) -> List[Dict]:
        """Get recent trading anomalies from dynamic table."""
        sql = f"""
        SELECT 
            SYMBOL,
            MINUTE_WINDOW,
            AVG_PRICE,
            TOTAL_VOLUME,
            PRICE_VOLATILITY,
            VOLUME_ANOMALY,
            VOLATILITY_ANOMALY,
            VOLUME_Z_SCORE,
            DETECTION_TIME
        FROM ANALYTICS.TRADING_ANOMALIES
        WHERE DETECTION_TIME >= DATEADD(hour, -{hours}, CURRENT_TIMESTAMP())
        ORDER BY DETECTION_TIME DESC
        LIMIT 50
        """
        
        try:
            df = self.snowflake.fetch_data(sql)
            return df.to_dict('records')
        except Exception as e:
            logger.error(f"Error fetching trading anomalies: {e}")
            return []
    
    def get_price_history(self, symbol: str, hours: int = 24) -> pd.DataFrame:
        """Get price history for a specific symbol."""
        sql = f"""
        SELECT 
            MINUTE_WINDOW,
            OPEN_PRICE,
            CLOSE_PRICE,
            MIN_PRICE,
            MAX_PRICE,
            AVG_PRICE,
            TOTAL_VOLUME,
            PRICE_VOLATILITY
        FROM ANALYTICS.TRADE_AGGREGATES_1MIN
        WHERE SYMBOL = '{symbol}'
            AND MINUTE_WINDOW >= DATEADD(hour, -{hours}, CURRENT_TIMESTAMP())
        ORDER BY MINUTE_WINDOW
        """
        
        try:
            return self.snowflake.fetch_data(sql)
        except Exception as e:
            logger.error(f"Error fetching price history for {symbol}: {e}")
            return pd.DataFrame()
    
    def get_volume_leaders(self, limit: int = 10) -> List[Dict]:
        """Get top volume leaders."""
        sql = f"""
        SELECT 
            SYMBOL,
            CURRENT_PRICE,
            CURRENT_VOLUME,
            DAY_VOLUME,
            DAY_CHANGE_PCT,
            VOLUME_RANK
        FROM ANALYTICS.MARKET_SUMMARY
        ORDER BY VOLUME_RANK
        LIMIT {limit}
        """
        
        try:
            df = self.snowflake.fetch_data(sql)
            return df.to_dict('records')
        except Exception as e:
            logger.error(f"Error fetching volume leaders: {e}")
            return []
    
    def get_performance_leaders(self, limit: int = 10) -> List[Dict]:
        """Get top performance leaders (gainers/losers)."""
        sql = f"""
        SELECT 
            SYMBOL,
            CURRENT_PRICE,
            DAY_CHANGE_PCT,
            CURRENT_VOLUME,
            PERFORMANCE_RANK
        FROM ANALYTICS.MARKET_SUMMARY
        ORDER BY PERFORMANCE_RANK
        LIMIT {limit}
        """
        
        try:
            df = self.snowflake.fetch_data(sql)
            return df.to_dict('records')
        except Exception as e:
            logger.error(f"Error fetching performance leaders: {e}")
            return []
    
    def get_system_health(self) -> Dict:
        """Get system health metrics."""
        # Check data freshness
        freshness_sql = """
        SELECT 
            MAX(INGESTION_TIME) as last_ingestion,
            DATEDIFF(minute, MAX(INGESTION_TIME), CURRENT_TIMESTAMP()) as minutes_ago,
            COUNT(*) as total_records
        FROM RAW_DATA.RAW_TRADES
        WHERE INGESTION_TIME >= DATEADD(hour, -1, CURRENT_TIMESTAMP())
        """
        
        # Check dynamic table refresh status
        dynamic_table_sql = """
        SELECT 
            table_name,
            last_refresh_time,
            target_lag,
            refresh_mode
        FROM INFORMATION_SCHEMA.DYNAMIC_TABLES
        WHERE table_schema = 'ANALYTICS'
        """
        
        try:
            freshness_df = self.snowflake.fetch_data(freshness_sql)
            dynamic_tables_df = self.snowflake.fetch_data(dynamic_table_sql)
            
            health = {}
            
            if not freshness_df.empty:
                health['data_freshness'] = {
                    'last_ingestion': freshness_df.iloc[0]['LAST_INGESTION'],
                    'minutes_ago': freshness_df.iloc[0]['MINUTES_AGO'],
                    'recent_records': freshness_df.iloc[0]['TOTAL_RECORDS'],
                    'is_healthy': freshness_df.iloc[0]['MINUTES_AGO'] <= 10
                }
            
            if not dynamic_tables_df.empty:
                health['dynamic_tables'] = dynamic_tables_df.to_dict('records')
            
            return health
            
        except Exception as e:
            logger.error(f"Error fetching system health: {e}")
            return {}
    
    def print_dashboard(self, refresh_interval: int = 30, auto_refresh: bool = False):
        """Print a real-time console dashboard."""
        def clear_screen():
            import os
            os.system('cls' if os.name == 'nt' else 'clear')
        
        def print_separator(char="-", length=80):
            print(char * length)
        
        def format_currency(value):
            return f"${value:,.2f}"
        
        def format_percentage(value):
            return f"{value:+.2f}%"
        
        def format_volume(value):
            if value >= 1_000_000:
                return f"{value/1_000_000:.1f}M"
            elif value >= 1_000:
                return f"{value/1_000:.1f}K"
            else:
                return str(value)
        
        try:
            while True:
                if auto_refresh:
                    clear_screen()
                
                print("🚀 REAL-TIME TRADING ANALYTICS DASHBOARD")
                print(f"📊 Last Updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
                print_separator("=")
                
                # System Health
                health = self.get_system_health()
                if health:
                    print("\n💚 SYSTEM HEALTH")
                    print_separator()
                    if 'data_freshness' in health:
                        freshness = health['data_freshness']
                        status = "🟢 HEALTHY" if freshness['is_healthy'] else "🔴 STALE"
                        print(f"Data Freshness: {status} (Last: {freshness['minutes_ago']} min ago)")
                        print(f"Recent Records: {freshness['recent_records']:,}")
                
                # Market Summary
                market_summary = self.get_market_summary()
                if market_summary:
                    print("\n📈 MARKET LEADERS")
                    print_separator()
                    print(f"{'Symbol':<8} {'Price':<10} {'Change%':<10} {'Volume':<10} {'Rank':<6}")
                    print_separator("-")
                    
                    for metric in market_summary[:10]:
                        print(f"{metric.symbol:<8} "
                              f"{format_currency(metric.current_price):<10} "
                              f"{format_percentage(metric.day_change_pct):<10} "
                              f"{format_volume(metric.volume):<10} "
                              f"#{metric.performance_rank:<5}")
                
                # Volume Leaders
                volume_leaders = self.get_volume_leaders(5)
                if volume_leaders:
                    print("\n📊 VOLUME LEADERS")
                    print_separator()
                    for leader in volume_leaders:
                        print(f"{leader['SYMBOL']}: {format_volume(leader['CURRENT_VOLUME'])} "
                              f"({format_percentage(leader['DAY_CHANGE_PCT'])})")
                
                # Recent Anomalies
                anomalies = self.get_trading_anomalies(1)
                if anomalies:
                    print("\n⚠️  RECENT ANOMALIES")
                    print_separator()
                    for anomaly in anomalies[:5]:
                        print(f"{anomaly['SYMBOL']}: {anomaly['VOLUME_ANOMALY']} volume, "
                              f"{anomaly['VOLATILITY_ANOMALY']} volatility "
                              f"(Z-score: {anomaly['VOLUME_Z_SCORE']:.2f})")
                
                # Technical Indicators Sample
                tech_indicators = self.get_technical_indicators()
                if tech_indicators:
                    print("\n📊 TECHNICAL SIGNALS")
                    print_separator()
                    for indicator in tech_indicators[:5]:
                        momentum_signal = "🔴 BEAR" if indicator.price_momentum_5min < -2 else "🟢 BULL" if indicator.price_momentum_5min > 2 else "🟡 NEUTRAL"
                        print(f"{indicator.symbol}: {format_currency(indicator.current_price)} "
                              f"(5min momentum: {indicator.price_momentum_5min:+.2f}%) {momentum_signal}")
                
                print_separator("=")
                
                if not auto_refresh:
                    break
                
                print(f"\n🔄 Refreshing in {refresh_interval} seconds... (Ctrl+C to stop)")
                time.sleep(refresh_interval)
                
        except KeyboardInterrupt:
            print("\n👋 Dashboard stopped by user")
        except Exception as e:
            logger.error(f"Dashboard error: {e}")


class AlertSystem:
    """Alert system for trading anomalies and thresholds."""
    
    def __init__(self, dashboard: AnalyticsDashboard):
        self.dashboard = dashboard
        self.alert_history = []
    
    def check_price_alerts(self, price_change_threshold: float = 5.0) -> List[Dict]:
        """Check for significant price movements."""
        alerts = []
        market_data = self.dashboard.get_market_summary()
        
        for metric in market_data:
            if abs(metric.day_change_pct) >= price_change_threshold:
                alert = {
                    'type': 'PRICE_ALERT',
                    'symbol': metric.symbol,
                    'current_price': metric.current_price,
                    'change_pct': metric.day_change_pct,
                    'severity': 'HIGH' if abs(metric.day_change_pct) >= 10 else 'MEDIUM',
                    'timestamp': datetime.now()
                }
                alerts.append(alert)
        
        return alerts
    
    def check_volume_alerts(self, volume_threshold: float = 2.0) -> List[Dict]:
        """Check for unusual volume activity."""
        alerts = []
        anomalies = self.dashboard.get_trading_anomalies(1)
        
        for anomaly in anomalies:
            if abs(anomaly['VOLUME_Z_SCORE']) >= volume_threshold:
                alert = {
                    'type': 'VOLUME_ALERT',
                    'symbol': anomaly['SYMBOL'],
                    'volume_z_score': anomaly['VOLUME_Z_SCORE'],
                    'anomaly_type': anomaly['VOLUME_ANOMALY'],
                    'severity': 'HIGH' if abs(anomaly['VOLUME_Z_SCORE']) >= 3.0 else 'MEDIUM',
                    'timestamp': datetime.now()
                }
                alerts.append(alert)
        
        return alerts
    
    def run_alert_monitoring(self, check_interval: int = 60):
        """Run continuous alert monitoring."""
        logger.info("Starting alert monitoring system")
        
        try:
            while True:
                # Check price alerts
                price_alerts = self.check_price_alerts()
                for alert in price_alerts:
                    logger.warning(f"PRICE ALERT: {alert['symbol']} {alert['change_pct']:+.2f}% "
                                  f"at ${alert['current_price']:.2f}")
                
                # Check volume alerts
                volume_alerts = self.check_volume_alerts()
                for alert in volume_alerts:
                    logger.warning(f"VOLUME ALERT: {alert['symbol']} unusual {alert['anomaly_type']} "
                                  f"(Z-score: {alert['volume_z_score']:.2f})")
                
                self.alert_history.extend(price_alerts + volume_alerts)
                
                time.sleep(check_interval)
                
        except KeyboardInterrupt:
            logger.info("Alert monitoring stopped")


def main():
    """Main entry point for the analytics dashboard."""
    import argparse
    
    parser = argparse.ArgumentParser(description='Trading Analytics Dashboard')
    parser.add_argument('--mode', choices=['dashboard', 'alerts', 'test'], 
                       default='dashboard', help='Run mode')
    parser.add_argument('--refresh', type=int, default=30, 
                       help='Dashboard refresh interval (seconds)')
    parser.add_argument('--auto-refresh', action='store_true',
                       help='Enable auto-refresh for dashboard')
    
    args = parser.parse_args()
    
    dashboard = AnalyticsDashboard()
    
    try:
        if args.mode == 'dashboard':
            dashboard.print_dashboard(
                refresh_interval=args.refresh,
                auto_refresh=args.auto_refresh
            )
            
        elif args.mode == 'alerts':
            alert_system = AlertSystem(dashboard)
            alert_system.run_alert_monitoring()
            
        elif args.mode == 'test':
            print("Testing dashboard components...")
            
            # Test market summary
            market_data = dashboard.get_market_summary()
            print(f"Market data: {len(market_data)} symbols")
            
            # Test technical indicators
            tech_data = dashboard.get_technical_indicators()
            print(f"Technical indicators: {len(tech_data)} symbols")
            
            # Test anomalies
            anomalies = dashboard.get_trading_anomalies()
            print(f"Recent anomalies: {len(anomalies)}")
            
            # Test system health
            health = dashboard.get_system_health()
            print(f"System health: {health}")
            
    except Exception as e:
        logger.error(f"Dashboard failed: {e}")


if __name__ == "__main__":
    main()

