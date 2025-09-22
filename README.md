# 🚀 Real-Time Trading Data Pipeline with Snowflake Dynamic Tables

A comprehensive demo showcasing streaming trading data ingestion into Snowflake with real-time data transformations using Snowflake Dynamic Tables.

## 📋 Overview

This project demonstrates a complete end-to-end streaming data pipeline that:

- **Generates** realistic trading data for major stocks (AAPL, GOOGL, MSFT, etc.)
- **Streams** data continuously into Snowflake
- **Transforms** data in real-time using Snowflake Dynamic Tables
- **Monitors** pipeline health and data quality
- **Provides** real-time analytics dashboard

## 🏗️ Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│  Data Generator │───▶│ Streaming       │───▶│    Snowflake    │
│   (Trading)     │    │ Pipeline        │    │   (Raw Data)    │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                                                       │
                                                       ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Analytics     │◀───│   Dynamic       │◀───│  Transformations│
│   Dashboard     │    │   Tables        │    │    (Real-time)  │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

## 🔧 Features

### Data Generation
- **Realistic Market Data**: Uses Yahoo Finance for base prices and volatility
- **Continuous Streaming**: Configurable batch sizes and intervals
- **Multiple Symbols**: Support for various stock symbols
- **Market Simulation**: Bid/ask spreads, volume patterns, price movements

### Snowflake Integration
- **Key Pair Authentication**: Enhanced security with RSA key pairs
- **Dynamic Tables**: Real-time data transformations
- **Automated Schema Setup**: Database, schema, and table creation
- **Batch Ingestion**: Efficient data loading with metadata tracking
- **Connection Management**: Robust connection handling with retries

### Real-time Analytics
- **1-Minute Aggregates**: OHLC data, volume, volatility
- **Technical Indicators**: Moving averages, momentum, trends
- **Market Summary**: Performance rankings, gainers/losers
- **Anomaly Detection**: Unusual volume and volatility patterns

### Monitoring & Alerting
- **Pipeline Health**: Data freshness, ingestion rates
- **Real-time Dashboard**: Console-based analytics display
- **Alert System**: Price and volume anomaly notifications
- **Comprehensive Logging**: Structured logging with rotation

## 🔐 Security

This pipeline uses **RSA key pair authentication** for connecting to Snowflake, providing several security advantages over traditional password authentication:

- **Enhanced Security**: Private keys are more secure than passwords
- **No Password Storage**: Eliminates password exposure in configuration files
- **Rotation Capability**: Easy key rotation without password changes
- **Audit Trail**: Better tracking of authentication events
- **Production Ready**: Recommended for enterprise deployments

## 🚀 Quick Start

### Prerequisites

1. **Snowflake Account**: Active Snowflake account with appropriate permissions
2. **Python 3.8+**: Required for running the pipeline
3. **Internet Connection**: For fetching initial stock data

### Installation

1. **Clone the repository:**
   ```bash
   git clone <repository-url>
   cd pipelinde_dagster_demo
   ```

2. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

3. **Configure environment:**
   ```bash
   cp config_example.env .env
   # Edit .env with your Snowflake credentials
   ```

### Configuration

The pipeline uses **key pair authentication** for enhanced security with Snowflake.

#### 1. Generate RSA Key Pair

```bash
python setup_keypair.py
```

This will:
- Generate an RSA key pair (2048-bit)
- Save private key as `rsa_key.p8`
- Save public key as `rsa_key.pub`
- Update your `.env` file automatically
- Provide SQL command to add public key to Snowflake

#### 2. Configure Snowflake User

Run this SQL command in Snowflake (replace with your username and the generated public key):

```sql
ALTER USER your_username SET RSA_PUBLIC_KEY='MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQE...';
```

#### 3. Environment Variables

Your `.env` file will be configured with:

```env
# Snowflake Configuration - Key Pair Authentication
SNOWFLAKE_ACCOUNT=your_account.region.cloud
SNOWFLAKE_USER=your_username
SNOWFLAKE_PRIVATE_KEY_PATH=/path/to/rsa_key.p8
SNOWFLAKE_PRIVATE_KEY_PASSPHRASE=optional_passphrase
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=TRADING_DEMO
SNOWFLAKE_SCHEMA=RAW_DATA
SNOWFLAKE_ROLE=ACCOUNTADMIN

# Trading Data Configuration
STREAMING_INTERVAL_SECONDS=5
BATCH_SIZE=100
SYMBOLS=AAPL,GOOGL,MSFT,TSLA,AMZN,NVDA,META,NFLX,AMD,INTC
```

### Running the Pipeline

1. **Generate key pair (one-time):**
   ```bash
   python manage.py setup-keypair
   # or directly: python setup_keypair.py
   ```

2. **Setup Snowflake (one-time):**
   ```bash
   python manage.py setup
   ```

3. **Run streaming pipeline:**
   ```bash
   python manage.py stream
   ```

4. **Run in batch mode (for testing):**
   ```bash
   python manage.py batch --batches 5
   ```

5. **Monitor pipeline:**
   ```bash
   python manage.py status
   ```

### Analytics Dashboard

1. **Real-time dashboard:**
   ```bash
   python analytics_dashboard.py --mode dashboard --auto-refresh
   ```

2. **Alert monitoring:**
   ```bash
   python analytics_dashboard.py --mode alerts
   ```

3. **Test dashboard components:**
   ```bash
   python analytics_dashboard.py --mode test
   ```

## 📊 Snowflake Dynamic Tables

The pipeline creates several dynamic tables for real-time analytics:

### 1. Trade Aggregates (1-minute windows)
```sql
ANALYTICS.TRADE_AGGREGATES_1MIN
```
- OHLC data per symbol per minute
- Volume aggregations
- Price volatility calculations
- Trade count metrics

### 2. Technical Indicators
```sql
ANALYTICS.TECHNICAL_INDICATORS
```
- Moving averages (5, 15, 30 minutes)
- Price momentum indicators
- Volume trend analysis
- Volatility metrics

### 3. Market Summary
```sql
ANALYTICS.MARKET_SUMMARY
```
- Performance rankings
- Daily statistics
- Volume rankings
- Real-time market overview

### 4. Anomaly Detection
```sql
ANALYTICS.TRADING_ANOMALIES
```
- Unusual volume detection
- High volatility alerts
- Statistical outlier identification
- Z-score calculations

## 🔍 Monitoring

### Pipeline Health Checks

```bash
# Check data freshness
python -c "
from streaming_pipeline import PipelineMonitor
from snowflake_connector import SnowflakeConnector
monitor = PipelineMonitor(SnowflakeConnector())
print('Data is fresh:', monitor.check_data_freshness())
"

# Get ingestion statistics
python -c "
from streaming_pipeline import PipelineMonitor
from snowflake_connector import SnowflakeConnector
monitor = PipelineMonitor(SnowflakeConnector())
stats = monitor.get_ingestion_stats(hours=1)
print('Ingestion stats:', stats)
"
```

### Dashboard Features

The real-time dashboard displays:
- 💚 System health status
- 📈 Top performing stocks
- 📊 Volume leaders
- ⚠️ Recent anomalies
- 📊 Technical signals

### Sample Dashboard Output

```
🚀 REAL-TIME TRADING ANALYTICS DASHBOARD
📊 Last Updated: 2024-01-15 14:30:45
================================================================================

💚 SYSTEM HEALTH
--------------------------------------------------------------------------------
Data Freshness: 🟢 HEALTHY (Last: 2 min ago)
Recent Records: 5,847

📈 MARKET LEADERS
--------------------------------------------------------------------------------
Symbol   Price      Change%    Volume     Rank  
--------------------------------------------------------------------------------
TSLA     $285.50    +3.45%     2.1M       #1    
NVDA     $695.20    +2.87%     1.8M       #2    
AAPL     $185.40    +1.23%     3.2M       #3    

📊 VOLUME LEADERS
--------------------------------------------------------------------------------
AAPL: 3.2M (+1.23%)
MSFT: 2.8M (+0.95%)
GOOGL: 2.3M (-0.45%)

⚠️ RECENT ANOMALIES
--------------------------------------------------------------------------------
TSLA: HIGH_VOLUME volume, NORMAL volatility (Z-score: 2.45)
AMD: HIGH_VOLUME volume, HIGH_VOLATILITY volatility (Z-score: 3.12)

📊 TECHNICAL SIGNALS
--------------------------------------------------------------------------------
TSLA: $285.50 (5min momentum: +2.34%) 🟢 BULL
NVDA: $695.20 (5min momentum: +1.89%) 🟡 NEUTRAL
```

## 🛠️ Customization

### Adding New Symbols

Edit the `SYMBOLS` configuration in your `.env` file:
```env
SYMBOLS=AAPL,GOOGL,MSFT,TSLA,AMZN,NVDA,META,NFLX,AMD,INTC,UBER,SPOT
```

### Adjusting Streaming Parameters

```env
STREAMING_INTERVAL_SECONDS=10  # Stream every 10 seconds
BATCH_SIZE=50                  # 50 trades per batch
```

### Creating Custom Dynamic Tables

Add your own dynamic tables in `snowflake_connector.py`:

```sql
CREATE OR REPLACE DYNAMIC TABLE ANALYTICS.CUSTOM_ANALYSIS
TARGET_LAG = '2 minutes'
WAREHOUSE = COMPUTE_WH
AS
SELECT 
    SYMBOL,
    -- Your custom logic here
FROM RAW_DATA.RAW_TRADES
```

## 🔧 Troubleshooting

### Common Issues

1. **Snowflake Connection Failed**
   - Verify credentials in `.env` file
   - Check network connectivity
   - Ensure warehouse is running

2. **No Data in Dynamic Tables**
   - Check if raw data is being ingested
   - Verify dynamic table refresh settings
   - Check warehouse permissions

3. **High Memory Usage**
   - Reduce batch size in configuration
   - Increase streaming interval
   - Monitor Snowflake warehouse usage

### Debug Mode

Enable debug logging:
```python
import logging
logging.basicConfig(level=logging.DEBUG)
```

### Performance Tuning

1. **Snowflake Optimization:**
   - Use appropriate warehouse size
   - Optimize dynamic table TARGET_LAG
   - Consider clustering keys for large datasets

2. **Pipeline Optimization:**
   - Adjust batch sizes based on volume
   - Use connection pooling for high throughput
   - Monitor memory usage and adjust accordingly

## 📈 Scaling Considerations

### Production Deployment

1. **Infrastructure:**
   - Use dedicated Snowflake warehouse
   - Implement proper error handling
   - Add comprehensive monitoring

2. **Data Retention:**
   - Implement data lifecycle policies
   - Archive old data to cheaper storage
   - Set up automated cleanup jobs

3. **Security:**
   - Use Snowflake key-pair authentication
   - Implement proper role-based access
   - Encrypt sensitive configuration

### High Volume Scenarios

- Increase Snowflake warehouse size
- Use multiple streaming processes
- Implement data partitioning strategies
- Consider Snowpipe for continuous loading

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Submit a pull request

## 📝 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 🆘 Support

For questions or issues:
1. Check the troubleshooting section
2. Review Snowflake documentation
3. Open an issue in the repository

---

**Happy Trading! 📈🚀**
