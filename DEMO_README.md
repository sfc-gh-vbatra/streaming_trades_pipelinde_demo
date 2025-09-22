# 🚀 JSON-Based Streaming Trading Data Pipeline Demo

This demo showcases a complete **real-time trading data pipeline** using modern data architecture patterns with **JSON-first design** and **Snowflake Dynamic Tables**.

## ✨ What This Demo Shows

### 🏗️ **Infrastructure**
- Snowflake database and schema setup
- JSON-based raw data table (`VARIANT` type)
- 7 Dynamic Tables for real-time transformations

### 📊 **JSON Data Format**
- Flexible schema with rich metadata
- Sample JSON structure with trading data
- Schema evolution capabilities

### ⚡ **Real-Time Processing**
- JSON parsing in SQL using `PARSE_JSON()`
- Multi-level aggregations (minute → hour → daily)
- Automatic refresh with configurable lag times

### 🧠 **Advanced Analytics**
- **OHLC aggregations** at multiple time windows
- **Technical indicators** (SMA, EMA, RSI, momentum)
- **Anomaly detection** for unusual trading activity
- **Cross-symbol correlations** analysis
- **Market summaries** with performance rankings

### 📈 **Pipeline Features**
- Real-time data ingestion
- Comprehensive monitoring
- Production-ready architecture
- Error handling and recovery

## 🎯 How to Run the Demo

### **Interactive Demo (Recommended)**
```bash
python demo.py
```
This runs the full interactive demo with pauses between sections, allowing you to see each step clearly.

### **Quick Demo**
```bash
python demo.py --quick
```
Runs all demo sections without pauses for a faster overview.

### **Manual Commands**
You can also run individual pipeline commands:
```bash
# Check current status
python manage.py status

# Run batch processing
python manage.py batch --batches 3

# Start streaming (Ctrl+C to stop)
python manage.py stream

# Setup infrastructure only
python manage.py setup
```

## 📋 Demo Sections

1. **🏗️ Infrastructure Setup** - Creates database, schemas, and tables
2. **📊 JSON Data Format** - Shows flexible JSON structure
3. **📥 JSON Data Ingestion** - Demonstrates data loading
4. **⚡ Dynamic Tables Creation** - Sets up real-time transformations
5. **🔄 Real-Time Transformations** - Shows live data processing
6. **🧠 Advanced Analytics** - Displays complex analytics
7. **📊 Pipeline Monitoring** - Shows status and metrics
8. **🚀 Performance Summary** - Architecture overview

## 🎬 Sample Demo Output

```
🏗️ DEMO 1: Infrastructure Setup
================================
✅ Infrastructure setup completed!
📄 TRADE_ID: VARCHAR(50)
📄 TRADE_DATA: VARIANT
📄 INGESTION_TIME: TIMESTAMP_NTZ(9)

📊 DEMO 2: JSON Data Format
============================
{
  "symbol": "AAPL",
  "timestamp": "2025-09-10T04:15:42.888586",
  "price": 124.13,
  "volume": 3998,
  "trade_type": "market",
  "currency": "USD",
  "market_session": "regular"
}

⚡ DEMO 4: Dynamic Tables Creation
===================================
✅ All dynamic tables created successfully!
📊 Minute-level OHLC with JSON parsing
📈 Moving averages and momentum indicators
🌍 Real-time market overview
🚨 Volume and volatility anomaly detection
🕐 Hourly aggregations (downstream)
📅 Daily market performance
🔗 Cross-symbol correlation analysis
```

## 🔗 Dynamic Tables Created

| Table | Purpose | Lag | Features |
|-------|---------|-----|----------|
| `TRADE_AGGREGATES_1MIN` | Minute OHLC | 1 min | JSON parsing, price aggregation |
| `TECHNICAL_INDICATORS` | Technical analysis | 1 min | SMA, EMA, RSI, momentum |
| `MARKET_SUMMARY` | Market overview | 2 min | Current prices, daily changes |
| `TRADING_ANOMALIES` | Anomaly detection | 1 min | Volume/volatility alerts |
| `TRADE_AGGREGATES_1HOUR` | Hourly aggregation | 5 min | Downstream from minute data |
| `DAILY_MARKET_SUMMARY` | Daily performance | 10 min | Performance rankings |
| `SYMBOL_CORRELATIONS` | Correlation analysis | 15 min | Cross-symbol relationships |

## 🚀 Architecture Benefits

### **JSON-First Design**
✅ **Flexible schema evolution** - Add fields without table changes  
✅ **Rich metadata capture** - Complex nested structures  
✅ **Efficient storage** - Snowflake `VARIANT` compression  

### **Real-Time Processing**
✅ **Dynamic Tables** - Automatic refresh with dependencies  
✅ **Configurable lag** - Balance freshness vs. performance  
✅ **SQL-based transformations** - No external processing needed  

### **Production Ready**
✅ **Scalable ingestion** - Handle high-throughput streams  
✅ **Monitoring & alerting** - Pipeline health visibility  
✅ **Error handling** - Robust failure recovery  

## 🔮 Next Steps

After running the demo, you can:

1. **Explore the data**:
   ```sql
   SELECT * FROM ANALYTICS.TRADE_AGGREGATES_1MIN LIMIT 10;
   SELECT * FROM ANALYTICS.TECHNICAL_INDICATORS LIMIT 5;
   ```

2. **Start live streaming**:
   ```bash
   python manage.py stream
   ```

3. **Build a dashboard** connecting to the dynamic tables

4. **Add more analytics** like ML models, alerts, or custom indicators

5. **Scale up** by increasing batch sizes and symbol lists

---

🎯 **Ready to see modern streaming data architecture in action?**  
Run `python demo.py` and explore the future of real-time data processing!
