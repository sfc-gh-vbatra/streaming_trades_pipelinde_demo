"""
Trading data generator for simulating streaming market data.
"""

import random
import time
import yfinance as yf
import pandas as pd
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Generator
from dataclasses import dataclass
from loguru import logger


@dataclass
class TradeData:
    """Represents a single trade record."""
    symbol: str
    timestamp: datetime
    price: float
    volume: int
    bid: float
    ask: float
    spread: float
    change_percent: float
    market_cap: float
    exchange: str = "NASDAQ"


class TradingDataGenerator:
    """Generates realistic trading data for streaming simulation."""
    
    def __init__(self, symbols: List[str]):
        self.symbols = symbols
        self.base_prices = {}
        self.last_prices = {}
        self.volatility = {}
        self._initialize_base_data()
    
    def _initialize_base_data(self) -> None:
        """Initialize base prices and volatility for symbols."""
        logger.info(f"Initializing base data for {len(self.symbols)} symbols")
        
        for symbol in self.symbols:
            try:
                # Get recent historical data to set realistic base prices
                ticker = yf.Ticker(symbol)
                hist = ticker.history(period="5d")
                
                if not hist.empty:
                    self.base_prices[symbol] = float(hist['Close'].iloc[-1])
                    self.last_prices[symbol] = self.base_prices[symbol]
                    
                    # Calculate volatility from recent price changes
                    price_changes = hist['Close'].pct_change().dropna()
                    self.volatility[symbol] = float(price_changes.std()) if len(price_changes) > 1 else 0.02
                else:
                    # Fallback values if data unavailable
                    self.base_prices[symbol] = random.uniform(50, 300)
                    self.last_prices[symbol] = self.base_prices[symbol]
                    self.volatility[symbol] = 0.02
                    
                logger.debug(f"{symbol}: base_price=${self.base_prices[symbol]:.2f}, volatility={self.volatility[symbol]:.4f}")
                
            except Exception as e:
                logger.warning(f"Failed to get data for {symbol}: {e}")
                # Use random values as fallback
                self.base_prices[symbol] = random.uniform(50, 300)
                self.last_prices[symbol] = self.base_prices[symbol]
                self.volatility[symbol] = 0.02
    
    def _generate_price_movement(self, symbol: str) -> float:
        """Generate realistic price movement based on volatility."""
        volatility = self.volatility.get(symbol, 0.02)
        
        # Random walk with slight mean reversion
        random_change = random.gauss(0, volatility)
        mean_reversion = (self.base_prices[symbol] - self.last_prices[symbol]) * 0.001
        
        price_change = random_change + mean_reversion
        new_price = self.last_prices[symbol] * (1 + price_change)
        
        # Ensure price doesn't go negative or too extreme
        new_price = max(new_price, self.base_prices[symbol] * 0.1)
        new_price = min(new_price, self.base_prices[symbol] * 10)
        
        return new_price
    
    def generate_trade(self, symbol: str) -> TradeData:
        """Generate a single trade record for the given symbol."""
        current_time = datetime.now(timezone.utc).replace(tzinfo=None)
        
        # Generate new price
        new_price = self._generate_price_movement(symbol)
        self.last_prices[symbol] = new_price
        
        # Calculate change percentage from base price
        change_percent = ((new_price - self.base_prices[symbol]) / self.base_prices[symbol]) * 100
        
        # Generate bid/ask spread (typically 0.01% to 0.1% of price)
        spread_pct = random.uniform(0.0001, 0.001)
        spread = new_price * spread_pct
        bid = new_price - (spread / 2)
        ask = new_price + (spread / 2)
        
        # Generate volume (realistic trading volumes)
        volume = random.randint(100, 10000)
        
        # Estimate market cap (simplified calculation)
        # In reality, this would need actual shares outstanding
        estimated_shares = random.randint(1_000_000_000, 10_000_000_000)
        market_cap = new_price * estimated_shares
        
        return TradeData(
            symbol=symbol,
            timestamp=current_time,
            price=round(new_price, 2),
            volume=volume,
            bid=round(bid, 2),
            ask=round(ask, 2),
            spread=round(spread, 4),
            change_percent=round(change_percent, 2),
            market_cap=int(market_cap)
        )
    
    def generate_batch(self, batch_size: int) -> List[TradeData]:
        """Generate a batch of trade records."""
        trades = []
        
        for _ in range(batch_size):
            symbol = random.choice(self.symbols)
            trade = self.generate_trade(symbol)
            trades.append(trade)
        
        return trades
    
    def stream_trades(self, interval_seconds: int = 5, batch_size: int = 100) -> Generator[List[TradeData], None, None]:
        """Generate continuous stream of trading data."""
        logger.info(f"Starting trade stream: {batch_size} trades every {interval_seconds} seconds")
        
        while True:
            try:
                trades = self.generate_batch(batch_size)
                logger.debug(f"Generated batch of {len(trades)} trades")
                yield trades
                time.sleep(interval_seconds)
                
            except KeyboardInterrupt:
                logger.info("Trade stream stopped by user")
                break
            except Exception as e:
                logger.error(f"Error generating trades: {e}")
                time.sleep(interval_seconds)
                continue


def trades_to_dataframe(trades: List[TradeData]) -> pd.DataFrame:
    """Convert list of TradeData to pandas DataFrame with JSON format."""
    import json
    import uuid
    
    data = []
    for trade in trades:
        # Create JSON trade data
        trade_json = {
            'symbol': trade.symbol,
            'timestamp': trade.timestamp.isoformat(),
            'price': trade.price,
            'volume': trade.volume,
            'bid': trade.bid,
            'ask': trade.ask,
            'spread': trade.spread,
            'change_percent': trade.change_percent,
            'market_cap': trade.market_cap,
            'exchange': trade.exchange,
            'trade_type': 'market',  # Additional field for JSON format
            'currency': 'USD',       # Additional metadata
            'market_session': 'regular'  # Additional market data
        }
        
        data.append({
            'TRADE_ID': f"{trade.symbol}_{trade.timestamp.strftime('%Y%m%d_%H%M%S_%f')}_{uuid.uuid4().hex[:8]}",
            'TRADE_DATA': json.dumps(trade_json)
        })
    
    return pd.DataFrame(data)


if __name__ == "__main__":
    # Test the data generator
    from config import settings
    
    logger.info("Testing trading data generator")
    generator = TradingDataGenerator(settings.symbol_list)
    
    # Generate a few batches
    for i, trades in enumerate(generator.stream_trades(interval_seconds=2, batch_size=10)):
        df = trades_to_dataframe(trades)
        print(f"\nBatch {i+1}:")
        print(df.head())
        
        if i >= 2:  # Stop after 3 batches for testing
            break
