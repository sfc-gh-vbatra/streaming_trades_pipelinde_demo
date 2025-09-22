"""
Configuration settings for the trading data streaming demo.
"""

import os
from pydantic_settings import BaseSettings, SettingsConfigDict
from typing import List, Optional


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""
    
    model_config = SettingsConfigDict(
        env_file=".env",
        case_sensitive=False,
        extra="ignore"
    )
    
    # Snowflake Configuration - Key Pair Authentication
    snowflake_account: str
    snowflake_user: str
    snowflake_private_key_path: str
    snowflake_private_key_passphrase: Optional[str] = None
    snowflake_warehouse: str = "COMPUTE_WH"
    snowflake_database: str = "TRADING_DEMO"
    snowflake_schema: str = "RAW_DATA"
    snowflake_role: str = "ACCOUNTADMIN"
    
    # Trading Data Configuration
    streaming_interval_seconds: int = 5
    batch_size: int = 100
    symbols: str = "AAPL,GOOGL,MSFT,TSLA,AMZN,NVDA,META,NFLX,AMD,INTC"
    
    @property
    def symbol_list(self) -> List[str]:
        """Return symbols as a list."""
        return [symbol.strip() for symbol in self.symbols.split(",")]
    
    @property
    def snowflake_connection_params(self) -> dict:
        """Return Snowflake connection parameters for key pair authentication."""
        params = {
            "account": self.snowflake_account,
            "user": self.snowflake_user,
            "private_key_path": self.snowflake_private_key_path,
            "warehouse": self.snowflake_warehouse,
            "database": self.snowflake_database,
            "schema": self.snowflake_schema,
            "role": self.snowflake_role,
        }
        
        # Add passphrase if provided
        if self.snowflake_private_key_passphrase:
            params["private_key_passphrase"] = self.snowflake_private_key_passphrase
            
        return params


# Global settings instance
try:
    settings = Settings()
except Exception as e:
    print("❌ Configuration Error:")
    print("   Please ensure you have created a .env file with your Snowflake credentials.")
    print("   Copy config_example.env to .env and update with your details.")
    print(f"   Error: {e}")
    raise SystemExit(1)
