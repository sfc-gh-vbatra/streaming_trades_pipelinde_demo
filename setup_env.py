#!/usr/bin/env python3
"""
Environment setup helper for the Trading Data Pipeline.
"""

import os
from pathlib import Path


def setup_environment():
    """Set up the environment file and check dependencies."""
    project_dir = Path(__file__).parent
    env_file = project_dir / ".env"
    template_file = project_dir / "config_example.env"
    
    print("🔧 Trading Data Pipeline - Environment Setup")
    print("=" * 50)
    
    # Check if .env file exists
    if env_file.exists():
        print("✅ .env file already exists")
    else:
        if template_file.exists():
            # Copy template to .env
            import shutil
            shutil.copy(template_file, env_file)
            print("✅ Created .env file from template")
        else:
            # Create basic .env file
            env_content = """# Snowflake Configuration - Key Pair Authentication
SNOWFLAKE_ACCOUNT=your_account.region.cloud
SNOWFLAKE_USER=your_username
SNOWFLAKE_PRIVATE_KEY_PATH=/path/to/your/rsa_key.p8
SNOWFLAKE_PRIVATE_KEY_PASSPHRASE=your_private_key_passphrase_if_any
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=TRADING_DEMO
SNOWFLAKE_SCHEMA=RAW_DATA
SNOWFLAKE_ROLE=ACCOUNTADMIN

# Trading Data Configuration
STREAMING_INTERVAL_SECONDS=5
BATCH_SIZE=100
SYMBOLS=AAPL,GOOGL,MSFT,TSLA,AMZN,NVDA,META,NFLX,AMD,INTC
"""
            with open(env_file, 'w') as f:
                f.write(env_content)
            print("✅ Created basic .env file")
    
    # Check Python dependencies
    print("\n🔍 Checking Python dependencies...")
    
    required_packages = [
        "snowflake-connector-python",
        "snowflake-sqlalchemy", 
        "pandas",
        "pydantic",
        "pydantic-settings",
        "yfinance",
        "loguru",
        "cryptography"
    ]
    
    missing_packages = []
    
    for package in required_packages:
        try:
            __import__(package.replace("-", "_"))
            print(f"  ✅ {package}")
        except ImportError:
            print(f"  ❌ {package} - MISSING")
            missing_packages.append(package)
    
    if missing_packages:
        print(f"\n⚠️  Missing packages detected!")
        print(f"📦 Install missing packages with:")
        print(f"   pip install {' '.join(missing_packages)}")
        print(f"\n📦 Or install all requirements:")
        print(f"   pip install -r requirements.txt")
    else:
        print(f"\n✅ All required packages are installed!")
    
    # Test configuration loading
    print(f"\n🧪 Testing configuration...")
    try:
        from config import settings
        print(f"✅ Configuration loaded successfully")
        print(f"📊 Configured symbols: {len(settings.symbol_list)}")
        print(f"⚙️  Batch size: {settings.batch_size}")
    except Exception as e:
        print(f"❌ Configuration test failed: {e}")
        print(f"💡 Please edit .env file with your Snowflake credentials")
        return False
    
    print(f"\n🚀 Setup complete! Next steps:")
    print(f"   1. Generate RSA key pair: python setup_keypair.py")
    print(f"   2. Edit .env with your Snowflake credentials")
    print(f"   3. Run: python demo.py")
    print(f"   4. Or: python manage.py setup")
    
    return True


if __name__ == "__main__":
    setup_environment()
