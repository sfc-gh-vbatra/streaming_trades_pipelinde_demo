#!/usr/bin/env python3
"""
Key pair authentication setup helper for Snowflake.
"""

import os
import sys
from pathlib import Path
from typing import Optional
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.backends import default_backend
import base64


def generate_key_pair(key_size: int = 2048, passphrase: Optional[str] = None) -> tuple:
    """Generate an RSA key pair."""
    # Generate private key
    private_key = rsa.generate_private_key(
        public_exponent=65537,
        key_size=key_size,
        backend=default_backend()
    )
    
    # Get the public key
    public_key = private_key.public_key()
    
    # Serialize private key
    if passphrase:
        encryption_algorithm = serialization.BestAvailableEncryption(passphrase.encode())
    else:
        encryption_algorithm = serialization.NoEncryption()
    
    private_pem = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=encryption_algorithm
    )
    
    # Serialize public key
    public_pem = public_key.public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo
    )
    
    return private_pem, public_pem


def format_public_key_for_snowflake(public_pem: bytes) -> str:
    """Format public key for Snowflake RSA_PUBLIC_KEY parameter."""
    # Remove the header, footer, and newlines
    public_key_str = public_pem.decode('utf-8')
    public_key_str = public_key_str.replace('-----BEGIN PUBLIC KEY-----', '')
    public_key_str = public_key_str.replace('-----END PUBLIC KEY-----', '')
    public_key_str = public_key_str.replace('\n', '')
    public_key_str = public_key_str.replace('\r', '')
    
    return public_key_str.strip()


def save_key_files(private_pem: bytes, public_pem: bytes, base_name: str = "rsa_key") -> tuple:
    """Save key files to disk."""
    project_dir = Path(__file__).parent
    
    private_key_path = project_dir / f"{base_name}.p8"
    public_key_path = project_dir / f"{base_name}.pub"
    
    # Save private key
    with open(private_key_path, 'wb') as f:
        f.write(private_pem)
    
    # Save public key
    with open(public_key_path, 'wb') as f:
        f.write(public_pem)
    
    # Set appropriate permissions (readable only by owner)
    os.chmod(private_key_path, 0o600)
    os.chmod(public_key_path, 0o644)
    
    return str(private_key_path), str(public_key_path)


def update_env_file(private_key_path: str, passphrase: Optional[str] = None):
    """Update the .env file with the private key path."""
    project_dir = Path(__file__).parent
    env_file = project_dir / ".env"
    
    if env_file.exists():
        # Read existing .env file
        with open(env_file, 'r') as f:
            lines = f.readlines()
        
        # Update the private key path and passphrase
        updated_lines = []
        for line in lines:
            if line.startswith('SNOWFLAKE_PRIVATE_KEY_PATH='):
                updated_lines.append(f'SNOWFLAKE_PRIVATE_KEY_PATH={private_key_path}\n')
            elif line.startswith('SNOWFLAKE_PRIVATE_KEY_PASSPHRASE='):
                if passphrase:
                    updated_lines.append(f'SNOWFLAKE_PRIVATE_KEY_PASSPHRASE={passphrase}\n')
                else:
                    updated_lines.append('SNOWFLAKE_PRIVATE_KEY_PASSPHRASE=\n')
            else:
                updated_lines.append(line)
        
        # Write back to file
        with open(env_file, 'w') as f:
            f.writelines(updated_lines)
        
        print(f"✅ Updated .env file with private key path")
    else:
        print(f"⚠️  .env file not found. Please create it from config_example.env")


def main():
    """Main setup function."""
    print("🔐 Snowflake Key Pair Authentication Setup")
    print("=" * 50)
    
    # Get user input
    print("\n📝 Configuration:")
    use_passphrase = input("Do you want to protect the private key with a passphrase? (y/N): ").lower().strip()
    
    passphrase = None
    if use_passphrase == 'y':
        import getpass
        passphrase = getpass.getpass("Enter passphrase for private key: ")
        confirm_passphrase = getpass.getpass("Confirm passphrase: ")
        
        if passphrase != confirm_passphrase:
            print("❌ Passphrases don't match!")
            sys.exit(1)
    
    # Generate key pair
    print("\n🔑 Generating RSA key pair...")
    try:
        private_pem, public_pem = generate_key_pair(passphrase=passphrase)
        print("✅ Key pair generated successfully")
    except Exception as e:
        print(f"❌ Failed to generate key pair: {e}")
        sys.exit(1)
    
    # Save key files
    print("\n💾 Saving key files...")
    try:
        private_key_path, public_key_path = save_key_files(private_pem, public_pem)
        print(f"✅ Private key saved: {private_key_path}")
        print(f"✅ Public key saved: {public_key_path}")
    except Exception as e:
        print(f"❌ Failed to save key files: {e}")
        sys.exit(1)
    
    # Update .env file
    print("\n📄 Updating .env file...")
    update_env_file(private_key_path, passphrase)
    
    # Format public key for Snowflake
    snowflake_public_key = format_public_key_for_snowflake(public_pem)
    
    # Display setup instructions
    print("\n" + "=" * 50)
    print("🚀 SETUP COMPLETE!")
    print("=" * 50)
    
    print(f"\n📁 Files created:")
    print(f"   Private key: {private_key_path}")
    print(f"   Public key:  {public_key_path}")
    
    print(f"\n🔧 Next steps:")
    print(f"   1. Connect to your Snowflake account")
    print(f"   2. Run the following SQL command to add the public key to your user:")
    
    print(f"\n📋 SQL Command (copy and execute in Snowflake):")
    print(f"   ALTER USER <your_username> SET RSA_PUBLIC_KEY='{snowflake_public_key}';")
    
    print(f"\n📝 Example with actual username:")
    print(f"   ALTER USER john_doe SET RSA_PUBLIC_KEY='{snowflake_public_key}';")
    
    print(f"\n⚠️  Important notes:")
    print(f"   - Replace <your_username> with your actual Snowflake username")
    print(f"   - Make sure your .env file has the correct SNOWFLAKE_USER setting")
    print(f"   - Keep your private key file secure and never share it")
    print(f"   - The .env file has been updated with your private key path")
    
    if passphrase:
        print(f"   - Your private key is protected with a passphrase")
    else:
        print(f"   - Your private key is NOT protected with a passphrase")
    
    print(f"\n🧪 Test the connection:")
    print(f"   python -c \"from snowflake_connector import SnowflakeConnector; sf = SnowflakeConnector(); print('✅ Connection successful!')\"")
    
    print(f"\n📚 For more information:")
    print(f"   https://docs.snowflake.com/en/user-guide/key-pair-auth")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n👋 Setup cancelled by user")
    except Exception as e:
        print(f"\n❌ Setup failed: {e}")
        sys.exit(1)

