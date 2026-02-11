from py_clob_client.client import ClobClient
from py_clob_client.clob_types import OrderArgs
from py_clob_client.order_builder.constants import BUY
import os
from dotenv import load_dotenv

load_dotenv()

host = "https://clob.polymarket.com"
chain_id = 137  # Polygon mainnet
private_key = os.getenv("POLYBOT_PRIVATE_KEY")
funder_address = os.getenv("POLYBOT_FUNDER_ADDRESS")

# Step 1: Derive API credentials
temp_client = ClobClient(host, key=private_key, chain_id=chain_id)
creds = temp_client.create_or_derive_api_creds()

print("API Key:", creds.api_key)
print("Secret:", creds.secret)
print("Passphrase:", creds.passphrase)

# Step 2: Reinitialize with full auth (Gnosis Safe = type 2)
signature_type = 2

client = ClobClient(
    host,
    key=private_key,
    chain_id=chain_id,
    creds=creds,
    signature_type=signature_type,
    funder=funder_address,
)

# Step 3: Place an order (example)
market = client.get_market("YOUR_TOKEN_ID")

response = client.create_and_post_order(
    OrderArgs(
        token_id="YOUR_TOKEN_ID",
        price=0.65,
        size=10,
        side=BUY,
    ),
    options={
        "tick_size": market["minimum_tick_size"],
        "neg_risk": market["neg_risk"],
    },
)

print(f"Order placed! ID: {response['orderID']}")
