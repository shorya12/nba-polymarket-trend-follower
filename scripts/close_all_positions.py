#!/usr/bin/env python3
"""
Close all Polymarket positions.

This script:
1. Fetches all token balances from the wallet
2. Cancels all open orders
3. Sells all tokens at market price to close positions

Usage:
    python scripts/close_all_positions.py [--dry-run] [--force]

Arguments:
    --dry-run    Show what would be sold without executing
    --force      Bypass minimum order value check ($1) to exit positions at any price
"""

import sys
import os
import time
import math
import requests

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dotenv import load_dotenv
from web3 import Web3
from py_clob_client.client import ClobClient
from py_clob_client.clob_types import OrderArgs, OrderType, PartialCreateOrderOptions, AssetType, BalanceAllowanceParams
from py_clob_client.order_builder.constants import SELL

# Contract addresses (Polygon mainnet)
CTF_ADDRESS = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"
EXCHANGE_ADDRESS = "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E"
NEG_RISK_EXCHANGE_ADDRESS = "0xC5d563A36AE78145C45a50134d48A1215220f80a"
NEG_RISK_ADAPTER_ADDRESS = "0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296"

# Minimal ABIs
CTF_ABI = [
    {"constant": True, "inputs": [{"name": "_owner", "type": "address"}, {"name": "_operator", "type": "address"}], "name": "isApprovedForAll", "outputs": [{"name": "", "type": "bool"}], "type": "function"},
    {"constant": False, "inputs": [{"name": "_operator", "type": "address"}, {"name": "_approved", "type": "bool"}], "name": "setApprovalForAll", "outputs": [], "type": "function"},
    {"constant": True, "inputs": [{"name": "_owner", "type": "address"}, {"name": "_id", "type": "uint256"}], "name": "balanceOf", "outputs": [{"name": "", "type": "uint256"}], "type": "function"},
]


def get_positions_from_data_api(wallet_address: str) -> list[dict]:
    """
    Fetch positions from Polymarket Data API.
    
    Returns list of positions with token_id and size.
    """
    url = "https://data-api.polymarket.com/positions"
    params = {
        "user": wallet_address.lower(),
        "sizeThreshold": 0,  # Get all positions including small ones
        "limit": 500,
    }
    
    try:
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
        data = response.json()
        
        positions = []
        for pos in data:
            size = float(pos.get("size", 0))
            if size > 0.01:  # Ignore dust
                cur_price = float(pos.get("curPrice", 0.5))
                positions.append({
                    "token_id": pos.get("asset", ""),
                    "condition_id": pos.get("conditionId", ""),
                    "balance": size,
                    "title": pos.get("title", "unknown"),
                    "outcome": pos.get("outcome", "unknown"),
                    "slug": pos.get("slug", "unknown"),
                    "current_value": float(pos.get("currentValue", 0)),
                    "cur_price": cur_price,
                    "neg_risk": pos.get("negativeRisk", False),
                    "redeemable": pos.get("redeemable", False),
                    "mergeable": pos.get("mergeable", False),
                    # A position is "resolved winning" if price is 1.0 (price takes priority)
                    "is_resolved_winning": cur_price >= 0.99,
                    # A position is "resolved losing" if price is 0.0 (even if API says redeemable)
                    "is_resolved_losing": cur_price <= 0.01 and not cur_price >= 0.99,
                })
        return positions
    except Exception as e:
        print(f"  Warning: Data API failed: {e}")
        return []


def check_and_fix_onchain_approvals(web3: Web3, account, wallet_address: str, dry_run: bool = False) -> dict:
    """Check on-chain CTF approvals and set them if missing."""
    ctf = web3.eth.contract(
        address=Web3.to_checksum_address(CTF_ADDRESS),
        abi=CTF_ABI,
    )
    results = {}
    spenders = {
        "Exchange": EXCHANGE_ADDRESS,
        "NegRiskExchange": NEG_RISK_EXCHANGE_ADDRESS,
        "NegRiskAdapter": NEG_RISK_ADAPTER_ADDRESS,
    }
    for name, addr in spenders.items():
        approved = ctf.functions.isApprovedForAll(
            Web3.to_checksum_address(wallet_address),
            Web3.to_checksum_address(addr),
        ).call()
        results[name] = approved
        if not approved and not dry_run:
            print(f"    Setting CTF approval for {name}...")
            tx = ctf.functions.setApprovalForAll(
                Web3.to_checksum_address(addr), True,
            ).build_transaction({
                "from": wallet_address,
                "nonce": web3.eth.get_transaction_count(wallet_address, 'pending'),
                "gas": 100000,
                "gasPrice": web3.eth.gas_price,
            })
            signed = account.sign_transaction(tx)
            tx_hash = web3.eth.send_raw_transaction(signed.raw_transaction)
            receipt = web3.eth.wait_for_transaction_receipt(tx_hash, timeout=120)
            if receipt["status"] == 1:
                print(f"    Approved: {tx_hash.hex()}")
                results[name] = True
            else:
                print(f"    FAILED: {tx_hash.hex()}")
    return results


def get_onchain_balance(web3: Web3, wallet_address: str, token_id: str) -> float:
    """Get actual on-chain ERC-1155 balance for a specific token."""
    ctf = web3.eth.contract(
        address=Web3.to_checksum_address(CTF_ADDRESS),
        abi=CTF_ABI,
    )
    raw = ctf.functions.balanceOf(
        Web3.to_checksum_address(wallet_address),
        int(token_id),
    ).call()
    # CTF tokens have 6 decimals (like USDC)
    return raw / 1e6


def main():
    """Main entry point."""
    load_dotenv()
    
    # Parse arguments
    dry_run = "--dry-run" in sys.argv or "-n" in sys.argv
    force = "--force" in sys.argv or "-f" in sys.argv
    
    # Load credentials
    private_key = os.getenv("POLYBOT_PRIVATE_KEY")
    funder = os.getenv("POLYBOT_FUNDER_ADDRESS")
    signature_type = int(os.getenv("POLYBOT_SIGNATURE_TYPE", "0"))
    
    if not private_key:
        print("Error: POLYBOT_PRIVATE_KEY not set in environment")
        sys.exit(1)
    
    # Initialize client
    host = "https://clob.polymarket.com"
    chain_id = 137  # Polygon mainnet
    
    mode_prefix = "[DRY RUN] " if dry_run else ("[FORCE] " if force else "")
    print(f"{mode_prefix}Connecting to Polymarket...")
    print(f"  Host: {host}")
    print(f"  Chain ID: {chain_id}")
    print(f"  Signature Type: {signature_type}")
    if funder:
        print(f"  Funder: {funder[:10]}...{funder[-6:]}")
    
    client = ClobClient(
        host,
        key=private_key,
        chain_id=chain_id,
        signature_type=signature_type,
        funder=funder if funder else None,
    )
    
    # Set API credentials
    try:
        creds = client.create_or_derive_api_creds()
        client.set_api_creds(creds)
        print(f"  API Key: {creds.api_key[:12]}...")
    except Exception as e:
        print(f"Error setting API credentials: {e}")
        sys.exit(1)
    
    wallet_address = client.get_address()
    print(f"\nWallet Address: {wallet_address}")

    # Connect Web3 for on-chain checks
    rpc_urls = [
        os.getenv("POLYGON_RPC_URL", ""),
        "https://polygon-mainnet.g.alchemy.com/v2/sPXfpsHtrLgfEO3eZL5KL",
        "https://polygon-bor-rpc.publicnode.com",
        "https://polygon-rpc.com",
    ]
    web3 = None
    account = None
    for rpc_url in rpc_urls:
        if not rpc_url:
            continue
        try:
            w3 = Web3(Web3.HTTPProvider(rpc_url, request_kwargs={"timeout": 10}))
            if w3.is_connected():
                web3 = w3
                account = web3.eth.account.from_key(private_key)
                print(f"  Web3 connected via {rpc_url[:40]}...")
                break
        except Exception:
            continue
    if not web3:
        print("  Warning: Could not connect to any Polygon RPC")

    # Step 0.5: Check & fix on-chain CTF approvals
    print("\n--- Checking on-chain CTF approvals ---")
    if web3:
        for attempt in range(3):
            try:
                approvals = check_and_fix_onchain_approvals(web3, account, wallet_address, dry_run)
                for name, approved in approvals.items():
                    status_str = "OK" if approved else "MISSING"
                    print(f"    CTF -> {name}: {status_str}")
                break
            except Exception as e:
                print(f"  Attempt {attempt+1}/3 failed: {e}")
                if attempt < 2:
                    print(f"  Retrying in 12s...")
                    time.sleep(12)
                else:
                    print(f"  Warning: On-chain approval check failed after 3 attempts")

    # Sync CLOB cache
    print("\n--- Syncing CLOB allowance cache ---")
    try:
        usdc_params = BalanceAllowanceParams(asset_type=AssetType.COLLATERAL)
        client.update_balance_allowance(usdc_params)
        print("  USDC allowance synced")
    except Exception as e:
        print(f"  Warning: USDC allowance sync failed: {e}")

    # Step 1: Cancel all open orders first
    print("\n--- Step 1: Cancelling all open orders ---")
    try:
        result = client.cancel_all()
        print(f"  Cancelled orders: {result}")
    except Exception as e:
        print(f"  Warning: Failed to cancel orders: {e}")
    
    # Step 2: Get all token balances
    print("\n--- Step 2: Fetching token balances ---")
    
    # Use Data API to get positions
    print("  Fetching positions from Data API...")
    positions = get_positions_from_data_api(wallet_address)
    
    if not positions:
        print("\n  No positions to close!")
        return
    
    # Categorize positions
    active_positions = [p for p in positions if not p["is_resolved_winning"] and not p["is_resolved_losing"]]
    winning_positions = [p for p in positions if p["is_resolved_winning"]]
    losing_positions = [p for p in positions if p["is_resolved_losing"]]
    
    print(f"\n  Found {len(positions)} total positions:")
    print(f"    - Active (can sell): {len(active_positions)}")
    print(f"    - Resolved WINNING (need to redeem): {len(winning_positions)}")
    print(f"    - Resolved LOSING (worthless): {len(losing_positions)}")
    
    total_current_value = 0.0
    total_redeemable = 0.0
    
    for i, pos in enumerate(positions, 1):
        status = ""
        if pos["is_resolved_winning"]:
            status = " [REDEEMABLE - WON]"
            total_redeemable += pos["balance"]  # Each share worth $1
        elif pos["is_resolved_losing"]:
            status = " [RESOLVED - LOST]"
        
        print(f"\n    {i}. {pos.get('title', 'Unknown')[:50]}{status}")
        print(f"       Token: {pos['token_id'][:20]}...")
        print(f"       Outcome: {pos.get('outcome', 'unknown')}")
        print(f"       Balance: {pos['balance']:.4f} shares")
        print(f"       Current Price: ${pos.get('cur_price', 0.5):.4f}")
        print(f"       Current Value: ${pos.get('current_value', 0):.2f}")
        total_current_value += pos.get('current_value', 0)
    
    print(f"\n  Total Portfolio Value: ${total_current_value:.2f}")
    if winning_positions:
        print(f"  Total Redeemable (winning positions): ${total_redeemable:.2f}")
    
    # Step 3: Process positions
    print(f"\n--- Step 3: Processing positions ---")
    
    total_sold_value = 0.0
    errors = []
    orders_placed = []
    skipped_resolved = []
    
    # Handle winning positions first (need redemption, not selling)
    if winning_positions:
        print("\n  WINNING POSITIONS (need redemption on Polymarket website):")
        for pos in winning_positions:
            title = pos.get("title", "Unknown")[:40]
            print(f"    - {title}: {pos['balance']:.4f} shares = ${pos['balance']:.2f}")
        print("\n  To redeem winning positions:")
        print("    1. Go to https://polymarket.com/portfolio")
        print("    2. Click on each resolved winning position")
        print("    3. Click 'Redeem' to collect your winnings")
    
    # Handle losing positions
    if losing_positions:
        print("\n  LOSING POSITIONS (worthless, no action needed):")
        for pos in losing_positions:
            title = pos.get("title", "Unknown")[:40]
            print(f"    - {title}: {pos['balance']:.4f} shares (worth $0)")
    
    # Process active positions (can sell)
    if not active_positions:
        print("\n  No active positions to sell.")
    else:
        print(f"\n  {'[DRY RUN] Would sell' if dry_run else 'Selling'} {len(active_positions)} active positions:")
        
        for pos in active_positions:
            token_id = pos["token_id"]
            size = pos["balance"]
            title = pos.get("title", "Unknown")[:40]
            neg_risk = pos.get("neg_risk", False)
            
            # Get current order book to find best bid
            try:
                print(f"\n  [{title}]")

                # Check on-chain balance first
                if web3:
                    onchain_bal = get_onchain_balance(web3, wallet_address, token_id)
                    print(f"    On-chain balance: {onchain_bal:.6f} shares")
                    if onchain_bal < 0.01:
                        print(f"    SKIP: On-chain balance is 0 (Data API stale or false fill)")
                        errors.append(f"Zero on-chain balance for {title}")
                        continue
                    # Use on-chain balance if it differs from Data API
                    if abs(onchain_bal - size) > 0.01:
                        print(f"    WARNING: Data API says {size:.4f}, on-chain says {onchain_bal:.4f}")
                        size = min(onchain_bal, size)  # Be conservative

                # Sync CTF allowance for this specific token before selling
                try:
                    ctf_params = BalanceAllowanceParams(
                        asset_type=AssetType.CONDITIONAL,
                        token_id=token_id,
                    )
                    sync_resp = client.update_balance_allowance(ctf_params)
                    print(f"    CTF CLOB cache synced for {token_id[:20]}...")
                    print(f"    Sync response: {sync_resp}")
                    time.sleep(3)  # Wait for CLOB to propagate allowance
                except Exception as e:
                    print(f"    Warning: CTF CLOB cache sync failed: {e}")

                book = client.get_order_book(token_id)
                # Handle both dict and object response types
                if hasattr(book, 'bids'):
                    bids = book.bids or []
                else:
                    bids = book.get("bids", [])
                
                # Get best bid price/size from order book
                best_bid = 0.0
                best_bid_size = 0.0
                if bids:
                    first_bid = bids[0]
                    if hasattr(first_bid, 'price'):
                        best_bid = float(first_bid.price)
                        best_bid_size = float(getattr(first_bid, "size", 0) or 0)
                    else:
                        best_bid = float(first_bid["price"])
                        best_bid_size = float(first_bid.get("size", 0) or 0)

                # For immediate exits, sell at the actual CLOB best bid.
                # Using Data API fallback can place resting orders that never fill.
                sell_price = best_bid
                price_source = "best_bid"

                if sell_price <= 0:
                    print("    No active bid available, skipping (would likely remain unfilled)")
                    errors.append(f"No active bid for {title}")
                    continue

                # Calculate order value
                order_value = sell_price * size
                
                print(f"    Token: {token_id[:20]}...")
                print(f"    Size: {size:.4f} shares")
                print(f"    Order Book Bid: ${best_bid:.4f}")
                print(f"    Order Book Top Bid Size: {best_bid_size:.4f} shares")
                print(f"    Sell Price: ${sell_price:.4f} ({price_source})")
                print(f"    Order Value: ${order_value:.2f}")
                # Query CLOB for neg_risk status (more reliable than Data API)
                try:
                    neg_risk_clob = client.get_neg_risk(token_id)
                    print(f"    neg_risk from CLOB API: {neg_risk_clob}")
                    neg_risk = neg_risk_clob  # Use CLOB value
                except Exception as e:
                    print(f"    neg_risk from Data API: {neg_risk} (CLOB query failed: {e})")

                # Check minimum order value ($1)
                if order_value < 1.0 and not force:
                    print(f"    Skipping: Order value ${order_value:.2f} below minimum ($1)  [use --force to override]")
                    errors.append(f"Order value too small for {title}")
                    continue

                if dry_run:
                    print(f"    [DRY RUN] Would place SELL order")
                    total_sold_value += order_value
                    continue
                
                # Get tick size for this token
                try:
                    tick_size = client.get_tick_size(token_id)
                except Exception:
                    tick_size = "0.01"  # Default
                print(f"    tick_size: {tick_size}")
                
                # Round size DOWN to 2 decimals (NEVER round up or we exceed balance)
                size = math.floor(size * 100) / 100

                # For neg_risk, ensure sell_price aligns with tick_size
                tick = float(tick_size)
                sell_price = round(round(sell_price / tick) * tick, 4)
                sell_price = max(sell_price, tick)  # At least one tick
                print(f"    Adjusted sell price (tick-aligned): ${sell_price:.4f}")

                # Sell
                try:
                    order_args = OrderArgs(
                        token_id=token_id,
                        price=sell_price,
                        size=size,
                        side=SELL,
                    )
                    create_options = PartialCreateOrderOptions(
                        tick_size=tick_size,
                        neg_risk=neg_risk,
                    )
                    signed_order = client.create_order(order_args, create_options)
                    response = client.post_order(signed_order, OrderType.GTC)
                    order_id = response.get("orderID", response.get("id", "unknown"))
                    print(f"    Order placed: {order_id[:16]}... (neg_risk={neg_risk})")
                    total_sold_value += order_value
                    orders_placed.append({
                        "order_id": order_id,
                        "title": title,
                        "size": size,
                        "price": sell_price,
                    })
                except Exception as e:
                    print(f"    FULL SELL FAILED: {e}")
                    errors.append(f"Error selling {title}: {e}")
                
            except Exception as e:
                print(f"\n  Error selling [{title}]: {e}")
                errors.append(f"Error selling {title}: {e}")
    
    # Summary
    print("\n" + "=" * 50)
    print("SUMMARY")
    print("=" * 50)
    print(f"  Total positions: {len(positions)}")
    print(f"    - Active positions: {len(active_positions)}")
    print(f"    - Winning (redeemable): {len(winning_positions)}")
    print(f"    - Losing (worthless): {len(losing_positions)}")
    
    if winning_positions:
        print(f"\n  Redeemable value: ${total_redeemable:.2f}")
        print("  --> Redeem these on Polymarket website!")
    
    if active_positions:
        label = "estimated executable value" if dry_run else "value listed at bid"
        print(f"\n  Active positions {label}: ${total_sold_value:.2f}")
    
    if orders_placed:
        print(f"\n  Orders placed: {len(orders_placed)}")
        for order in orders_placed:
            print(f"    - {order['title']}: {order['size']:.2f} @ ${order['price']:.4f}")
    
    if errors:
        print(f"\n  Errors/Warnings: {len(errors)}")
        for err in errors:
            print(f"    - {err}")
    
    if dry_run:
        print("\n[DRY RUN] No orders were placed. Run without --dry-run to execute.")
    else:
        if orders_placed:
            print("\nSell orders placed at current best bid. Fills are not guaranteed.")
            print("Check your open orders on Polymarket to confirm fills.")
        if winning_positions:
            print("\nDon't forget to redeem your winning positions on Polymarket!")


if __name__ == "__main__":
    main()
