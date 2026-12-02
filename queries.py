"""GraphQL documents for the Polymarket trade feed.

All three cubes live under EVM(network: matic): Polymarket settles on Polygon.
Field names are checked against the live schema of streaming.bitquery.io.
"""

POLYMARKET = 'Prediction: {Marketplace: {ProtocolName: {is: "polymarket"}}}'

# Transaction.To and Log.SmartContract are needed to tell the taker's row
# apart from the resting orders it filled. See is_taker() in feed.py.
TRADE_FIELDS = """
      Block { Time Number }
      Transaction { Hash To }
      Log { Index SmartContract }
      Trade {
        OutcomeTrade {
          Buyer Seller IsOutcomeBuy
          Amount CollateralAmount CollateralAmountInUSD
          Price Fee { AmountInUSD }
        }
        Prediction {
          ConditionId
          Question { Title }
          Outcome { Label }
        }
      }
"""

MANAGEMENT_FIELDS = """
      Block { Time Number }
      Transaction { Hash }
      Management {
        EventType
        Prediction {
          Condition { Id }
          Question { Title }
          Outcome { Label }
        }
      }
"""

SETTLEMENT_FIELDS = """
      Block { Time Number }
      Transaction { Hash }
      Log { Index }
      Settlement {
        EventType
        Holder
        Amounts { CollateralAmountInUSD }
        Prediction {
          ConditionId
          Question { Title }
          Outcome { Label }
        }
      }
"""

# Bitquery bills each cube in a subscription as its own stream, so the full
# feed is three streams. Pass payouts=False to stay inside the free trial's
# limit of two simultaneous streams.
def feed_subscription(payouts: bool = True) -> str:
    cubes = f"""
    PredictionTrades(
      where: {{TransactionStatus: {{Success: true}}, Trade: {{{POLYMARKET}}}}}
    ) {{{TRADE_FIELDS}    }}
    PredictionManagements(
      where: {{Management: {{EventType: {{is: "Resolved"}}, {POLYMARKET}}}}}
    ) {{{MANAGEMENT_FIELDS}    }}"""
    if payouts:
        # Redeeming a losing token pays $0. Dropping those rows on the server
        # saves bandwidth, which streams are billed for.
        cubes += f"""
    PredictionSettlements(
      where: {{Settlement: {{EventType: {{is: "Redemption"}},
               Amounts: {{CollateralAmount: {{gt: "0"}}}}, {POLYMARKET}}}}}
    ) {{{SETTLEMENT_FIELDS}    }}"""
    return f"subscription PolymarketFeed {{\n  EVM(network: matic) {{{cubes}\n  }}\n}}\n"


# HTTP query that fills the gap after a reconnect: every Polymarket fill from
# a block number onward. Each page is ordered by block, then by log index.
BACKFILL_QUERY = f"""
query Backfill($since: String!, $limit: Int!) {{
  EVM(network: matic) {{
    PredictionTrades(
      limit: {{count: $limit}}
      orderBy: [{{ascending: Block_Number}}, {{ascending: Log_Index}}]
      where: {{
        TransactionStatus: {{Success: true}}
        Trade: {{{POLYMARKET}}}
        Block: {{Number: {{ge: $since}}}}
      }}
    ) {{{TRADE_FIELDS}    }}
  }}
}}
"""
