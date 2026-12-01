"""Small builders for events used across tests."""

from crypto_binaries.core.events import BookEvent, MarketMeta, PriceTick, Resolution, Trade

S = 1_000_000_000


def meta(
    slug="btc-updown-5m-1000",
    series="btc-5m",
    asset="BTC",
    up="UP",
    down="DOWN",
    start_ns=1000 * S,
    end_ns=1300 * S,
    ts=0,
    fee_rate=0.05,
    rule="point",
):
    return MarketMeta(
        slug=slug, series=series, asset=asset, duration_s=300, condition_id="0x" + slug,
        up_token=up, down_token=down, start_ns=start_ns, end_ns=end_ns, tick_size=0.01, min_size=5,
        fee_rate=fee_rate, fee_exponent=1.0, fee_taker_only=True, fee_rebate_rate=0.2,
        twap_enabled=True, twap_lookback_s=60, resolution_source="chainlink", settle_rule=rule,
        ts_recv_ns=ts,
    )


def book(token, side, price, size, ts, action="delta"):
    return BookEvent(market="m", asset_id=token, ts_exch_ns=ts, ts_recv_ns=ts, action=action,
                     side=side, price=price, size=size)


def clear(token, ts):
    return BookEvent(market="m", asset_id=token, ts_exch_ns=ts, ts_recv_ns=ts, action="clear",
                     side="", price=float("nan"), size=0.0)


def trade(token, price, size, ts, venue="polymarket", kind="binary"):
    return Trade(venue=venue, kind=kind, asset=token, ts_exch_ns=ts, ts_recv_ns=ts, price=price,
                 size=size, side="")


def tick(asset, price, ts, venue="chainlink"):
    kind = "oracle" if venue == "chainlink" else "perp"
    return PriceTick(venue=venue, kind=kind, asset=asset, ts_exch_ns=ts, ts_recv_ns=ts, price=price)


def resolution(slug, up_won, ts):
    return Resolution(slug=slug, condition_id="0x" + slug, end_ns=0,
                      up_price=1.0 if up_won else 0.0, down_price=0.0 if up_won else 1.0, ts_recv_ns=ts)


def items(*events):
    """Wrap events as replay items in the order given (priority 0)."""
    return [(ev.ts_recv_ns, 0, ev) for ev in events]
