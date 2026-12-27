"""
ThetaTracker Pro — ThetaData bridge service.

WHY THIS EXISTS. The journal's backend is Node. ThetaData ships a Python library and no Node
SDK, and their gRPC endpoint would otherwise have to be hand-rolled from protobuf. So this is
a small Python service that speaks ThetaData on one side and plain JSON on the other. The Node
backend calls it over Railway's private network.

It deliberately does NOT run Theta Terminal. Their Python library connects straight to a hosted
endpoint (mdds-*.thetadata.us:443 over TLS), so there is no Java, no self-updating JAR, and no
local process to babysit through a redeploy.

Environment variables (Railway, never in code):
    THETADATA_API_KEY        from the ThetaData user portal
    SERVICE_SHARED_SECRET    any long random string; the Node backend sends it as X-TTP-Key
    ALLOW_UNAUTHENTICATED    optional, "1" to disable the shared-secret check (local only)
    THETADATA_FEED           optional, "market_value" (default) or "realtime". See FEED below.
"""

import datetime
import logging
import os
import threading
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import JSONResponse

log = logging.getLogger("thetadata-bridge")
logging.basicConfig(level=logging.INFO)

PACIFIC = ZoneInfo("America/Los_Angeles")
API_KEY = os.getenv("THETADATA_API_KEY", "").strip()
SHARED_SECRET = os.getenv("SERVICE_SHARED_SECRET", "").strip()
ALLOW_OPEN = os.getenv("ALLOW_UNAUTHENTICATED", "").strip() in ("1", "true", "True")

# ── FEED: Market Value vs real-time ──────────────────────────────────────────
# Market Value is NOT an account setting and NOT a different API key. ThetaData support
# (Anthony, Sep 21 2026) confirmed that it is separate endpoints plus a request parameter,
# and must be asked for explicitly on every call:
#   index spot     index_snapshot_market_value   -> market_price   (not index_snapshot_price)
#   greeks / IV    same call, use_market_value=True (the library default is False)
#   bid / ask      option_snapshot_market_value  -> market_bid/ask (not option_snapshot_quote)
#   expirations    reference data, no Market Value variant exists
# Real-time NBBO shown to subscribers is OPRA redistribution ($1,500/mo + $1.25/user). Market
# Value is what our pricing assumes, so it is the DEFAULT, and realtime has to be chosen
# deliberately. Greeks responses do not echo use_market_value back, so the only record of
# which feed produced a number is the "feed" field this service stamps on every response.
FEED = os.getenv("THETADATA_FEED", "market_value").strip().lower().replace("-", "_")
if FEED not in ("market_value", "realtime"):
    raise RuntimeError("THETADATA_FEED must be 'market_value' or 'realtime', got %r" % FEED)
USE_MV = FEED == "market_value"

app = FastAPI(title="ThetaData bridge", docs_url=None, redoc_url=None, openapi_url=None)


# ── client ───────────────────────────────────────────────────────────────────
# Authenticating costs a round trip, so the client is built once and reused. The library is
# synchronous, so every endpoint below is a plain `def` — FastAPI then runs it in a worker
# thread instead of blocking the event loop, which an `async def` around blocking gRPC would.
_client = None
_client_lock = threading.Lock()


_relogins = {"count": 0, "last": None, "lastError": None}
RELOGIN_COOLDOWN_S = 20


def _raw_client():
    global _client
    if _client is not None:
        return _client
    with _client_lock:
        if _client is not None:
            return _client
        if not API_KEY:
            raise HTTPException(503, "THETADATA_API_KEY is not set on this service.")
        try:
            from thetadata import ThetaClient
        except Exception as e:                      # pragma: no cover
            # thetadata 1.0.10 imports dotenv without declaring python-dotenv as a dependency,
            # so a clean install fails here. requirements.txt pins it explicitly.
            raise HTTPException(503, "thetadata import failed: %s" % e)
        try:
            _client = ThetaClient(api_key=API_KEY, dataframe_type="pandas")
        except Exception as e:
            raise HTTPException(502, "ThetaData authentication failed: %s" % e)
        log.info("ThetaData client authenticated (feed=%s)", FEED)
    return _client


def _is_session_error(e) -> bool:
    """ThetaData allows one live session per account. When another login takes it (a Theta Terminal
    on a desktop, a second copy of this service during a redeploy, ThetaData's own reset), every call
    on the old client fails with UNAUTHENTICATED / 'Invalid session ID' for good (29 Nov 2026)."""
    s = str(e)
    return "UNAUTHENTICATED" in s or "Invalid session" in s


def _relogin(stale):
    """Drop the dead client and log in again, once per failure. A client another thread has already
    replaced is left alone, and re-logins are spaced RELOGIN_COOLDOWN_S apart so two services sharing
    the account cannot knock each other off in a loop."""
    global _client
    with _client_lock:
        if _client is not stale:
            return
        now = datetime.datetime.now(PACIFIC)
        last = _relogins["last"]
        if last is not None and (now - last).total_seconds() < RELOGIN_COOLDOWN_S:
            raise HTTPException(503, "ThetaData session was taken by another login; retrying shortly.")
        _client = None
        _relogins["count"] += 1
        _relogins["last"] = now
    log.warning("ThetaData session ended; logging in again (re-login #%d)", _relogins["count"])


class _Reconnecting:
    """Stands in for the ThetaClient. Each method call runs on the current client; if ThetaData says
    the session is no longer valid, the client is rebuilt and the call is made once more."""

    def __getattr__(self, name):
        attr = getattr(_raw_client(), name)
        if not callable(attr):
            return attr

        def call(*a, **k):
            c = _raw_client()
            try:
                return getattr(c, name)(*a, **k)
            except HTTPException:
                raise
            except Exception as e:
                if not _is_session_error(e):
                    raise
                _relogins["lastError"] = str(e)[:300]
                _relogin(c)
                return getattr(_raw_client(), name)(*a, **k)

        call.__name__ = name
        return call


_proxy = _Reconnecting()


def client():
    return _proxy


def require_key(x_ttp_key: Optional[str]):
    if ALLOW_OPEN:
        return
    if not SHARED_SECRET:
        raise HTTPException(503, "SERVICE_SHARED_SECRET is not set on this service.")
    if not x_ttp_key or x_ttp_key != SHARED_SECRET:
        raise HTTPException(401, "Bad or missing X-TTP-Key.")


# ── frame helpers, carried over from the capture script ──────────────────────
# These were arrived at against live data and each one exists because a naive version was wrong.

# A column named bid_size is not the bid. Substring matching alone reported sizes as prices.
COL_NOISE = ("size", "exchange", "condition", "count", "sequence", "flag", "time", "ms_of_day")
PRICE_NAMES = ("market_price", "price", "last", "value", "close", "mid", "spot", "index_price")
SYMBOL_NAMES = ("symbol", "root", "sym", "ticker", "underlying")
TIME_NAMES = ("timestamp", "time", "datetime", "quote_time")


def rows_of(df) -> List[Dict[str, Any]]:
    try:
        return df.to_dict("records")
    except Exception:
        try:
            return list(df.iter_rows(named=True))
        except Exception:
            return []


def col(d: Dict[str, Any], *names):
    """Exact column name wins; a substring match is accepted only when the name carries no
    size/exchange/condition noise."""
    low = {str(k).lower(): k for k in d}
    for n in names:
        if n in low:
            return d[low[n]]
    for n in names:
        for kl, k in low.items():
            if n in kl and not any(bad in kl for bad in COL_NOISE):
                return d[k]
    return None


def to_pacific(v):
    try:
        ts = v.tz_convert(PACIFIC) if hasattr(v, "tz_convert") else v.astimezone(PACIFIC)
        return ts.isoformat()
    except Exception:
        return None


def jsonable(v):
    """gRPC frames carry numpy scalars and pandas timestamps; neither serialises directly."""
    if v is None:
        return None
    if isinstance(v, (bool, int, float, str)):
        return v
    for attr in ("item", "isoformat"):
        if hasattr(v, attr):
            try:
                return getattr(v, attr)()
            except Exception:
                pass
    return str(v)


def chain_scale(rows: List[Dict[str, Any]], spot: Optional[float]) -> float:
    """Strikes arrive either plainly (766) or in thousandths (766000). Infer from the data."""
    vals = []
    for d in rows:
        try:
            vals.append(float(col(d, "strike")))
        except (TypeError, ValueError):
            pass
    if not vals or not spot:
        return 1.0
    mid = sorted(vals)[len(vals) // 2]
    return 1000.0 if abs(mid / 1000.0 - spot) < abs(mid - spot) else 1.0


RIGHT_WORDS = {"P": ("p", "put"), "C": ("c", "call")}


def right_matches(raw, want: str) -> bool:
    s = str(raw).strip().lower()
    return s in RIGHT_WORDS[want]


def with_root_fallback(fn, symbol: str, **kw):
    """SPX monthlies (third Friday) sit under root SPX; every other SPX expiration sits under
    SPXW. Verified live: SPX 2026-10-09 returns no data while SPX 2026-09-18 and 2026-11-20 do.
    Try the plain root, then the weekly one, and report which answered."""
    last = None
    for root in (symbol, symbol + "W"):
        try:
            df = fn(symbol=root, **kw)
            rows = rows_of(df)
            if rows:
                return rows, root, None
        except Exception as e:
            last = e
    return [], None, last


# ── routes ───────────────────────────────────────────────────────────────────
@app.get("/health")
def health(x_ttp_key: Optional[str] = Header(None, alias="X-TTP-Key")):
    """Is the service able to reach ThetaData, and what is this account entitled to?
    The indices entitlement is the CGIF answer and comes straight from the auth response."""
    require_key(x_ttp_key)
    out = {
        "ok": True,
        "apiKeySet": bool(API_KEY),
        "sharedSecretSet": bool(SHARED_SECRET),
        "checkedAt": datetime.datetime.now(PACIFIC).isoformat(),
        "feed": FEED,
        "relogins": {"count": _relogins["count"],
                     "last": _relogins["last"].isoformat() if _relogins["last"] else None,
                     "lastError": _relogins["lastError"]},
    }
    try:
        c = client()
        out["subscriptions"] = {
            "indices": getattr(c, "index_subscription", None),
            "options": getattr(c, "options_subscription", None),
            "stocks": getattr(c, "stock_subscription", None),
        }
        out["authenticated"] = True
        if not out["subscriptions"]["indices"]:
            out["ok"] = False
            out["note"] = "No indices entitlement — SPX/XSP index values will not be available."
    except HTTPException as e:
        out["ok"] = False
        out["authenticated"] = False
        out["note"] = e.detail
    return out


@app.get("/spot")
def spot(symbols: str = Query("SPX,XSP"),
         x_ttp_key: Optional[str] = Header(None, alias="X-TTP-Key")):
    """Live index spot. The `dataTimestamp` is the market's own print time, NOT when this was
    called — measured 51 minutes apart after the close. Anything comparing against a broker
    screen must use dataTimestamp, or it is comparing two different moments."""
    require_key(x_ttp_key)
    wanted = [s.strip().upper() for s in symbols.split(",") if s.strip()]
    if not wanted:
        raise HTTPException(400, "No symbols given.")
    called = datetime.datetime.now(PACIFIC)
    try:
        c = client()

        def snapshot(syms):
            return c.index_snapshot_market_value(syms) if USE_MV else c.index_snapshot_price(syms)
        try:
            snap = snapshot(wanted)
        except Exception as first:
            # One index the plan does not carry (NDX needs a Pro index subscription, ThetaData Oct 2026) must
            # not take the others down with it: ask again one symbol at a time and keep whatever answers.
            if len(wanted) < 2:
                raise
            got = []
            for one in wanted:
                try:
                    got.extend(rows_of(snapshot([one])))
                except Exception:
                    pass
            if not got:
                raise first
            snap = got
    except HTTPException:
        # Our own errors carry the right status and the right explanation already. Without this
        # re-raise, the broad handler below relabels a missing API key (503, our configuration)
        # as an upstream failure (502, ThetaData's fault) — and sends you debugging the wrong end.
        raise
    except Exception as e:
        raise HTTPException(502, "%s failed: %s" % (
            "index_snapshot_market_value" if USE_MV else "index_snapshot_price", e))

    prices, stamps = {}, {}
    for d in (snap if isinstance(snap, list) else rows_of(snap)):
        sym = col(d, *SYMBOL_NAMES)
        if sym is None or str(sym).upper() not in wanted:
            continue
        sym = str(sym).upper()
        px = col(d, *PRICE_NAMES)
        if isinstance(px, (int, float)):
            prices[sym] = float(px)
        t = col(d, *TIME_NAMES)
        if t is not None:
            stamps[sym] = to_pacific(t)

    newest = max([s for s in stamps.values() if s], default=None)
    lag = None
    if newest:
        try:
            lag = (called - datetime.datetime.fromisoformat(newest)).total_seconds()
        except Exception:
            lag = None

    out = {"ok": bool(prices), "feed": FEED, "prices": prices, "timestamps": stamps,
           "dataTimestamp": newest, "calledAt": called.isoformat(), "feedLagSeconds": lag}
    # XSP is SPX/10, separately calculated. Each feed disagrees with itself by ~0.02 XSP points,
    # which is the noise floor of independent index calculation — report it, don't hide it.
    # On Market Value each index also carries its own random $0.01-0.05 offset, so expect this
    # to sit higher (up to ~0.05) than the ~0.002 seen on the real-time feed on day 1.
    if "SPX" in prices and "XSP" in prices:
        out["xspVsSpxOver10"] = round(abs(prices["XSP"] - prices["SPX"] / 10.0), 4)
    if not prices:
        raise HTTPException(502, "No prices parsed from the snapshot.")
    return out


@app.get("/greeks")
def greeks(symbol: str,
           expiration: str,
           strike: float,
           right: str = Query("P", pattern="^[PCpc]$"),
           x_ttp_key: Optional[str] = Header(None, alias="X-TTP-Key")):
    """Greeks for ONE contract. Pulls the whole chain and matches locally, because ThetaData's
    strike and right wire formats are undocumented and the nearest LISTED strike is often not
    the one asked for — XSP Nov 20 runs 5-point increments, so 766 and 804 do not exist there."""
    require_key(x_ttp_key)
    right = right.upper()
    sym = symbol.strip().upper()

    sp = None
    try:
        s = spot(symbols=sym if sym in ("SPX", "XSP") else "SPX", x_ttp_key=x_ttp_key)
        sp = s["prices"].get(sym) or (s["prices"].get("SPX", 0) / 10.0 if sym == "XSP" else None)
    except Exception:
        pass

    rows, root, err = with_root_fallback(
        client().option_snapshot_greeks_first_order, sym,
        expiration=expiration, strike="*", right="both", use_market_value=USE_MV)
    if not rows:
        raise HTTPException(502, "No chain for %s %s: %s" % (sym, expiration, err))

    scale = chain_scale(rows, sp)
    best, best_k, best_gap = None, None, None
    for d in rows:
        s_raw, r_raw = col(d, "strike"), col(d, "right")
        if s_raw is None or (r_raw is not None and not right_matches(r_raw, right)):
            continue
        try:
            k = float(s_raw) / scale
        except (TypeError, ValueError):
            continue
        gap = abs(k - strike)
        if best_gap is None or gap < best_gap:
            best, best_k, best_gap = d, k, gap
    if best is None:
        raise HTTPException(404, "No %s contract found on %s %s." % (right, sym, expiration))

    iv = col(best, "implied_vol", "implied_volatility", "implied", "iv")
    return {
        "ok": True, "feed": FEED, "symbol": sym, "rootUsed": root, "expiration": expiration,
        "right": right, "strikeRequested": strike, "strikeUsed": best_k,
        "strikeSnapped": abs(best_k - strike) > 0.001,
        "underlyingSpot": sp,
        "delta": jsonable(col(best, "delta")),
        "theta": jsonable(col(best, "theta")),
        "vega": jsonable(col(best, "vega")),
        "gamma": jsonable(col(best, "gamma")),
        # ThetaData returns IV as a fraction (0.1448); brokers display a percent (14.48%).
        "impliedVolFraction": jsonable(iv),
        "impliedVolPercent": (float(iv) * 100) if isinstance(iv, (int, float)) and iv < 5 else jsonable(iv),
        "dataTimestamp": to_pacific(col(best, *TIME_NAMES)),
    }


def chain_quote_stamp(rows):
    """The newest data timestamp found in a list of snapshot rows, as a Pacific ISO string, or None.
    Build -cc: the journal shows this next to the time it asked, so a feed that is running behind is visible
    instead of guessed. Rows without a readable timestamp are ignored; no timestamp at all gives None."""
    stamps = []
    for d in rows or []:
        try:
            v = col(d, *TIME_NAMES)
        except Exception:
            v = None
        if v is not None:
            stamps.append(v)
    if not stamps:
        return None
    try:
        return to_pacific(max(stamps))
    except Exception:
        for v in stamps:
            out = to_pacific(v)
            if out:
                return out
        return None


@app.get("/chain")
def chain(symbol: str,
          expiration: str,
          quotes: bool = Query(False),
          x_ttp_key: Optional[str] = Header(None, alias="X-TTP-Key")):
    """A whole expiration in one response — every strike, both rights, greeks attached, and
    optionally bid/ask. This is what makes the Roll Choices Engine feasible: it walks a
    strike-by-expiration grid, and one request per expiration is cheap where one per strike
    would not be. Measured live: 1,166 rows for SPX 2026-09-18 in a single call."""
    require_key(x_ttp_key)
    sym = symbol.strip().upper()

    g_rows, root, err = with_root_fallback(
        client().option_snapshot_greeks_first_order, sym,
        expiration=expiration, strike="*", right="both", use_market_value=USE_MV)
    if not g_rows:
        raise HTTPException(502, "No chain for %s %s: %s" % (sym, expiration, err))

    # Strikes arrive plainly (766) or in thousandths (766000), undocumented either way.
    # /greeks has always inferred this from the data; /chain did not, and returned whatever
    # the feed sent. A consumer walking a strike grid would then match nothing and see an
    # empty chain rather than an error. Same inference, same helper, one source of truth.
    sp = None
    try:
        sq = spot(symbols=sym if sym in ("SPX", "XSP") else "SPX", x_ttp_key=x_ttp_key)
        sp = sq["prices"].get(sym) or (
            sq["prices"].get("SPX", 0) / 10.0 if sym == "XSP" else None)
    except Exception:
        pass
    scale = chain_scale(g_rows, sp)

    q_index = {}
    if quotes:
        q_rows, _, _ = with_root_fallback(
            client().option_snapshot_market_value if USE_MV else client().option_snapshot_quote, sym,
            expiration=expiration, strike="*", right="both")
        for d in q_rows:
            k, r = col(d, "strike"), col(d, "right")
            if k is not None:
                q_index[(str(k), str(r).upper()[:1])] = d

    out = []
    for d in g_rows:
        k, r = col(d, "strike"), col(d, "right")
        iv = col(d, "implied_vol", "implied_volatility", "implied", "iv")
        try:
            k_scaled = float(k) / scale if k is not None else None
        except (TypeError, ValueError):
            k_scaled = None
        row = {
            "strike": jsonable(k_scaled),
            "right": (str(r).upper()[:1] if r is not None else None),
            "delta": jsonable(col(d, "delta")),
            "theta": jsonable(col(d, "theta")),
            "vega": jsonable(col(d, "vega")),
            "gamma": jsonable(col(d, "gamma")),
            "impliedVolFraction": jsonable(iv),
        }
        if quotes:
            q = q_index.get((str(k), (str(r).upper()[:1] if r is not None else None)))
            if q:
                bid = jsonable(col(q, "market_bid", "bid"))
                ask = jsonable(col(q, "market_ask", "ask"))
                # CROSSED-QUOTE GUARD. Market Value nudges one side by a tick, and on a market only
                # a tick wide that can push the bid past the ask (Sep 22 capture: XSP 777P 0DTE,
                # bid 1.05 / ask 1.04). The mid is still right; the pair is not. A bid above the
                # ask is never a real market, so show both as the mid and say so.
                if isinstance(bid, (int, float)) and isinstance(ask, (int, float)) and bid > ask:
                    mid = round((bid + ask) / 2.0, 4)
                    row["quoteUncrossed"] = {"bid": bid, "ask": ask}
                    bid = ask = mid
                row["bid"] = bid
                row["ask"] = ask
        out.append(row)

    # Build -cc: when the data was stamped by the feed, and when this service answered. The journal
    # shows both, so "is this live?" can be read off the screen. None when the feed gave no timestamp.
    quote_ts = chain_quote_stamp(list(q_index.values()) if quotes else g_rows)
    return {"ok": True, "feed": FEED, "symbol": sym, "rootUsed": root, "expiration": expiration,
            "count": len(out), "withQuotes": quotes, "strikeScale": scale,
            "spotUsedForScale": sp, "quoteTimestamp": quote_ts,
            "fetchedAt": datetime.datetime.now(PACIFIC).isoformat(),
            "contracts": out}


def norm_expiration(raw):
    """Expirations come back as a date, as 20260918, or as '2026-09-18' depending on the
    call. Normalise to an ISO date string, or None if it is none of those."""
    if raw is None:
        return None
    if isinstance(raw, datetime.datetime):
        return raw.date().isoformat()
    if isinstance(raw, datetime.date):
        return raw.isoformat()
    t = str(raw).strip()
    if not t:
        return None
    digits = t.replace("-", "").replace("/", "")
    if len(digits) == 8 and digits.isdigit():
        try:
            return datetime.date(int(digits[0:4]), int(digits[4:6]), int(digits[6:8])).isoformat()
        except ValueError:
            return None
    try:
        return datetime.date.fromisoformat(t[:10]).isoformat()
    except ValueError:
        return None


@app.get("/expirations")
def expirations(symbol: str,
                withinDays: int = Query(120),
                x_ttp_key: Optional[str] = Header(None, alias="X-TTP-Key")):
    """Which expirations actually exist for this underlying, and how many days out each is.

    The Roll Choices Engine walks a strike-by-expiration surface out to a duration ceiling.
    Without this it would have to guess dates and pay for every miss against a metered feed.

    BOTH ROOTS are queried and unioned: SPX monthlies (third Friday) sit under SPX and every
    other SPX expiration sits under SPXW, so querying one root alone returns a partial
    calendar that looks complete."""
    require_key(x_ttp_key)
    sym = symbol.strip().upper()
    today = datetime.datetime.now(PACIFIC).date()

    found = {}
    errs = []
    for root in (sym, sym + "W"):
        try:
            rows = rows_of(client().option_list_expirations(root))
        except Exception as e:
            errs.append("%s: %s" % (root, e))
            continue
        for d in rows:
            iso = norm_expiration(col(d, "expiration", "expiry", "date", "exp"))
            if not iso:
                continue
            found.setdefault(iso, set()).add(root)

    if not found:
        raise HTTPException(502, "No expirations for %s (%s)" % (sym, "; ".join(errs) or "no rows"))

    out = []
    for iso in sorted(found):
        dte = (datetime.date.fromisoformat(iso) - today).days
        if dte < 0 or dte > withinDays:
            continue
        out.append({"expiration": iso, "dte": dte, "roots": sorted(found[iso])})

    return {"ok": True, "symbol": sym, "asOf": today.isoformat(),
            "withinDays": withinDays, "count": len(out), "expirations": out}


# ── HISTORY: index OHLC bars for the charts (build -bi) ──────────────────────────────────────
# Index candles for SPX, XSP, VIX, NDX and RUT, replacing Yahoo's ~15-minute-delayed bars on those
# charts. Historical bars come from index_history_ohlc / index_history_eod. ThetaData states there
# is no Market Value history: bars are always calculated from real data (Sep 21 2026), so what keeps
# this inside the licence was AGE: data more than 15 minutes old carries no exchange fee (Bob,
# Sep 21 — Master Brief), so the newest 15 minutes of bars were held back and the journal drew the
# present from the Market Value snapshot (/spot) instead. 9 Oct 2026: Mark Friend (ThetaData, Chief
# Growth Officer) confirmed in writing that more recent bars may be shown with no additional fee from
# ThetaData or the exchanges, and that showing candles built from this history to signed-in
# subscribers, unpaid beta testers included, is within Exhibit A. So the hold-back now defaults to 0:
# only COMPLETED bars are returned (a bar still forming is never returned; the journal's live price
# covers the present). HISTORY_DELAY_MINUTES can put a delay back without a code change.
#
# The pure functions between the markers are exercised by test_bridge_history.py without any
# network: they take plain row dicts, so the frame's real column names are the only unknown, and
# every accessor below tries the likely spellings.
# --- history begin ---
import re
def _history_delay():
    """Minutes of bars to hold back. Default 0 (see the note above); a non-number or a negative falls back to 0."""
    try:
        return max(0, int(str(os.getenv("HISTORY_DELAY_MINUTES", "") or "0").strip()))
    except (TypeError, ValueError):
        return 0
HISTORY_DELAY_MIN = _history_delay()
NY = ZoneInfo("America/New_York")
# 26 Dec 2026 (Bob: day traders need live short time frames): 1m, 15m and 30m added. The journal builds 2m and 3m
# from 1m and 4h from 1h. ThetaData's index_history_ohlc takes these interval names as they are.
HIST_TF = {"1m": {"interval": "1m", "step": 60, "lookback_days": 8, "sessions": 5},
           "5m": {"interval": "5m", "step": 300, "lookback_days": 8, "sessions": 5},
           "15m": {"interval": "15m", "step": 900, "lookback_days": 36, "sessions": 22},
           "30m": {"interval": "30m", "step": 1800, "lookback_days": 70, "sessions": 44},
           "1h": {"interval": "1h", "step": 3600, "lookback_days": 36, "sessions": 22},
           "d":  {"interval": None, "step": 86400, "lookback_days": 770, "sessions": None}}
OHLC_FIELDS = ("open", "high", "low", "close")

# ThetaData refuses a history request whose date range is too long: index_history_eod answers
# "Too many days between start and end date; max 365 days allowed" (seen 6 Oct 2026). Rather than
# guess each method's limit, learn it from the refusal, then fetch the range in pieces.
_hist_max_days = {}
HIST_MAX_CALLS = 40


def hist_no_data(e):
    """True when ThetaData's error only says the range holds no bars (a weekend, a holiday, today before the open).
    That is an empty answer, not a failure. 27 Dec 2026: the daily branch asked for TODAY's 5m bars on a Saturday,
    ThetaData answered "No data found for: index_history_ohlc(SPX,2026-12-26,...)" and the whole daily history failed."""
    return "no data found" in str(e).lower()


def hist_or_empty(call, *args):
    """call(*args), or [] when ThetaData says there is no data in that range. Any other error is raised as it is."""
    try:
        return call(*args)
    except Exception as e:
        if hist_no_data(e):
            return []
        raise


def hist_chunked(name, call, start, end):
    """call(start, end) -> rows. Fetches [start, end]; if ThetaData refuses the range as too long, learns
    the limit it names, and fetches the range in pieces a little under that limit. Later calls for the same
    method go straight to pieces. Any other error is raised as it is."""
    limit = _hist_max_days.get(name)
    span = (end - start).days + 1
    if not limit or span <= limit:
        try:
            return call(start, end)
        except Exception as e:
            if hist_no_data(e):
                return []
            m = re.search(r"max\s+(\d+)\s+days", str(e), re.I)
            if not m:
                raise
            limit = max(1, int(m.group(1)) - 5)       # a little under, in case ThetaData counts both ends
            _hist_max_days[name] = limit
    if span / float(limit) > HIST_MAX_CALLS:
        raise ValueError("%s allows %d days per request; %d days would need more than %d requests" % (name, limit, span, HIST_MAX_CALLS))
    rows, s = [], start
    while s <= end:
        t = min(end, s + datetime.timedelta(days=limit - 1))
        rows.extend(hist_or_empty(call, s, t))
        s = t + datetime.timedelta(days=1)
    return rows


def hist_epoch(v):
    """A bar's timestamp as epoch seconds. ThetaData stamps in Eastern time; a naive timestamp is
    taken as Eastern. Returns None for anything unparseable rather than guessing."""
    try:
        import pandas as pd
        ts = pd.Timestamp(v)
        if ts is pd.NaT or pd.isna(ts):
            return None
        if ts.tzinfo is None:
            ts = ts.tz_localize(NY)
        return int(ts.timestamp())
    except Exception:
        return None


def hist_date(v):
    """The calendar date (Eastern) of a daily row's date/timestamp, from a Timestamp, an ISO string
    or an integer like 20261002."""
    try:
        if isinstance(v, (int, float)) and not isinstance(v, bool) and 19000101 <= int(v) <= 21001231:
            s = str(int(v))
            return datetime.date(int(s[:4]), int(s[4:6]), int(s[6:8]))
        import pandas as pd
        ts = pd.Timestamp(v)
        if pd.isna(ts):
            return None
        if ts.tzinfo is not None:
            ts = ts.tz_convert(NY)
        return ts.date()
    except Exception:
        return None


def hist_ohlc(d):
    """open/high/low/close from a row, or None unless all four are positive numbers."""
    out = []
    for name in OHLC_FIELDS:
        v = d.get(name)
        if v is None:
            for k in d:
                if str(k).lower() == name:
                    v = d[k]
                    break
        try:
            f = float(v)
        except (TypeError, ValueError):
            return None
        if not (f > 0) or f != f:
            return None
        out.append(f)
    return out


def hist_row_time(d):
    for k in ("timestamp", "datetime", "time", "bar_time", "created"):
        for kk in d:
            if str(kk).lower() == k:
                t = hist_epoch(d[kk])
                if t is not None:
                    return t
    return None


def hist_session_open(day):
    """Epoch of 9:30 Eastern on `day` — the time Yahoo (and so the journal) stamps a daily bar with."""
    return int(datetime.datetime(day.year, day.month, day.day, 9, 30, tzinfo=NY).timestamp())


def hist_intraday(rows, step, now_epoch, delay_min, sessions=None):
    """Completed bars only: a bar is kept when its END (start + step) is at least delay_min minutes
    old. Sorted, de-duplicated, optionally limited to the newest `sessions` trading days."""
    cutoff = now_epoch - delay_min * 60
    seen, bars = set(), []
    for d in rows:
        t = hist_row_time(d)
        o = hist_ohlc(d)
        if t is None or o is None or t in seen or t + step > cutoff:
            continue
        seen.add(t)
        bars.append({"time": t, "open": o[0], "high": o[1], "low": o[2], "close": o[3]})
    bars.sort(key=lambda b: b["time"])
    if sessions:
        days = sorted({datetime.datetime.fromtimestamp(b["time"], NY).date() for b in bars})
        keep = set(days[-sessions:])
        bars = [b for b in bars if datetime.datetime.fromtimestamp(b["time"], NY).date() in keep]
    return bars


def hist_daily(eod_rows, today_bars, now_epoch):
    """Daily bars from end-of-day rows, each stamped 9:30 Eastern of its date. Today's end-of-day row
    (which would be a full day's calculated values) is never used; today's candle is built from the
    completed intraday bars that are old enough, so it is only as current as they are."""
    today = datetime.datetime.fromtimestamp(now_epoch, NY).date()
    seen, bars = set(), []
    for d in eod_rows:
        day = None
        for k in ("date", "created", "timestamp", "datetime", "last_trade", "time"):   # `created` is the trading date (ThetaData, Oct 2026): rows are generated 17:15 Eastern
            for kk in d:
                if str(kk).lower() == k:
                    day = hist_date(d[kk])
                    if day:
                        break
            if day:
                break
        o = hist_ohlc(d)
        if day is None or o is None or day >= today or day in seen:
            continue
        seen.add(day)
        bars.append({"time": hist_session_open(day), "open": o[0], "high": o[1], "low": o[2], "close": o[3]})
    bars.sort(key=lambda b: b["time"])
    if today_bars:
        tb = [b for b in today_bars if datetime.datetime.fromtimestamp(b["time"], NY).date() == today]
        if tb:
            bars.append({"time": hist_session_open(today), "open": tb[0]["open"],
                         "high": max(b["high"] for b in tb), "low": min(b["low"] for b in tb),
                         "close": tb[-1]["close"]})
    return bars
# --- history end ---

_hist_cache = {}
HIST_CACHE_S = 30


@app.get("/history")
def history(symbol: str,
            tf: str = Query("d"),
            x_ttp_key: Optional[str] = Header(None, alias="X-TTP-Key")):
    """Index candles for a chart. tf is 1m, 5m, 15m, 30m, 1h or d. Only completed bars are returned, less the newest
    HISTORY_DELAY_MINUTES (default 0) — see the note above. Every response says which feed and which cutoff."""
    require_key(x_ttp_key)
    sym = symbol.strip().upper()
    cfg = HIST_TF.get(tf.strip().lower())
    if not cfg:
        raise HTTPException(400, "tf must be one of 1m, 5m, 15m, 30m, 1h, d.")
    if sym not in ("SPX", "XSP", "VIX", "NDX", "RUT"):
        raise HTTPException(400, "History is available for SPX, XSP, VIX, NDX and RUT.")
    key = (sym, tf.strip().lower())
    hit = _hist_cache.get(key)
    if hit and (datetime.datetime.now().timestamp() - hit[0]) < HIST_CACHE_S:
        return hit[1]

    now = datetime.datetime.now(datetime.timezone.utc)
    now_epoch = int(now.timestamp())
    today = now.astimezone(NY).date()
    c = client()
    try:
        if cfg["interval"]:
            rows = hist_chunked("index_history_ohlc",
                                lambda a, b: rows_of(c.index_history_ohlc(sym, a, b, interval=cfg["interval"])),
                                today - datetime.timedelta(days=cfg["lookback_days"]), today)
            bars = hist_intraday(rows, cfg["step"], now_epoch, HISTORY_DELAY_MIN, cfg["sessions"])
        else:
            eod = hist_chunked("index_history_eod",
                               lambda a, b: rows_of(c.index_history_eod(sym, a, b)),
                               today - datetime.timedelta(days=cfg["lookback_days"]), today)
            tdf = hist_or_empty(lambda: rows_of(c.index_history_ohlc(sym, today, today, interval="5m")))   # none on a weekend, a holiday or before the open
            rows = eod
            bars = hist_daily(eod, hist_intraday(tdf, 300, now_epoch, HISTORY_DELAY_MIN), now_epoch)
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(502, "index history for %s %s failed: %s" % (sym, tf, e))
    if not bars:
        raise HTTPException(502, "No usable bars for %s %s (%d rows returned)." % (sym, tf, len(rows)))
    body = {"ok": True, "source": "thetadata", "symbol": sym, "tf": tf.strip().lower(),
            "delayMinutes": HISTORY_DELAY_MIN, "cutoff": datetime.datetime.fromtimestamp(now_epoch - HISTORY_DELAY_MIN * 60, PACIFIC).isoformat(),
            "count": len(bars), "rowsReturned": len(rows),
            "columns": sorted({str(k) for k in (rows[0] if rows else {})}),
            "bars": bars}
    _hist_cache[key] = (datetime.datetime.now().timestamp(), body)
    return body


# ── prior close (build -ez) ─────────────────────────────────────────────────
# WHY. "P/L Today" used to be measured from whatever the journal first saw that day — for a tester
# who opened the journal at 2:51 PM that was a 2:51 PM mark, so a red day read green. A day's P/L
# has to start from the PRIOR SESSION'S CLOSE, which is end-of-day history, not a snapshot.
#
# One request carries every open contract plus the indexes they sit on; the bridge groups the
# contracts by (root, expiration), fetches each expiration's EOD rows once (all strikes, both rights,
# the last ~8 calendar days so a weekend or holiday is covered), and keeps the newest completed
# session before today (Eastern). Today's own EOD row is never used: it is not final until 17:15
# Eastern and would make "P/L Today" zero late in the day.
#
# WHICH NUMBER IS THE CLOSE. ThetaData's option EOD row carries a trade `close` (the last trade of
# the day, which on a deep-in-the-money or thinly traded strike can be hours stale or absent) and the
# closing `bid`/`ask`. The journal marks live positions at the chain MID, so the matching prior-day
# number is the closing mid when both sides are quoted; the trade close is the fall-back. Each
# contract says which (`basis`), and the whole response says which session (`day`).
#
# The pure functions between the markers take plain row dicts and are testable without a network.
from pydantic import BaseModel
from fastapi import Body

# --- prevclose begin ---
PREVCLOSE_LOOKBACK_DAYS = 8           # the wide net, used only when the one-session pull finds nothing (a holiday)
PREVCLOSE_INDEX_LOOKBACK_DAYS = 12
PREVCLOSE_WORKERS = 4                 # expirations pulled side by side; measured 7 Nov 2026: one cold expiration over 8 days took 28 s


def pc_prev_weekday(day):
    """The weekday before `day` (Saturday and Sunday skipped; holidays are caught by the empty-result fallback)."""
    d = day - datetime.timedelta(days=1)
    while d.weekday() >= 5:
        d -= datetime.timedelta(days=1)
    return d


def pc_num(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    if f != f or f <= 0:
        return None
    return f


def pc_field(d, *names):
    """Exact (case-insensitive) column match only: `bid` must never pick up `bid_size`."""
    low = {str(k).lower(): k for k in d}
    for n in names:
        if n in low:
            return d[low[n]]
    return None


def pc_row_day(d):
    for k in ("created", "date", "timestamp", "datetime", "last_trade", "time"):
        v = pc_field(d, k)
        if v is not None:
            day = hist_date(v)
            if day:
                return day
    return None


def pc_close_of(d):
    """(value, basis) for one EOD row: closing mid when bid and ask are both quoted, else the trade close,
    else None."""
    bid, ask = pc_num(pc_field(d, "bid")), pc_num(pc_field(d, "ask"))
    if bid is not None and ask is not None and ask >= bid:
        return round((bid + ask) / 2.0, 4), "mid"
    last = pc_num(pc_field(d, "close"))
    if last is not None:
        return last, "last"
    return None, None


def pc_strike_scale(rows, wanted):
    """Strikes arrive plainly (6800) or in thousandths (6800000). Compare the frame's median to the
    median strike asked for."""
    vals = []
    for d in rows:
        f = pc_num(pc_field(d, "strike"))
        if f is not None:
            vals.append(f)
    if not vals or not wanted:
        return 1.0
    mid = sorted(vals)[len(vals) // 2]
    want = sorted(wanted)[len(wanted) // 2]
    return 1000.0 if abs(mid / 1000.0 - want) < abs(mid - want) else 1.0


def pc_pick(rows, wanted, today):
    """rows: EOD rows for ONE expiration (all strikes, both rights). wanted: list of (key, strike, right).
    Returns ({key: {close, basis, day}}, newest_day). Only the newest session strictly before `today`
    counts; a contract missing from that session is left out rather than filled from an older one."""
    scale = pc_strike_scale(rows, [w[1] for w in wanted])
    by_day = {}
    for d in rows:
        day = pc_row_day(d)
        if day is None or day >= today:
            continue
        by_day.setdefault(day, []).append(d)
    if not by_day:
        return {}, None
    newest = max(by_day)
    out = {}
    for key, strike, right in wanted:
        best, best_gap = None, None
        for d in by_day[newest]:
            r_raw = pc_field(d, "right")
            if r_raw is not None and not right_matches(r_raw, right):
                continue
            k = pc_num(pc_field(d, "strike"))
            if k is None:
                continue
            gap = abs(k / scale - strike)
            if gap > 0.011:
                continue
            if best_gap is None or gap < best_gap:
                best, best_gap = d, gap
        if best is None:
            continue
        v, basis = pc_close_of(best)
        if v is None:
            continue
        out[key] = {"close": v, "basis": basis, "day": newest.isoformat()}
    return out, newest


def pc_index_close(rows, today):
    """(close, day) of the newest EOD row strictly before today, or (None, None)."""
    best_day, best = None, None
    for d in rows:
        day = pc_row_day(d)
        c = pc_num(pc_field(d, "close"))
        if day is None or c is None or day >= today:
            continue
        if best_day is None or day > best_day:
            best_day, best = day, c
    return best, (best_day.isoformat() if best_day else None)


def pc_occ_key(sym):
    return "".join(str(sym or "").split())
# --- prevclose end ---


class PrevCloseContract(BaseModel):
    symbol: str = ""            # OCC symbol as the broker gave it; echoed back (spaces removed) as the key
    underlying: str
    expiry: str                 # YYYY-MM-DD
    strike: float
    right: str = "P"


class PrevCloseBody(BaseModel):
    contracts: List[PrevCloseContract] = []
    indexes: List[str] = []


_pc_cache: Dict[Any, Any] = {}
PC_CACHE_S = 20 * 3600                # a prior close does not change during the day; the key carries the day, so a day is safe
PREVCLOSE_ROOTS = {"SPX": ("SPX", "SPXW"), "XSP": ("XSP",), "NDX": ("NDX", "NDXP"), "RUT": ("RUT", "RUTW"), "VIX": ("VIX", "VIXW")}


def pc_cached(key, build):
    now = datetime.datetime.now().timestamp()
    hit = _pc_cache.get(key)
    if hit and now - hit[0] < PC_CACHE_S:
        return hit[1]
    val = build()
    try:
        empty = not val[0]            # (rows, ...) with no rows: a failure or a holiday — never remembered, so the next ask retries
    except Exception:
        empty = False
    if not empty:
        if len(_pc_cache) > 400:
            _pc_cache.clear()
        _pc_cache[key] = (now, val)
    return val


@app.post("/prevclose")
def prevclose(body: PrevCloseBody = Body(...),
              x_ttp_key: Optional[str] = Header(None, alias="X-TTP-Key")):
    """Prior-session closes for a set of option contracts and the indexes under them.
    Response: {ok, feed, day, contracts:{OCC: close}, detail:{OCC:{close,basis,day}}, indexes:{SPX: close},
    indexDays:{SPX: day}, missing:[OCC...], errors:[...]}. `day` is the newest session found."""
    require_key(x_ttp_key)
    if len(body.contracts) > 400:
        raise HTTPException(400, "At most 400 contracts per request.")
    # "Today" is the journal's session day, which it keeps in EASTERN time (ttpEtDay): the two must agree, or between
    # 9 PM and midnight Pacific the journal would start a new day while the bridge still handed back the close before last.
    today = datetime.datetime.now(datetime.timezone.utc).astimezone(NY).date()
    c = client()

    groups: Dict[Any, List[Any]] = {}
    for ct in body.contracts:
        und = (ct.underlying or "").strip().upper()
        right = (ct.right or "P").strip().upper()[:1]
        if right not in ("P", "C") or not und:
            continue
        try:
            exp = datetime.date.fromisoformat(str(ct.expiry)[:10])
        except ValueError:
            continue
        key = pc_occ_key(ct.symbol) or "%s%s%s%08d" % (und, exp.strftime("%y%m%d"), right, int(round(ct.strike * 1000)))
        groups.setdefault((und, exp), []).append((key, float(ct.strike), right))

    contracts, detail, errors, days = {}, {}, [], set()
    prev = pc_prev_weekday(today)

    def pull(und, exp):
        """EOD rows for one expiration: the previous weekday alone first (cheap), the wide net only if that day was a
        holiday. A contract that expired before the previous weekday has no prior close to measure against."""
        roots = PREVCLOSE_ROOTS.get(und, (und, und + "W"))

        def build():
            last_err = None
            for start, end in ((prev, prev), (today - datetime.timedelta(days=PREVCLOSE_LOOKBACK_DAYS), today - datetime.timedelta(days=1))):
                for root in roots:
                    try:
                        rows = rows_of(c.option_history_eod(start, end, root, exp, strike="*", right="both"))
                        if rows:
                            return rows, root, None
                    except Exception as e:
                        last_err = e
            return [], None, last_err
        return pc_cached(("opt", und, exp.isoformat(), today.isoformat()), build)

    work = [(und, exp, wanted) for (und, exp), wanted in groups.items() if exp >= prev]
    results = {}
    if work:
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=min(PREVCLOSE_WORKERS, len(work))) as pool:
            futs = {pool.submit(pull, und, exp): (und, exp) for (und, exp, _w) in work}
            for f, key in futs.items():
                try:
                    results[key] = f.result()
                except Exception as e:
                    results[key] = ([], None, e)
    for und, exp, wanted in work:
        rows, root, err = results.get((und, exp), ([], None, None))
        if not rows:
            errors.append("%s %s: %s" % (und, exp.isoformat(), err or "no EOD rows"))
            continue
        picked, newest = pc_pick(rows, wanted, today)
        if newest:
            days.add(newest)
        for k, v in picked.items():
            contracts[k] = v["close"]
            detail[k] = dict(v, root=root)

    indexes, index_days = {}, {}
    for raw in body.indexes or []:
        sym = str(raw or "").strip().upper()
        if not sym or sym in indexes:
            continue

        def build_idx(sym=sym):
            start = today - datetime.timedelta(days=PREVCLOSE_INDEX_LOOKBACK_DAYS)
            try:
                return rows_of(c.index_history_eod(sym, start, today)), None
            except Exception as e:
                return [], e

        rows, err = pc_cached(("idx", sym, today.isoformat()), build_idx)
        close, day = pc_index_close(rows, today) if rows else (None, None)
        if close is None:
            errors.append("%s index: %s" % (sym, err or "no EOD rows"))
            continue
        indexes[sym] = close
        index_days[sym] = day
        if day:
            days.add(datetime.date.fromisoformat(day))

    wanted_keys = [k for g in groups.values() for (k, _s, _r) in g]
    missing = [k for k in wanted_keys if k not in contracts]
    return {"ok": True, "feed": FEED, "source": "thetadata",
            "day": max(days).isoformat() if days else None,
            "today": today.isoformat(),
            "contracts": contracts, "detail": detail,
            "indexes": indexes, "indexDays": index_days,
            "missing": missing, "errors": errors}


@app.exception_handler(HTTPException)
def http_error(_request, exc: HTTPException):
    """Errors come back as JSON with the same `ok:false` shape the Node backend already uses,
    so one code path handles every failure rather than two."""
    return JSONResponse(status_code=exc.status_code, content={"ok": False, "error": exc.detail})
