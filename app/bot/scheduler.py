# app/bot/scheduler.py
import asyncio
import logging
import boto3
from datetime import datetime, time
from app.config.settings import IST, INSIDEBAR_SCAN_TIME
from app.config.dhan_auth import dhan
from app.bot.telegram_sender import send_telegram_message

from app.utils.get_instance_id import get_instance_id  # your existing function

import threading
from app.config.aws_s3 import read_csv_from_s3,S3_BUCKET
from app.strategy.stock_selector import select_best_stock,rank_stocks
from app.strategy.nifty_filter import is_breadth_trade_allowed
from app.execution.trade_executor import execute_trade
from app.broker.market_data import get_market_breadth
from app.integrations import quantile_order_intents, order_control
import random

# --------------------------
# InsideBar 5-min scan state
# --------------------------
insidebar_done = None
insidebar_enabled = False
insidebar_alerted = set()
insidebar_alert_lock = threading.Lock()
insidebar_lock = asyncio.Lock()

# --------------------------
# 15-min Opposite Candle state
# --------------------------
opposite_done = None
opposite_enabled = False
opposite_alerted = set()
opposite_alert_lock = threading.Lock()
opposite_lock = asyncio.Lock()





JOURNAL_KEY = "uploads/fyers_trade_journal.csv"


def has_active_trade():
    try:
        df = read_csv_from_s3(
            S3_BUCKET,
            JOURNAL_KEY
        )

        if df is None or df.empty:
            return False

        df.columns = df.columns.str.strip().str.lower()

        # Nothing in this codebase ever writes CLOSED/SL_HIT back to this
        # journal for a trade that's actually finished (it's only ever
        # read here) - confirmed live: rows going back to early August
        # are still sitting at status ACTIVE, weeks after any real
        # intraday MIS position would have closed. Treating every one of
        # those as "still open" made this check permanently true, which
        # made terminate_after_delay() send a Telegram alert every 60
        # seconds forever on every run. Only a row dated *today* can
        # plausibly still be a real open position.
        today_str = datetime.now(IST).strftime("%Y-%m-%d")
        active = df[
            df["status"]
            .astype(str)
            .str.upper()
            .isin(["OPEN", "ACTIVE"])
            & (df["trade_date"].astype(str).str.strip() == today_str)
        ]

        if not active.empty:
            symbol = active.iloc[-1]["symbol"]
            status = active.iloc[-1]["status"]

            logging.info(
                f"📈 Active trade found: {symbol} ({status})"
            )

            return True

        # Also hold off termination while a Quantile-triggered auto-order
        # is still claimed/open — a second, independent check so
        # self-termination logic never assumes the trade journal CSV is
        # the only place an open position could be recorded.
        if quantile_order_intents.has_open_intents():
            logging.info("📈 Open Quantile order intent found")
            return True

        return False

    except Exception as e:
        logging.error(
            f"Failed to check trade journal: {e}"
        )
        return True   # safest option


# --------------------------
# Terminate as soon as it's safe, instead of sitting idle (billable)
# until the terminate_at(15:10) hard backstop. Gated to never check
# before Quantile's breakout window closes (10:30 IST, matching
# app.py's AUTO_BREAKOUT_WINDOW_END in the Quantile repo) — the nifty
# strategy's own "no trade" conclusion lands right at market open
# (~9:31), well before that, and terminating on that alone could kill
# the instance before Quantile's breakout race has had its full window
# to produce a winner. has_active_trade() is the single source of
# truth for "is it safe yet" — it already covers both today's nifty
# journal rows and any open Quantile order intent.
# --------------------------
QUANTILE_WINDOW_END_HOUR = 10
QUANTILE_WINDOW_END_MINUTE = 30


async def terminate_after_quantile_window():
    now = datetime.now(IST)
    target = now.replace(hour=QUANTILE_WINDOW_END_HOUR, minute=QUANTILE_WINDOW_END_MINUTE, second=0, microsecond=0)
    if now < target:
        await asyncio.sleep((target - now).total_seconds())

    while True:
        if has_active_trade():
            await asyncio.sleep(60)
            continue

        instance_id = get_instance_id()
        if not instance_id or instance_id == "UNKNOWN":
            logging.error("❌ Cannot terminate — instance ID not found")
            return

        logging.info("✅ No trade active past Quantile window — terminating EC2")
        await send_telegram_message("✅ No trade today — terminating EC2 to save cost")
        terminate_instance(instance_id)
        return


# --------------------------
# Quantile order-intent polling — the dedicated-IP order execution
# side of app.py's _breakout_watch_once() -> quantile-order-intents
# hand-off (see connectors/order_intent_connector.py in the Quantile
# repo). Idempotency gate 2 (claim_pending_intent's conditional
# update) is what makes it safe for this loop to overlap with itself
# or run more than once.
# --------------------------
QUANTILE_POLL_INTERVAL_SECONDS = 15


async def poll_quantile_order_intents():
    while True:
        try:
            for intent in quantile_order_intents.list_pending_intents():
                entry_id = intent["entry_id"]
                claimed = quantile_order_intents.claim_pending_intent(entry_id)
                if claimed is None:
                    continue  # another poll cycle already claimed it

                stock = {
                    "Stock Name": claimed["symbol"],
                    # int, not the raw string from DynamoDB — dhan.quote_data()
                    # (used by get_ltp) silently fails with an empty error body
                    # on a string security id; place_trade() casts back to str
                    # itself for the order-placement calls, which do expect a
                    # string, so this only needs to be an int for the LTP path.
                    "Security ID": int(claimed["security_id"]),
                    "Entry": float(claimed["entry_price"]),
                    "SL": float(claimed["sl_price"]),
                    "Signal": claimed.get("side", "BUY"),
                }
                # Quantile halves the risk on weak-breadth days (its
                # "Entry triggered" alert says HALF) — only these intents
                # carry it; every other scanner keeps the default.
                if claimed.get("max_loss") is not None:
                    stock["Max Loss"] = float(claimed["max_loss"])

                loop = asyncio.get_running_loop()
                skip = await loop.run_in_executor(None, order_control.skip_reason, "quantile")
                if skip:
                    quantile_order_intents.mark_intent_result(entry_id, "skipped", outcome=skip[1])
                    logging.info(f"⏭️ Order skipped for {stock['Stock Name']} | {skip[1]}")
                    await send_telegram_message(f"⏭️ Auto-order SKIPPED for {stock['Stock Name']} — {skip[1]}")
                    continue

                logging.info(f"📥 Claimed Quantile order intent | {stock['Stock Name']}")
                await send_telegram_message(
                    f"📥 Placing auto-order for {stock['Stock Name']} (from Quantile breakout win)"
                )

                result = await loop.run_in_executor(None, execute_trade, stock, dhan)

                if not result:
                    quantile_order_intents.mark_intent_result(entry_id, "failed")
                    await send_telegram_message(f"❌ Auto-order failed for {stock['Stock Name']}")
                    continue

                is_paper = bool(result.get("paper"))
                quantile_order_intents.mark_intent_result(
                    entry_id,
                    "paper_filled" if is_paper else "closed",
                    order_id=result.get("order_id"),
                    outcome=result.get("outcome"),
                    filled_qty=result.get("qty"),
                    target_price=result.get("target"),
                    trailing_jump=result.get("trailing_jump"),
                )
                await send_telegram_message(
                    f"{'📝 PAPER' if is_paper else '✅'} {stock['Stock Name']} | outcome={result.get('outcome')}"
                )

        except Exception as e:
            logging.error(f"❌ Error in poll_quantile_order_intents: {e}")

        await asyncio.sleep(QUANTILE_POLL_INTERVAL_SECONDS)

# --------------------------
# EC2 Termination Scheduler
# --------------------------
def terminate_instance(instance_id, region="ap-south-1"):
    try:
        ec2 = boto3.client("ec2", region_name=region)
        ec2.terminate_instances(InstanceIds=[instance_id])
        logging.info(f"✅ Termination command sent for instance: {instance_id}")
    except Exception as e:
        logging.error(f"❌ Termination failed: {e}")

async def terminate_at(target_hour=10, target_minute=40):
    instance_id = get_instance_id()
    if not instance_id or instance_id == "UNKNOWN":
        logging.error("❌ Cannot terminate — instance ID not found")
        return

    while True:
        now = datetime.now()
        if now.hour == target_hour and now.minute == target_minute:
            logging.info(f"🕓 Time reached {target_hour}:{target_minute}, terminating instance...")
            terminate_instance(instance_id)
            break
        await asyncio.sleep(20)



POSTPONE_REMINDER_MINUTES = 30


async def terminate_after_delay(max_delay_minutes=5):

    delay_minutes = random.randint(
        1,
        max_delay_minutes
    )

    logging.info(
        f"🕒 EC2 termination scheduled in {delay_minutes} minute(s)"
    )

    await send_telegram_message(
        f"🕒 EC2 termination scheduled in {delay_minutes} minute(s)"
    )

    await asyncio.sleep(
        delay_minutes * 60
    )

    # Confirmed live: this used to send the Telegram alert on every 60s
    # check, so a trade stuck at ACTIVE (a Fyers exit the broker kept
    # rejecting) produced a message a minute until the 15:10 backstop.
    # Now it alerts once, then only every POSTPONE_REMINDER_MINUTES.
    last_alert = None

    while True:

        if has_active_trade():

            logging.info(
                "⏳ Active trade exists. Waiting for trade closure before terminating EC2."
            )

            now = datetime.now(IST)
            if last_alert is None or (now - last_alert).total_seconds() >= POSTPONE_REMINDER_MINUTES * 60:
                await send_telegram_message(
                    "⏳ Active trade exists. EC2 termination postponed."
                    + ("" if last_alert is None else " (still waiting)")
                )
                last_alert = now

            await asyncio.sleep(60)

            continue

        logging.info(
            "✅ No active trades found. Proceeding with EC2 termination."
        )

        await send_telegram_message(
            "✅ Trade closed. Terminating EC2."
        )

        instance_id = get_instance_id()

        if not instance_id or instance_id == "UNKNOWN":
            logging.error(
                "❌ Cannot terminate — instance ID not found"
            )
            return

        terminate_instance(instance_id)

        break


CSV_KEY = "uploads/nifty_15m_breakout_signals.csv"
# --------------------------
# Daily trade state
# --------------------------
trade_executed_today = False  # ✅ Added to prevent multiple trades per day

# Confirmed live (2026-09-23): this used to run once, immediately at
# boot (~9:27 IST), try every ranked stock in the CSV exactly once,
# and simply give up for the day the moment it ran out - all 14
# signals that morning were SELLs the Nifty filter rejected (Nifty was
# up), and there was no second chance even though the CSV could have
# picked up better signals later. Now gated to not even look before
# 9:45 IST, and re-reads the CSV every NIFTY_BREAKOUT_POLL_INTERVAL_SECONDS
# until a trade goes through or NIFTY_BREAKOUT_END (no point after it:
# terminate_after_quantile_window() shuts the instance down then).
#
# It used to wait for 2+ signals before trading - JSWENERGY sat alone
# in the CSV 10:08-10:15 on 2026-10-07 waiting for a second one that
# turned out unusable. The 10-day backtest (see stock_selector.py)
# showed no benefit from waiting, so the first stock that passes
# rank_stocks()' SL% band and the market-breadth filter (see
# nifty_filter.is_breadth_trade_allowed) is traded right away.
# A stock already sent to execute_trade() is never retried that day;
# one skipped only by the breadth filter is rechecked next poll.
NIFTY_BREAKOUT_START_HOUR = 9
NIFTY_BREAKOUT_START_MINUTE = 45
NIFTY_BREAKOUT_END_HOUR = 10
NIFTY_BREAKOUT_END_MINUTE = 30
NIFTY_BREAKOUT_POLL_INTERVAL_SECONDS = 60


def format_trade_closed(name, signal, attempt, result):
    """Telegram summary once execute_trade() returns a closed trade."""
    def num(v, fmt):
        return format(v, fmt) if isinstance(v, (int, float)) else "?"
    pnl = result.get("pnl")
    icon = "✅" if isinstance(pnl, (int, float)) and pnl > 0 else "❌" if isinstance(pnl, (int, float)) and pnl < 0 else "⚪"
    return (
        f"{icon} {name} {signal} closed — {result.get('exit_reason', result.get('outcome'))}\n"
        f"Entry: {num(result.get('entry'), '.2f')} @ {result.get('entry_time', '?')}  →  "
        f"Exit: {num(result.get('exit_price'), '.2f')} @ {result.get('exit_time', '?')}\n"
        f"SL: {num(result.get('sl'), '.2f')} | Target: {num(result.get('target'), '.2f')} | Qty: {result.get('qty', '?')}\n"
        f"P&L: ₹{num(pnl, '+,.0f')} ({num(result.get('rr'), '+.2f')}R) | attempt {attempt}"
    )


async def run_nifty_breakout_trade():
    global trade_executed_today

    # Skip if a trade has already succeeded today
    if trade_executed_today:
        logging.info("⚠️ Trade already executed today, skipping further attempts")
        return

    now = datetime.now(IST)
    target = now.replace(hour=NIFTY_BREAKOUT_START_HOUR, minute=NIFTY_BREAKOUT_START_MINUTE, second=0, microsecond=0)
    if now < target:
        wait_seconds = (target - now).total_seconds()
        logging.info(f"⏳ Waiting until {NIFTY_BREAKOUT_START_HOUR}:{NIFTY_BREAKOUT_START_MINUTE:02d} IST before checking breakout signals ({wait_seconds:.0f}s)")
        await asyncio.sleep(wait_seconds)

    tried = set()          # sent to execute_trade() - never retried today
    skip_alerted = None    # last skip reason sent to Telegram
    breadth_alerted = set()  # breadth-filter skip already sent to Telegram
    attempt = 0

    while not trade_executed_today:
        try:
            now = datetime.now(IST)
            end = now.replace(hour=NIFTY_BREAKOUT_END_HOUR, minute=NIFTY_BREAKOUT_END_MINUTE, second=0, microsecond=0)
            if now >= end:
                logging.info(f"⏹️ {NIFTY_BREAKOUT_END_HOUR}:{NIFTY_BREAKOUT_END_MINUTE:02d} IST reached with no trade - stopping breakout watch for today")
                await send_telegram_message("⏹️ No breakout trade by 10:30 — stopping breakout watch for today")
                return

            # Skip-orders toggle / 1:2 rule (order_control). The toggle
            # can be switched back off, so that only pauses; once a trade
            # has reached 1:2 the strategy is done for the day.
            loop = asyncio.get_running_loop()
            skip = await loop.run_in_executor(None, order_control.skip_reason, "nifty")
            if skip:
                kind, text = skip
                if skip_alerted != text:
                    skip_alerted = text
                    logging.info(f"⏭️ Nifty breakout orders skipped | {text}")
                    await send_telegram_message(f"⏭️ Nifty breakout orders skipped — {text}")
                if kind == "auto":
                    return
                await asyncio.sleep(NIFTY_BREAKOUT_POLL_INTERVAL_SECONDS)
                continue
            if skip_alerted:
                skip_alerted = None
                await send_telegram_message("▶️ Nifty breakout skip toggle is OFF — orders resumed")

            logging.info("📥 Reading breakout signals from S3")
            df = read_csv_from_s3(S3_BUCKET, CSV_KEY)

            ranked_stocks = [s for s in rank_stocks(df) if s["Stock Name"] not in tried]
            if not ranked_stocks:
                logging.info(f"⏳ No eligible signal in CSV - rechecking in {NIFTY_BREAKOUT_POLL_INTERVAL_SECONDS}s")
                await asyncio.sleep(NIFTY_BREAKOUT_POLL_INTERVAL_SECONDS)
                continue

            # 2️⃣ Market breadth (share of Nifty 100 above previous close)
            loop = asyncio.get_running_loop()
            adv, n_up, n_total = await loop.run_in_executor(None, get_market_breadth)
            if adv is None:
                logging.error("❌ Failed to fetch market breadth, will retry")
                await asyncio.sleep(NIFTY_BREAKOUT_POLL_INTERVAL_SECONDS)
                continue

            breadth_txt = f"Breadth: {n_up}/{n_total} up ({adv:.0%})"
            logging.info(f"📊 {breadth_txt}")

            # 3️⃣ Try each stock in ranked order
            for stock in ranked_stocks:
                name = stock["Stock Name"]
                allowed = is_breadth_trade_allowed(stock["Signal"], adv)
                logging.info(
                    f"🔹 Checking {name} | Signal: {stock['Signal']} | SL% {stock['SL_PCT']:.2f} "
                    f"| Breadth filter passed: {allowed} | {breadth_txt}"
                )

                if not allowed:
                    logging.info(f"❌ Breadth filter failed for {name}, skipping")
                    if name not in breadth_alerted:
                        breadth_alerted.add(name)
                        await send_telegram_message(
                            f"❌ Trade skipped for {name} ({stock['Signal']}) | Breadth filter not passed\n{breadth_txt}"
                        )
                    continue

                # Re-checked right before placing: the 1st trade may have
                # reached 1:2, or the toggle flipped, since the poll began.
                skip = await loop.run_in_executor(None, order_control.skip_reason, "nifty")
                if skip:
                    break

                attempt += 1
                tried.add(name)
                logging.info(f"🚀 Attempt {attempt}: Executing trade for {name} | {stock['Signal']}")
                await send_telegram_message(
                    f"🚀 Attempt {attempt}: Executing trade for {name} | {stock['Signal']}\n"
                    f"Entry: {stock['Entry']}\nSL: {stock['SL']} ({stock['SL_PCT']:.2f}%)\nQty: {stock['Quantity']}\n"
                    f"{breadth_txt}"
                )

                success = await loop.run_in_executor(None, execute_trade, stock, dhan)
                if success:
                    logging.info(f"✅ Trade executed successfully for {name} on attempt {attempt}")
                    await send_telegram_message(format_trade_closed(name, stock["Signal"], attempt, success))
                    trade_executed_today = True  # ✅ Mark as executed
                    # 🔥 Schedule random termination in background (1–5 min)
                    asyncio.create_task(terminate_after_delay(5))
                    return

                logging.error(f"❌ Trade failed for {name} on attempt {attempt}")
                await send_telegram_message(
                    f"❌ Trade FAILED for {name} on attempt {attempt}, trying next best stock..."
                )

            await asyncio.sleep(NIFTY_BREAKOUT_POLL_INTERVAL_SECONDS)

        except Exception as e:
            logging.error(f"❌ Error in run_nifty_breakout_trade: {e}")
            await send_telegram_message(f"❌ Trade execution error: {e}")
            await asyncio.sleep(NIFTY_BREAKOUT_POLL_INTERVAL_SECONDS)
