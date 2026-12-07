import time
import asyncio
import html
import logging
import random
import weakref
try:
    from pyrogram import enums
    from pyrogram.errors import FloodWait, MessageNotModified
    try:
        from pyrogram.errors import FloodPremiumWait
    except ImportError:
        class FloodPremiumWait(FloodWait):
            pass
    from pyrogram.types import InlineKeyboardMarkup, InlineKeyboardButton
    HTML_PARSE_MODE = enums.ParseMode.HTML
except ImportError:
    HTML_PARSE_MODE = None
    class FloodWait(Exception):
        value = 0
    class FloodPremiumWait(FloodWait):
        pass
    class MessageNotModified(Exception):
        pass
    class InlineKeyboardButton:
        def __init__(self, text="", callback_data=""):
            self.text = text
            self.callback_data = callback_data
    class InlineKeyboardMarkup:
        def __init__(self, inline_keyboard=None):
            self.inline_keyboard = inline_keyboard or []
from bot.config import PROGRESS_UPDATE_INTERVAL

logger = logging.getLogger(__name__)

# Track last edit timestamp, per-chat FloodWait cooldown, recovery slow-mode, and text-diff cache
_LAST_UPDATE_TIMES: dict[str, float] = {}
_CHAT_FLOOD_UNTIL: dict[int, float] = {}
_CHAT_FLOOD_STRIKES: dict[int, int] = {}
_CHAT_LAST_STRIKE_AT: dict[int, float] = {}
_CHAT_RECOVERY_UNTIL: dict[int, float] = {}
_CHAT_LAST_EDIT_TIME: dict[int, float] = {}
_CHAT_LAST_API_TIME: dict[int, float] = {}
_LAST_MESSAGE_TEXT: dict[str, str] = {}
_MESSAGE_LOCKS: dict[str, asyncio.Lock] = {}

_LOOP_MSG_LOCKS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[str, asyncio.Lock]] = (
    weakref.WeakKeyDictionary()
)
_LOOP_API_LOCKS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[int, asyncio.Lock]] = (
    weakref.WeakKeyDictionary()
)


def _get_msg_lock(chat_id: int, message_id: int) -> asyncio.Lock:
    """Returns an async Lock per Telegram message safely scoped to the running event loop."""
    key = f"{chat_id}:{message_id}"
    try:
        loop = asyncio.get_running_loop()
        loop_map = _LOOP_MSG_LOCKS.setdefault(loop, {})
        if key not in loop_map:
            loop_map[key] = asyncio.Lock()
        return loop_map[key]
    except RuntimeError:
        if key not in _MESSAGE_LOCKS:
            _MESSAGE_LOCKS[key] = asyncio.Lock()
        return _MESSAGE_LOCKS[key]


def _get_chat_api_lock(chat_id: int) -> asyncio.Lock:
    """Returns a per-chat Lock scoped to the running event loop to pace API bursts."""
    loop = asyncio.get_running_loop()
    loop_map = _LOOP_API_LOCKS.setdefault(loop, {})
    if chat_id not in loop_map:
        loop_map[chat_id] = asyncio.Lock()
    return loop_map[chat_id]


def register_chat_flood_wait(chat_id: int, wait_seconds: float) -> float:
    """
    Records a per-chat FloodWait cooldown with an escalating safety buffer + jitter
    and enables a 90s post-release Recovery Mode so the bot ramps back gently instead
    of immediately re-triggering Telegram's FloodWait escalation.
    Returns total cooldown seconds scheduled from now.
    """
    if not chat_id:
        return 0.0
    now = time.time()
    raw_wait = max(0.0, float(wait_seconds or 0.0))

    last_strike = _CHAT_LAST_STRIKE_AT.get(chat_id, 0.0)
    if now - last_strike > 300.0:
        _CHAT_FLOOD_STRIKES[chat_id] = 0

    prev_until = _CHAT_FLOOD_UNTIL.get(chat_id, 0.0)
    # Debounce simultaneous worker hits within 3s so 1 burst counts as 1 strike
    if now >= prev_until - 1.0 or (now - last_strike) > 3.0:
        strikes = min(5, _CHAT_FLOOD_STRIKES.get(chat_id, 0) + 1)
        _CHAT_FLOOD_STRIKES[chat_id] = strikes
        _CHAT_LAST_STRIKE_AT[chat_id] = now
    else:
        strikes = max(1, _CHAT_FLOOD_STRIKES.get(chat_id, 1))

    if raw_wait > 0.0:
        # Escalating post-FloodWait breathing buffer (+25%..+85%, min 5s, max 45s) + jitter
        extra_buffer = min(45.0, max(5.0, raw_wait * (0.25 + 0.15 * (strikes - 1))))
        jitter = random.uniform(0.5, 2.0)
    else:
        extra_buffer = 0.8
        jitter = 0.2

    total_wait = raw_wait + extra_buffer + jitter
    until = now + total_wait
    if until > prev_until:
        _CHAT_FLOOD_UNTIL[chat_id] = until

    # Keep gentle slow-mode active for 90s AFTER FloodWait clears
    rec_until = max(_CHAT_RECOVERY_UNTIL.get(chat_id, 0.0), until + 90.0)
    _CHAT_RECOVERY_UNTIL[chat_id] = rec_until
    return total_wait


def is_chat_flood_limited(chat_id: int) -> bool:
    """Returns True while chat_id is cooling down from an active Telegram FloodWait."""
    until = _CHAT_FLOOD_UNTIL.get(chat_id, 0.0)
    if until <= 0.0:
        return False
    if time.time() >= until:
        _CHAT_FLOOD_UNTIL.pop(chat_id, None)
        return False
    return True


def is_chat_in_recovery(chat_id: int) -> bool:
    """Returns True during the 90s post-FloodWait recovery slow-down window."""
    until = _CHAT_RECOVERY_UNTIL.get(chat_id, 0.0)
    if until <= 0.0:
        return False
    if time.time() >= until:
        _CHAT_RECOVERY_UNTIL.pop(chat_id, None)
        _CHAT_FLOOD_STRIKES.pop(chat_id, None)
        return False
    return True


def clear_message_tracking(chat_id: int, message_id: int):
    """Frees per-message throttle & text-diff entries when a status card is removed."""
    if not message_id:
        return
    key = f"{chat_id}:{message_id}"
    _LAST_UPDATE_TIMES.pop(key, None)
    _LAST_MESSAGE_TEXT.pop(key, None)
    _MESSAGE_LOCKS.pop(key, None)
    try:
        loop = asyncio.get_running_loop()
        loop_map = _LOOP_MSG_LOCKS.get(loop)
        if loop_map:
            loop_map.pop(key, None)
    except RuntimeError:
        pass


async def wait_for_chat_flood_cooldown(chat_id: int, min_gap: float = 0.0):
    """
    Waits out any active FloodWait + safety buffer cooldown on chat_id and enforces
    post-release Recovery Slow-Mode spacing so workers don't immediately re-trigger FloodWait.
    """
    if not chat_id:
        return
    async with _get_chat_api_lock(chat_id):
        now = time.time()
        flood_until = _CHAT_FLOOD_UNTIL.get(chat_id, 0.0)
        woke_from_flood = False
        if flood_until > now:
            sleep_for = flood_until - now
            logger.info(f"FloodWait Shield: waiting {sleep_for:.1f}s (incl. safety buffer) on chat {chat_id}...")
            await asyncio.sleep(sleep_for)
            _CHAT_FLOOD_UNTIL.pop(chat_id, None)
            now = time.time()
            _CHAT_LAST_API_TIME[chat_id] = now
            woke_from_flood = True
        elif flood_until > 0.0:
            _CHAT_FLOOD_UNTIL.pop(chat_id, None)

        effective_gap = min_gap
        if is_chat_in_recovery(chat_id):
            # After a FloodWait releases, gently pace outgoing chat calls (~3.0s+ jitter)
            effective_gap = max(min_gap, 3.0) + random.uniform(0.3, 1.0)

        if effective_gap > 0.0 and not woke_from_flood:
            last_api = _CHAT_LAST_API_TIME.get(chat_id, 0.0)
            elapsed = now - last_api
            if elapsed < effective_gap:
                await asyncio.sleep(effective_gap - elapsed)
            _CHAT_LAST_API_TIME[chat_id] = time.time()
        elif effective_gap > 0.0:
            _CHAT_LAST_API_TIME[chat_id] = time.time()


async def safe_edit_status_text(
    client,
    chat_id: int,
    message_id: int,
    text: str,
    reply_markup=None,
    force: bool = False,
) -> bool:
    """
    Non-blocking FloodWait Shield for status card edits:
    - Immediately skips while chat_id is cooling down from FloodWait (never freezes tasks)
    - Enforces both per-message and per-chat minimum edit intervals
    - Skips duplicate edits via text + button signature diff guard
    """
    if not message_id:
        return False

    msg_key = f"{chat_id}:{message_id}"
    async with _get_msg_lock(chat_id, message_id):
        if is_chat_flood_limited(chat_id):
            return False

        now = time.time()
        in_recovery = is_chat_in_recovery(chat_id)
        last_time = _LAST_UPDATE_TIMES.get(msg_key, 0.0)
        min_msg_interval = 1.5 if force else PROGRESS_UPDATE_INTERVAL
        if in_recovery:
            min_msg_interval = max(min_msg_interval, 3.0 if force else 6.0)
        if now - last_time < min_msg_interval:
            return False

        min_chat_interval = 0.8 if force else 2.0
        if in_recovery:
            min_chat_interval = 3.0 if force else 6.0
        last_chat_edit = _CHAT_LAST_EDIT_TIME.get(chat_id, 0.0)
        if now - last_chat_edit < min_chat_interval:
            return False

        markup_sig = ""
        if reply_markup is not None and hasattr(reply_markup, "inline_keyboard"):
            try:
                markup_sig = "|".join(
                    getattr(btn, "text", "")
                    for row in (reply_markup.inline_keyboard or [])
                    for btn in row
                )
            except Exception:
                markup_sig = ""
        payload_sig = f"{text}\n::{markup_sig}"
        if _LAST_MESSAGE_TEXT.get(msg_key) == payload_sig:
            return False

        _LAST_UPDATE_TIMES[msg_key] = now
        _CHAT_LAST_EDIT_TIME[chat_id] = now

        try:
            edit_kwargs = dict(
                chat_id=chat_id,
                message_id=message_id,
                text=text,
                reply_markup=reply_markup,
            )
            if HTML_PARSE_MODE:
                edit_kwargs["parse_mode"] = HTML_PARSE_MODE
            await client.edit_message_text(**edit_kwargs)
            _LAST_MESSAGE_TEXT[msg_key] = payload_sig
            return True
        except MessageNotModified:
            _LAST_MESSAGE_TEXT[msg_key] = payload_sig
            return False
        except (FloodWait, FloodPremiumWait) as e:
            raw_wait = float(getattr(e, "value", 5) or 5)
            total_wait = register_chat_flood_wait(chat_id, raw_wait)
            logger.warning(
                f"FloodWait Shield triggered on chat {chat_id} (msg {message_id}): "
                f"skipping edits for {total_wait:.1f}s (incl. buffer, non-blocking)"
            )
            _LAST_UPDATE_TIMES[msg_key] = time.time() + total_wait
            return False
        except Exception as e:
            logger.debug(f"safe_edit_status_text skipped ({chat_id}:{message_id}): {e}")
            return False


async def safe_reply_text(message, text: str, reply_markup=None, min_gap: float = 0.45):
    """Replies to a message with per-chat FloodWait cooldown, pacing, and clean retry."""
    chat_obj = getattr(message, "chat", None)
    chat_id = getattr(chat_obj, "id", 0) or 0
    kwargs = {"reply_markup": reply_markup} if reply_markup is not None else {}

    for attempt in range(1, 4):
        if chat_id:
            await wait_for_chat_flood_cooldown(chat_id, min_gap=min_gap)
        try:
            return await message.reply_text(text, **kwargs)
        except (FloodWait, FloodPremiumWait) as fw:
            raw_wait = float(getattr(fw, "value", 5) or 0)
            total_wait = register_chat_flood_wait(chat_id, raw_wait) if chat_id else (raw_wait + 1.0)
            logger.warning(f"FloodWait in reply_text (chat {chat_id}): backing off {total_wait:.1f}s (attempt {attempt}/3)")
            if not chat_id:
                await asyncio.sleep(total_wait)
        except Exception as e:
            logger.debug(f"safe_reply_text failed on chat {chat_id}: {e}")
            return None
    return None


async def safe_delete_messages(client, chat_id: int, message_ids, min_gap: float = 0.25) -> bool:
    """Deletes message(s) safely respecting active per-chat FloodWait cooldown."""
    if not message_ids:
        return False
    if isinstance(message_ids, int):
        clear_message_tracking(chat_id, message_ids)
    elif isinstance(message_ids, (list, tuple)):
        for mid in message_ids:
            if isinstance(mid, int):
                clear_message_tracking(chat_id, mid)

    for attempt in range(1, 3):
        if chat_id:
            await wait_for_chat_flood_cooldown(chat_id, min_gap=min_gap)
        try:
            await client.delete_messages(chat_id=chat_id, message_ids=message_ids)
            return True
        except (FloodWait, FloodPremiumWait) as fw:
            raw_wait = float(getattr(fw, "value", 5) or 0)
            total_wait = register_chat_flood_wait(chat_id, raw_wait) if chat_id else (raw_wait + 1.0)
            logger.warning(f"FloodWait in delete_messages (chat {chat_id}): backing off {total_wait:.1f}s (attempt {attempt}/2)")
            if not chat_id:
                await asyncio.sleep(total_wait)
        except Exception as e:
            logger.debug(f"safe_delete_messages skipped ({chat_id}): {e}")
            return False
    return False


def format_size(bytes_val: int) -> str:
    """Formats bytes into human-readable B, KB, MB, GB."""
    if not bytes_val or bytes_val <= 0:
        return "0 B"
    units = ["B", "KB", "MB", "GB", "TB"]
    idx = 0
    val = float(bytes_val)
    while val >= 1024 and idx < len(units) - 1:
        val /= 1024
        idx += 1
    return f"{val:.2f} {units[idx]}"


def format_time(seconds: float) -> str:
    """Formats seconds into readable string (HH:MM:SS or MM:SS)."""
    if seconds is None or seconds < 0 or seconds == float("inf"):
        return "00:00"
    m, s = divmod(int(seconds), 60)
    h, m = divmod(m, 60)
    if h > 0:
        return f"{h:02d}:{m:02d}:{s:02d}"
    return f"{m:02d}:{s:02d}"


def generate_smooth_bar(
    current: int,
    total: int,
    length: int = 10,
    filled_char: str = "█",
    empty_char: str = "░"
) -> str:
    """
    High-Precision 8-Level Fractional Unicode Progress Bar.
    Renders sub-block characters [░, ▏, ▎, ▍, ▌, ▋, ▊, ▉, █] for ultra-smooth 1% progression.
    e.g. [███████▎░░] 73.2%
    """
    if length < 1:
        length = 10

    if not total or total <= 0:
        return f"{empty_char * length} 0.0%"

    fraction = min(max(current / total, 0.0), 1.0)
    percent = fraction * 100
    if fraction >= 1.0:
        return f"{filled_char * length} 100.0%"

    sub_blocks = [empty_char, "▏", "▎", "▍", "▌", "▋", "▊", "▉"]
    total_sub_units = int(fraction * length * 8)
    full_blocks = total_sub_units // 8
    sub_index = total_sub_units % 8

    bar = filled_char * full_blocks
    if full_blocks < length:
        bar += sub_blocks[sub_index]
        bar += empty_char * (length - full_blocks - 1)
    return f"{bar} {percent:.1f}%"


def generate_bar(
    current: int,
    total: int,
    length: int = 10,
    mascot: str = "🏃",
    filled_char: str = "▰",
    empty_char: str = "▱"
) -> str:
    """
    Generates a mascot visual progress bar with a runner emoji (🏃),
    e.g. ▰▰▰▰🏃▱▱▱▱▱ 40.0%.
    """
    if length < 1:
        length = 10

    track_len = max(length - 1, 0)
    if not total or total <= 0:
        bar = mascot + empty_char * track_len
        return f"{bar} 0.0%"

    fraction = min(max(current / total, 0.0), 1.0)
    percent = fraction * 100

    filled = min(int(fraction * length), track_len)
    empty = track_len - filled

    bar = (filled_char * filled) + mascot + (empty_char * empty)
    return f"{bar} {percent:.1f}%"


async def update_status_message(
    client,
    chat_id: int,
    message_id: int,
    task_id: str,
    action: str,
    current: int = 0,
    total: int = 0,
    start_time: float = None,
    file_name: str = "",
    force: bool = False,
    is_album: bool = False
):
    """
    Safely edits status message in chat, throttled to 5 seconds per task.
    Displays modern, transparent progress layouts tailored for Normal or Album mode.
    Handles Telegram FloodWait exceptions seamlessly.
    """
    if not message_id:
        return

    now = time.time()
    # Pre-check per-message/chat interval lightly before formatting strings
    if is_chat_flood_limited(chat_id):
        return

    # Calculate speed, elapsed & ETA
    speed_str = "0 B/s"
    eta_str = "00:00"
    if start_time and current > 0:
        elapsed = now - start_time
        if elapsed > 0:
            speed = current / elapsed
            speed_str = f"{format_size(int(speed))}/s"
            if total > current and speed > 0:
                eta = (total - current) / speed
                eta_str = format_time(eta)

    bar = generate_bar(current, total, length=10)
    curr_str = format_size(current)
    total_str = format_size(total) if total > 0 else "Unknown"

    display_name = file_name if len(file_name) <= 35 else file_name[:32] + "..."
    if not display_name:
        display_name = "Media File"
    safe_name = html.escape(display_name)

    mode_tag = "🎞 <b>Album Mode</b>" if is_album else "🎥 <b>Video Player</b>"
    text = (
        f"<blockquote>"
        f"⚡ <b>TIMEPASS LEECH</b> • {mode_tag}\n"
        f"📁 <code>{safe_name}</code>\n"
        f"📊 <code>{bar}</code>\n"
        f"💾 <b>{curr_str}</b> / {total_str} • ⚡ <b>{speed_str}</b> • ⏱ <b>{eta_str}</b>\n"
        f"🔄 {action}"
        f"</blockquote>"
    )

    buttons = []
    # Real-time telemetry badges
    info_row = []
    if speed_str and speed_str != "0 B/s":
        info_row.append(InlineKeyboardButton(f"⚡ {speed_str}", callback_data=f"hud:speed:{task_id}"))
    if eta_str and eta_str != "00:00":
        info_row.append(InlineKeyboardButton(f"⏱ {eta_str}", callback_data=f"hud:eta:{task_id}"))
    if curr_str and curr_str != "0 B":
        info_row.append(InlineKeyboardButton(f"💾 {curr_str}", callback_data=f"hud:size:{task_id}"))
    if info_row:
        buttons.append(info_row)

    buttons.append([InlineKeyboardButton("🛑 Cancel Task", callback_data=f"cancel:{task_id}")])
    reply_markup = InlineKeyboardMarkup(buttons) if InlineKeyboardMarkup and InlineKeyboardButton else None

    await safe_edit_status_text(
        client=client,
        chat_id=chat_id,
        message_id=message_id,
        text=text,
        reply_markup=reply_markup,
        force=force,
    )


async def update_album_pipeline_dashboard(
    client,
    chat_id: int,
    message_id: int,
    batch_id: str,
    total_files: int,
    completed_files: int,
    total_albums: int,
    uploaded_albums: int,
    current_dl: dict = None,
    current_up: dict = None,
    force: bool = False
):
    """
    Safely edits the single persistent Album Pipeline dashboard message in chat.
    Displays dual-track progress (concurrent upload and download), overall stats, and free disk.
    Throttled to prevent Telegram FloodWait.
    """
    from bot.core.cleaner import get_free_disk_gb

    if not message_id or is_chat_flood_limited(chat_id):
        return

    free_gb = get_free_disk_gb()

        # Upload section
    if current_up:
        alb_num = current_up.get("album_num", 1)
        alb_cnt = current_up.get("count", 1)
        alb_status = current_up.get("status", "Uploading media...")
        cb = current_up.get("current", 0)
        tb = current_up.get("total", 0)
        if tb > 0 and cb > 0:
            fn = current_up.get("file_name", "Media")
            if len(fn) > 28:
                fn = fn[:25] + "..."
            safe_fn = html.escape(fn)
            sp = current_up.get("speed_str", "N/A")
            bar = generate_bar(cb, tb, length=8)
            pct = (cb / tb * 100.0)
            up_text = (
                f"📤 <b>Uploading:</b> Album {alb_num}/{total_albums} • <code>{safe_fn}</code>\n"
                f"  └ <code>{bar}</code> {pct:.1f}% ({format_size(cb)} / {format_size(tb)}) • ⚡ {sp}"
            )
        else:
            up_text = f"📤 <b>Uploading:</b> Album {alb_num}/{total_albums} ({alb_cnt} videos) • <i>{alb_status}</i>"
    else:
        if uploaded_albums >= total_albums and total_albums > 0:
            up_text = "📤 <b>Uploading:</b> ✅ <i>All albums uploaded!</i>"
        else:
            up_text = "📤 <b>Uploading:</b> <i>Waiting for downloads...</i>"

    # Download section
    if current_dl:
        if isinstance(current_dl, dict) and "active_list" in current_dl:
            active_list = current_dl["active_list"]
            pack_tot = current_dl.get("chunk_total", len(active_list))
            completed_in_pack = current_dl.get("completed_in_pack", 0)
            lines = [f"📥 <b>Downloading:</b> Pack [{completed_in_pack}/{pack_tot}]"]
            if active_list:
                for dl_item in active_list[:4]:
                    fn = dl_item.get("file_name", "Media")
                    if len(fn) > 28:
                        fn = fn[:25] + "..."
                    safe_fn = html.escape(fn)
                    cb = dl_item.get("current", 0)
                    tb = dl_item.get("total", 0)
                    sp = dl_item.get("speed_str", "N/A")
                    eta = dl_item.get("eta_str", "00:00")
                    bar = generate_bar(cb, tb, length=8)
                    pct = (cb / tb * 100.0) if tb > 0 else 0.0
                    tot_s = format_size(tb) if tb > 0 else "..."
                    if tb > 0:
                        lines.append(
                            f"• <code>{safe_fn}</code>\n"
                            f"  └ <code>{bar}</code> {pct:.1f}% ({format_size(cb)} / {tot_s}) • ⚡ {sp}"
                        )
                    else:
                        lines.append(f"• <code>{safe_fn}</code> — <i>{sp}</i>")
            else:
                lines.append("• <i>Finalizing pack...</i>")
            dl_text = "\n".join(lines)
        else:
            file_name = current_dl.get("file_name", "Media")
            if len(file_name) > 30:
                file_name = file_name[:27] + "..."
            safe_name = html.escape(file_name)
            curr_b = current_dl.get("current", 0)
            tot_b = current_dl.get("total", 0)
            speed = current_dl.get("speed_str", "N/A")
            eta = current_dl.get("eta_str", "N/A")
            bar = generate_bar(curr_b, tot_b, length=8)
            pct = (curr_b / tot_b * 100.0) if tot_b > 0 else 0.0
            dl_text = (
                f"📥 <b>Downloading:</b> <code>{safe_name}</code>\n"
                f"  └ <code>{bar}</code> {pct:.1f}% ({format_size(curr_b)} / {format_size(tot_b)}) • ⚡ {speed} • ⏱ {eta}"
            )
    else:
        if completed_files >= total_files and total_files > 0:
            dl_text = "📥 <b>Downloading:</b> ✅ <i>All completed!</i>"
        else:
            dl_text = "📥 <b>Downloading:</b> <i>Preparing next pack...</i>"

    overall_pct = (completed_files / total_files * 100.0) if total_files > 0 else 0.0
    overall_bar = generate_bar(completed_files, total_files, length=10)

    text = (
        f"<blockquote>"
        f"🎬 <b>ALBUM PIPELINE</b> • <b>{completed_files}/{total_files} Done</b> ({overall_pct:.0f}%)\n"
        f"📊 <code>{overall_bar}</code>\n\n"
        f"{dl_text}\n\n"
        f"{up_text}\n\n"
        f"🎞 <b>Albums:</b> {uploaded_albums}/{total_albums} • 💾 <b>Disk:</b> {free_gb:.1f} GB Free"
        f"</blockquote>"
    )

    alb_buttons = [
        [
            InlineKeyboardButton(f"📊 {overall_pct:.0f}%", callback_data=f"hud:batch_prog:{batch_id}"),
            InlineKeyboardButton(f"💾 {free_gb:.1f} GB Free", callback_data=f"hud:batch_disk:{batch_id}"),
            InlineKeyboardButton(f"🎞 {uploaded_albums}/{total_albums}", callback_data=f"hud:batch_albs:{batch_id}")
        ],
        [InlineKeyboardButton("🛑 Cancel Entire Album", callback_data=f"cancel_batch:{batch_id}")]
    ]
    reply_markup = InlineKeyboardMarkup(alb_buttons) if InlineKeyboardMarkup and InlineKeyboardButton else None

    await safe_edit_status_text(
        client=client,
        chat_id=chat_id,
        message_id=message_id,
        text=text,
        reply_markup=reply_markup,
        force=force,
    )


def render_global_status_text(
    active_tasks: list,
    aria2_speed_bps: int = 0,
    page: int = 0,
    per_page: int = 6
) -> tuple[str, object]:
    """
    Renders a paginated MLTB-style global /status dashboard card with per-task progress bars,
    global Aria2 RPC throughput, and CPU/RAM/Disk telemetry.
    Returns (html_text, InlineKeyboardMarkup_or_None).
    """
    sys_info = ""
    try:
        import psutil
        from bot.core.cleaner import get_free_disk_gb
        cpu = psutil.cpu_percent(interval=None)
        mem = psutil.virtual_memory().percent
        free_gb = get_free_disk_gb()
        rpc_sp = f" | ⚡ RPC: <code>{format_size(aria2_speed_bps)}/s</code>" if aria2_speed_bps > 0 else ""
        sys_info = (
            f"\n\n⚙️ <b>CPU:</b> <code>{cpu}%</code> | <b>RAM:</b> <code>{mem}%</code> | "
            f"<b>Free:</b> <code>{free_gb:.1f} GB</code>{rpc_sp}"
        )
    except Exception:
        pass

    if not active_tasks:
        text = (
            "<blockquote>"
            "📭 <b>NO ACTIVE TASKS</b>\n"
            "All queues are clear. Send links to start downloading!"
            f"{sys_info}"
            "</blockquote>"
        )
        markup = InlineKeyboardMarkup([
            [InlineKeyboardButton("🔄 Refresh", callback_data="status:refresh:0")]
        ]) if InlineKeyboardMarkup and InlineKeyboardButton else None
        return text, markup

    total_tasks = len(active_tasks)
    total_pages = max(1, (total_tasks + per_page - 1) // per_page)
    page = max(0, min(page, total_pages - 1))
    start_idx = page * per_page
    slice_tasks = active_tasks[start_idx:start_idx + per_page]

    items = []
    for idx, t in enumerate(slice_tasks, start_idx + 1):
        fn = getattr(t, "file_name", "") or t.url.split("/")[-1][:30] or t.id[:8]
        if len(fn) > 30:
            fn = fn[:27] + "..."
        safe_fn = html.escape(fn)
        curr = getattr(t, "current_bytes", 0) or 0
        tot = getattr(t, "total_bytes", 0) or 0
        sp = getattr(t, "speed_bps", 0) or 0

        if tot > 0 and curr > 0:
            bar = generate_bar(curr, tot, length=8)
            sp_s = f"{format_size(int(sp))}/s" if sp > 0 else "N/A"
            items.append(
                f"<b>[{idx:02d}]</b> <code>{safe_fn}</code> • <i>{t.status}</i>\n"
                f"  └ <code>{bar}</code> ({format_size(curr)}/{format_size(tot)}) • ⚡ {sp_s}"
            )
        elif curr > 0:
            sp_s = f"{format_size(int(sp))}/s" if sp > 0 else "N/A"
            items.append(
                f"<b>[{idx:02d}]</b> <code>{safe_fn}</code> • <i>{t.status}</i>\n"
                f"  └ 💾 {format_size(curr)} • ⚡ {sp_s}"
            )
        else:
            items.append(f"<b>[{idx:02d}]</b> <code>{t.id[:8]}</code> — <i>{t.status}</i>\n  <code>{html.escape(t.url[:40])}</code>")

    page_badge = f" (Page {page + 1}/{total_pages})" if total_pages > 1 else ""
    text = (
        f"<blockquote>"
        f"📊 <b>ACTIVE QUEUE ({total_tasks} Tasks){page_badge}</b>\n\n"
        + "\n\n".join(items)
        + f"{sys_info}"
        f"</blockquote>"
    )

    buttons = []
    if total_pages > 1:
        nav_row = []
        if page > 0:
            nav_row.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"status:page:{page - 1}"))
        nav_row.append(InlineKeyboardButton("🔄 Refresh", callback_data=f"status:refresh:{page}"))
        if page + 1 < total_pages:
            nav_row.append(InlineKeyboardButton("Next ➡️", callback_data=f"status:page:{page + 1}"))
        buttons.append(nav_row)
    else:
        buttons.append([InlineKeyboardButton("🔄 Refresh", callback_data=f"status:refresh:{page}")])

    markup = InlineKeyboardMarkup(buttons) if InlineKeyboardMarkup and InlineKeyboardButton else None
    return text, markup
