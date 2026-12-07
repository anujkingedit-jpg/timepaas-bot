import time
import asyncio
import html
import logging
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

# Track last edit timestamp, concurrency lock, per-chat FloodWait cooldown & text-diff cache
_LAST_UPDATE_TIMES = {}
_MESSAGE_LOCKS = {}
_CHAT_FLOOD_UNTIL: dict[int, float] = {}
_CHAT_LAST_EDIT_TIME: dict[int, float] = {}
_LAST_MESSAGE_TEXT: dict[str, str] = {}
_LAST_DRAFT_TEXT: dict[str, str] = {}
_LAST_DRAFT_TIME: dict[int, float] = {}
_DRAFT_UNSUPPORTED_CHATS: set[int] = set()

# Minimum global spacing between non-draft editMessageText calls inside the same chat
_CHAT_GLOBAL_EDIT_GAP = 1.5
# Minimum interval between send_message_draft updates per chat
_DRAFT_MIN_INTERVAL = 4.5


def is_chat_flood_limited(chat_id: int) -> bool:
    """Returns True if chat_id is currently under an active FloodWait cooldown."""
    return time.time() < _CHAT_FLOOD_UNTIL.get(chat_id, 0.0)


def register_chat_flood_wait(chat_id: int, wait_seconds: float):
    """Records a non-blocking chat-wide FloodWait cooldown window."""
    until = time.time() + max(1.0, float(wait_seconds)) + 2.0
    prev = _CHAT_FLOOD_UNTIL.get(chat_id, 0.0)
    if until > prev:
        _CHAT_FLOOD_UNTIL[chat_id] = until


def _markup_sig(reply_markup) -> str:
    if reply_markup is None:
        return ""
    try:
        rows = getattr(reply_markup, "inline_keyboard", None) or []
        return "|".join(
            ",".join(f"{b.text}:{getattr(b, 'callback_data', '')}" for b in row)
            for row in rows
        )
    except Exception:
        return repr(reply_markup)


async def safe_edit_status_text(
    client,
    chat_id: int,
    message_id: int,
    text: str,
    reply_markup=None,
    force: bool = False,
) -> bool:
    """
    FloodWait Shielded message editor for progress/status messages:
    1. Per-chat FloodWait cooldown -> instantly skips without blocking downloads/uploads.
    2. Per-chat global edit pacer -> enforces minimum gap across all tasks in the same chat.
    3. Text-diff guard -> skips identical payloads before hitting Telegram API.
    """
    if not message_id:
        return False

    now = time.time()
    if is_chat_flood_limited(chat_id):
        return False

    msg_key = f"{chat_id}:{message_id}"
    payload_sig = f"{text}\n__MK__{_markup_sig(reply_markup)}"
    if _LAST_MESSAGE_TEXT.get(msg_key) == payload_sig:
        return False

    min_chat_gap = 0.8 if force else _CHAT_GLOBAL_EDIT_GAP
    if now - _CHAT_LAST_EDIT_TIME.get(chat_id, 0.0) < min_chat_gap:
        return False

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
        wait_s = float(getattr(e, "value", 5) or 5)
        logger.warning(f"FloodWait Shield triggered on chat {chat_id} (msg {message_id}): cooling down {wait_s:.0f}s (non-blocking)")
        register_chat_flood_wait(chat_id, wait_s)
        _LAST_UPDATE_TIMES[msg_key] = time.time() + wait_s + 2.0
        return False
    except Exception as e:
        logger.debug(f"safe_edit_status_text skipped ({chat_id}:{message_id}): {e}")
        return False


async def send_live_draft(
    client,
    chat_id: int,
    draft_id: int,
    text: str,
    force: bool = False,
) -> bool:
    """
    Streams live progress via Bot API 9.3/9.5 send_message_draft (zero editMessageText spam).
    Protected by FloodWait Shield, interval throttle, and text-diff guard.
    Returns False if unsupported or throttled so callers can safely skip or fall back to milestones.
    """
    if not isinstance(chat_id, int) or chat_id <= 0:
        return False
    if chat_id in _DRAFT_UNSUPPORTED_CHATS or not hasattr(client, "send_message_draft"):
        return False
    if is_chat_flood_limited(chat_id):
        return False

    now = time.time()
    min_gap = 1.5 if force else _DRAFT_MIN_INTERVAL
    if now - _LAST_DRAFT_TIME.get(chat_id, 0.0) < min_gap:
        return True  # Still supported, just throttled cleanly

    draft_key = f"{chat_id}:{draft_id}"
    if not force and _LAST_DRAFT_TEXT.get(draft_key) == text:
        return True

    _LAST_DRAFT_TIME[chat_id] = now
    try:
        kwargs = dict(
            chat_id=chat_id,
            draft_id=draft_id,
            text=text,
            can_stop=True,
        )
        if HTML_PARSE_MODE:
            kwargs["parse_mode"] = HTML_PARSE_MODE
        await client.send_message_draft(**kwargs)
        _LAST_DRAFT_TEXT[draft_key] = text
        return True
    except (FloodWait, FloodPremiumWait) as e:
        wait_s = float(getattr(e, "value", 5) or 5)
        logger.warning(f"FloodWait in send_live_draft on chat {chat_id}: cooling down {wait_s:.0f}s (non-blocking)")
        register_chat_flood_wait(chat_id, wait_s)
        return False
    except Exception as e:
        err_l = str(e).lower()
        if any(k in err_l for k in ("method", "not implemented", "invalid", "unsupported", "draft", "bad request")):
            logger.debug(f"Disabling send_message_draft for chat {chat_id} ({e}); falling back to milestone edits.")
            _DRAFT_UNSUPPORTED_CHATS.add(chat_id)
        return False


async def clear_live_draft(client, chat_id: int, draft_id: int):
    """Clears cached draft state upon pipeline completion.

    Telegram automatically dismisses live message drafts when the bot sends a final
    message/album or after a short timeout; sending empty text (``""``) triggers
    Kurigram's ``"Thinking..."`` placeholder, so we intentionally avoid it.
    """
    draft_key = f"{chat_id}:{draft_id}"
    _LAST_DRAFT_TEXT.pop(draft_key, None)


def _get_msg_lock(chat_id: int, message_id: int) -> asyncio.Lock:
    """Returns an async Lock per Telegram message to prevent simultaneous edit_message_text races."""
    key = f"{chat_id}:{message_id}"
    if key not in _MESSAGE_LOCKS:
        _MESSAGE_LOCKS[key] = asyncio.Lock()
    return _MESSAGE_LOCKS[key]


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
    msg_key = f"{chat_id}:{message_id}"
    async with _get_msg_lock(chat_id, message_id):
        if is_chat_flood_limited(chat_id):
            return

        now = time.time()
        last_time = _LAST_UPDATE_TIMES.get(msg_key, 0)
        min_interval = 1.5 if force else PROGRESS_UPDATE_INTERVAL

        if now - last_time < min_interval:
            return

        _LAST_UPDATE_TIMES[msg_key] = now

        # Calculate speed, elapsed & ETA
        speed_str = "0 B/s"
        eta_str = "00:00"
        elapsed_str = "00:00"
        if start_time and current > 0:
            elapsed = now - start_time
            if elapsed > 0:
                elapsed_str = format_time(elapsed)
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

    msg_key = f"{chat_id}:{message_id}"
    async with _get_msg_lock(chat_id, message_id):
        if is_chat_flood_limited(chat_id):
            return

        now = time.time()
        last_time = _LAST_UPDATE_TIMES.get(msg_key, 0)
        min_interval = 2.0 if force else PROGRESS_UPDATE_INTERVAL

        if now - last_time < min_interval:
            return

        _LAST_UPDATE_TIMES[msg_key] = now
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


def render_chat_draft_text(
    chat_tasks: list,
    active_batches: list,
    aria2_speed_bps: int = 0,
) -> str:
    """
    Renders a compact, live streaming draft summary for Bot API 9.3/9.5 send_message_draft.
    Keeps classic <blockquote> + generate_bar styling while avoiding editMessageText spam.
    """
    from bot.core.cleaner import get_free_disk_gb

    total_items = 0
    done_items = 0
    total_posts = len(active_batches)
    active_lines = []
    total_speed = aria2_speed_bps

    for b in active_batches:
        total_items += getattr(b, "total_count", 0)
        done_items += getattr(b, "done_count", 0) + getattr(b, "failed_count", 0) + getattr(b, "cancelled_count", 0)
        live_up = getattr(b, "_live_active_ups", None) or {}
        for item in list(live_up.values())[:2]:
            fn = item.get("file_name", "Media")
            if len(fn) > 26:
                fn = fn[:23] + "..."
            cb = item.get("current", 0) or 0
            tb = item.get("total", 0) or 0
            sp = item.get("speed_str", "N/A")
            sp_bps = item.get("speed_bps", 0) or 0
            if sp_bps > 0:
                total_speed += int(sp_bps)
            if tb > 0:
                bar = generate_bar(cb, tb, length=8)
                active_lines.append(f"• 📤 <code>{html.escape(fn)}</code>\n  └ <code>{bar}</code> ⚡ {sp}")
            else:
                active_lines.append(f"• 📤 <code>{html.escape(fn)}</code> — <i>{sp}</i>")

        live_dl = getattr(b, "_live_active_dls", None) or {}
        for item in list(live_dl.values())[:3]:
            fn = item.get("file_name", "Media")
            if len(fn) > 26:
                fn = fn[:23] + "..."
            cb = item.get("current", 0) or 0
            tb = item.get("total", 0) or 0
            sp = item.get("speed_str", "N/A")
            if tb > 0:
                bar = generate_bar(cb, tb, length=8)
                active_lines.append(f"• 📥 <code>{html.escape(fn)}</code>\n  └ <code>{bar}</code> ⚡ {sp}")
            else:
                active_lines.append(f"• 📥 <code>{html.escape(fn)}</code> — <i>{sp}</i>")

    for t in chat_tasks:
        if t.status not in ("Done", "Failed", "Cancelled"):
            total_items += 1
            sp_v = getattr(t, "speed_bps", 0) or 0
            if sp_v > 0:
                total_speed += int(sp_v)
            if len(active_lines) < 4:
                fn = getattr(t, "file_name", "") or t.url.split("/")[-1][:26] or t.id[:8]
                if len(fn) > 26:
                    fn = fn[:23] + "..."
                cb = getattr(t, "current_bytes", 0) or 0
                tb = getattr(t, "total_bytes", 0) or 0
                sp_s = f"{format_size(int(sp_v))}/s" if sp_v > 0 else t.status
                icon = "📤" if "Upload" in (t.status or "") else "📥"
                if tb > 0 and cb > 0:
                    bar = generate_bar(cb, tb, length=8)
                    active_lines.append(f"• {icon} <code>{html.escape(fn)}</code>\n  └ <code>{bar}</code> ⚡ {sp_s}")
                else:
                    active_lines.append(f"• {icon} <code>{html.escape(fn)}</code> — <i>{t.status}</i>")
        else:
            total_items += 1
            done_items += 1

    pct = (done_items / total_items * 100.0) if total_items > 0 else 0.0
    overall_bar = generate_bar(done_items, max(1, total_items), length=10)
    free_gb = get_free_disk_gb()
    sp_badge = f" • ⚡ <b>{format_size(int(total_speed))}/s</b>" if total_speed > 0 else ""

    body = "\n".join(active_lines[:4]) if active_lines else "⏳ <i>Processing queue...</i>"
    return (
        f"<blockquote>"
        f"⚡ <b>TIMEPASS LIVE PIPELINE</b> • <b>{done_items}/{total_items}</b> ({pct:.0f}%)\n"
        f"📊 <code>{overall_bar}</code>\n"
        f"📦 <b>Posts Active:</b> {total_posts}{sp_badge} • 💾 <b>{free_gb:.1f} GB Free</b>\n\n"
        f"{body}\n\n"
        f"<i>Send /status anytime for full queue details</i>"
        f"</blockquote>"
    )
