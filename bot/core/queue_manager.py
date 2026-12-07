import re
import time
import shutil
import asyncio
import logging
import html
from urllib.parse import urlparse
from dataclasses import dataclass, field
from pathlib import Path
try:
    from pyrogram import enums
    from pyrogram.types import InlineKeyboardMarkup, InlineKeyboardButton
    from pyrogram.errors import FloodWait, MessageNotModified
    try:
        from pyrogram.errors import FloodPremiumWait
    except ImportError:
        class FloodPremiumWait(FloodWait):
            pass
    HTML_PARSE_MODE = enums.ParseMode.HTML
except ImportError:
    HTML_PARSE_MODE = None
    InlineKeyboardMarkup = None
    InlineKeyboardButton = None
    class FloodWait(Exception):
        value = 0
    class FloodPremiumWait(FloodWait):
        pass
    class MessageNotModified(Exception):
        pass
from bot.config import (
    MAX_CONCURRENT_TASKS,
    MAX_USER_TASKS,
    DOWNLOAD_DIR,
    TEMP_DIR,
    EXTRACT_DIR,
    MAX_SPLIT_SIZE_BYTES,
    ALBUM_CONCURRENT_DOWNLOADS
)
from bot.core.cleaner import remove_path, async_remove_path, get_free_disk_gb
from bot.core.progress import (
    update_status_message,
    update_album_pipeline_dashboard,
    send_live_draft,
    clear_live_draft,
    render_chat_draft_text,
    safe_edit_status_text,
    format_size,
    format_time
)
from bot.core.downloader import (
    download_direct_stream,
    download_m3u8_stream,
    download_ytdlp_media,
    download_gallery_dl,
    derive_filename
)
from bot.core.splitter import split_video_file
from bot.core.archive_manager import is_archive_file, async_extract_archive
from bot.core.uploader import upload_file, upload_photo_albums, upload_video_albums, upload_single_to_dump, deliver_dumped_album
from bot.core.telegram_manager import TelegramManager
from bot.extractors.manager import extract_media_link
from bot.database import get_user_settings, get_dump_channel
from bot.core.sorter import split_into_album_chunks

logger = logging.getLogger(__name__)


@dataclass
class DownloadTask:
    id: str
    user_id: int
    chat_id: int
    url: str
    status_msg_id: int
    batch_id: str
    status: str = "Queued"
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)
    error_msg: str = ""
    start_time: float = field(default_factory=time.time)
    file_name: str = ""
    current_bytes: int = 0
    total_bytes: int = 0
    speed_bps: float = 0.0
    archive_password: str | None = None


def _split_url_and_password(raw_url: str) -> tuple[str, str | None]:
    """
    Parses optional trailing '::password' on direct archive URLs while keeping
    host-managed '::password' intact for MediaFire / 1Fichier / SwissTransfer.
    """
    u = raw_url.strip()
    if "::" not in u:
        return u, None
    scheme_end = u.find("://")
    search_from = scheme_end + 3 if scheme_end != -1 else 0
    idx = u.rfind("::", search_from)
    if idx == -1:
        return u, None
    host = (urlparse(u[:idx]).hostname or "").lower()
    if any(h in host for h in ("mediafire.com", "1fichier.com", "swisstransfer.com")):
        return u, u[idx + 2:]
    return u[:idx], u[idx + 2:]


@dataclass
class BatchInfo:
    batch_id: str
    chat_id: int
    user_id: int
    total_count: int
    is_album: bool = False
    is_delivering: bool = False
    task_ids: list[str] = field(default_factory=list)
    done_count: int = 0
    failed_count: int = 0
    cancelled_count: int = 0
    failed_urls: list[tuple[str, str]] = field(default_factory=list)
    album_ready_items: list[tuple[Path, str, int]] = field(default_factory=list)
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)
    status_msg_id: int = 0
    user_msg_id: int = 0


def resolve_clean_title(media_info: dict, url: str) -> str:
    """Derives a clean, non-generic filename from media info or URL slug."""
    stream_url = media_info.get("url", "")
    title = media_info.get("title") or derive_filename(stream_url)
    generic_names = (
        "master.mp4", "extracted_media.mp4", "download.mp4", "video.mp4",
        "browser_media.mp4", "stream_video.mp4", "playlist.m3u8",
        "media_download.mp4", "general_video.mp4", "media_stream.mp4"
    )
    if title.lower() in generic_names:
        url_slug = [p for p in urlparse(url).path.split("/") if p and p not in ("v", "e", "d", "f", "watch", "file", "embed")]
        if url_slug:
            clean_slug = re.sub(r"[^\w\s\.\-]", "", url_slug[-1]).strip()
            if clean_slug:
                title = f"{clean_slug}.mp4"
    return derive_filename(title)


class QueueManager:
    def __init__(self):
        self.semaphore = asyncio.Semaphore(MAX_CONCURRENT_TASKS)
        self.queue = asyncio.Queue()
        self.tasks: dict[str, DownloadTask] = {}
        self.batches: dict[str, BatchInfo] = {}
        self.decision_futures: dict[str, asyncio.Future] = {}
        self._user_task_counts: dict[int, int] = {}
        self._active_chat_batches: dict[int, str] = {}
        self._workers: list[asyncio.Task] = []
        # Per-chat Ordered Delivery Sequencer & Draft Streaming UI coordinator
        self._delivery_queues: dict[int, list[tuple[int, int, str, float]]] = {}
        self._delivery_conds: dict[int, asyncio.Condition] = {}
        self._delivery_seq_counter: int = 0
        self._chat_draft_tasks: dict[int, asyncio.Task] = {}
        self._chat_draft_ids: dict[int, int] = {}
        self._chat_receipt_msgs: dict[int, int] = {}
        self._chat_active_album_batches: dict[int, dict[str, BatchInfo]] = {}
        self._chat_burst_reserved: set[int] = set()

    def _get_delivery_cond(self, chat_id: int) -> asyncio.Condition:
        if chat_id not in self._delivery_conds:
            self._delivery_conds[chat_id] = asyncio.Condition()
        return self._delivery_conds[chat_id]

    def has_active_chat_work(self, chat_id: int) -> bool:
        """Returns True if chat_id currently has active tasks or album batches running."""
        if self._chat_active_album_batches.get(chat_id):
            return True
        for t in self.tasks.values():
            if t.chat_id == chat_id and t.status not in ("Done", "Failed", "Cancelled"):
                return True
        return False

    def try_claim_chat_card(self, chat_id: int, user_msg_id: int) -> bool:
        """
        Synchronously claims the single UI card slot for a chat burst before any await.
        Returns True if this message should send the single Receipt/Status card;
        Returns False if another burst message already claimed it (attach silently).
        """
        if not isinstance(user_msg_id, int) or isinstance(user_msg_id, bool) or user_msg_id <= 0:
            return True
        if chat_id in self._chat_burst_reserved or self.has_active_chat_work(chat_id):
            return False
        self._chat_burst_reserved.add(chat_id)
        return True

    def _maybe_release_chat_card(self, chat_id: int):
        if not self.has_active_chat_work(chat_id):
            self._chat_burst_reserved.discard(chat_id)

    def get_status_snapshot(self) -> list:
        """Returns unified active DownloadTask list + active album batch snapshots for /status."""
        items = [t for t in self.tasks.values() if t.status not in ("Done", "Failed", "Cancelled")]
        for chat_map in self._chat_active_album_batches.values():
            for b in chat_map.values():
                live_dl = getattr(b, "_live_active_dls", None) or {}
                if live_dl:
                    for dl_item in live_dl.values():
                        items.append(DownloadTask(
                            id=b.batch_id,
                            user_id=b.user_id,
                            chat_id=b.chat_id,
                            url=dl_item.get("file_name", "Album Item"),
                            status_msg_id=b.status_msg_id,
                            batch_id=b.batch_id,
                            status=f"Album ({b.done_count}/{b.total_count})",
                            file_name=dl_item.get("file_name", "Media"),
                            current_bytes=dl_item.get("current", 0) or 0,
                            total_bytes=dl_item.get("total", 0) or 0,
                            speed_bps=0.0,
                        ))
                else:
                    items.append(DownloadTask(
                        id=b.batch_id,
                        user_id=b.user_id,
                        chat_id=b.chat_id,
                        url=f"Album ({b.done_count}/{b.total_count} Done)",
                        status_msg_id=b.status_msg_id,
                        batch_id=b.batch_id,
                        status="Album Pipeline",
                        file_name=f"Album Pack ({b.total_count} links)",
                        current_bytes=b.done_count,
                        total_bytes=b.total_count,
                    ))
        return items

    def register_delivery_order(self, chat_id: int, batch_id: str, user_msg_id: int = 0):
        """Registers a batch/post for strict message.id-ordered chat delivery without blocking parallel downloads."""
        if not isinstance(user_msg_id, int) or isinstance(user_msg_id, bool) or user_msg_id <= 0:
            return
        self._delivery_seq_counter += 1
        q = self._delivery_queues.setdefault(chat_id, [])
        if any(item[2] == batch_id for item in q):
            return
        q.append((user_msg_id, self._delivery_seq_counter, batch_id, time.monotonic()))
        q.sort(key=lambda x: (x[0], x[1]))

    async def wait_delivery_turn(self, chat_id: int, batch_id: str, cancel_event: asyncio.Event = None):
        """Waits until all earlier forwarded posts (lower user_msg_id) in this chat have finished delivering."""
        q = self._delivery_queues.get(chat_id)
        if not q:
            return
        entry = next((item for item in q if item[2] == batch_id), None)
        if entry is None:
            return

        # Brief 0.8s burst-collection grace from registration so 32 workers never beat an earlier message's parse
        age = time.monotonic() - entry[3]
        if age < 0.8:
            await asyncio.sleep(0.8 - age)

        cond = self._get_delivery_cond(chat_id)
        async with cond:
            while True:
                if cancel_event and cancel_event.is_set():
                    return
                q_now = self._delivery_queues.get(chat_id, [])
                if not q_now or not any(item[2] == batch_id for item in q_now):
                    return
                if q_now[0][2] == batch_id:
                    return
                try:
                    await asyncio.wait_for(cond.wait(), timeout=2.0)
                except asyncio.TimeoutError:
                    pass

    async def release_delivery_turn(self, chat_id: int, batch_id: str):
        """Releases delivery turn and wakes the next ordered post in chat_id."""
        q = self._delivery_queues.get(chat_id)
        if not q:
            return
        q[:] = [item for item in q if item[2] != batch_id]
        if not q:
            self._delivery_queues.pop(chat_id, None)
        cond = self._delivery_conds.get(chat_id)
        if cond is not None:
            async with cond:
                cond.notify_all()

    def ensure_chat_draft_ticker(self, client, chat_id: int):
        """Starts 1 lightweight send_message_draft live ticker per active private chat."""
        if not isinstance(chat_id, int) or isinstance(chat_id, bool) or chat_id <= 0:
            return
        if not hasattr(client, "send_message_draft"):
            return
        existing = self._chat_draft_tasks.get(chat_id)
        if existing and not existing.done():
            return
        if chat_id not in self._chat_draft_ids:
            self._chat_draft_ids[chat_id] = (abs(hash(f"draft:{chat_id}:{time.time()}")) % 1_900_000_000) + 1
        self._chat_draft_tasks[chat_id] = asyncio.create_task(self._chat_draft_loop(client, chat_id))

    async def _chat_draft_loop(self, client, chat_id: int):
        from bot.core.aria2_manager import aria2_manager
        draft_id = self._chat_draft_ids[chat_id]
        try:
            await asyncio.sleep(1.5)
            while self.has_active_chat_work(chat_id):
                chat_tasks = [t for t in self.tasks.values() if t.chat_id == chat_id]
                active_batches = list(self._chat_active_album_batches.get(chat_id, {}).values())
                aria2_sp = await aria2_manager.get_global_speed()
                text = render_chat_draft_text(chat_tasks, active_batches, aria2_speed_bps=aria2_sp)
                ok = await send_live_draft(client, chat_id, draft_id, text)
                if not ok:
                    break
                await asyncio.sleep(5.0)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.debug(f"Chat draft ticker ended for {chat_id}: {e}")
        finally:
            await clear_live_draft(client, chat_id, draft_id)
            self._chat_draft_tasks.pop(chat_id, None)

    async def _wait_for_active_chat_batch(self, chat_id: int, current_batch_id: str = None, cancel_event: asyncio.Event = None):
        """
        Delays delivery of single tasks if an album batch with >10 items is currently releasing chunks
        in this chat to prevent chunk interleaving. If an album has <=10 items, it delivers as a single
        atomic media group so no delay is ever applied.
        """
        active_batch_id = self._active_chat_batches.get(chat_id)
        if not active_batch_id or active_batch_id == current_batch_id:
            return

        active_batch = self.batches.get(active_batch_id)
        # If album has <= 10 items, it delivers as a single atomic media group - zero interleaving possible
        if active_batch and active_batch.total_count <= 10:
            return

        # While album is merely downloading, do not block single tasks from delivering
        if active_batch and not getattr(active_batch, "is_delivering", False):
            return

        logger.info(f"Chat {chat_id} has multi-chunk album batch {active_batch_id} currently delivering. Delaying delivery briefly to prevent interleaving.")
        wait_start = time.time()
        while self._active_chat_batches.get(chat_id) == active_batch_id and active_batch and getattr(active_batch, "is_delivering", False):
            # Short buffer: max 12 seconds instead of 300s
            if (cancel_event and cancel_event.is_set()) or (time.time() - wait_start > 12.0):
                break
            await asyncio.sleep(1.5)

    def get_user_active_count(self, user_id: int) -> int:
        return self._user_task_counts.get(user_id, 0)

    def register_batch(
        self,
        batch_id: str,
        chat_id: int,
        user_id: int,
        total_count: int,
        is_album: bool = False,
        status_msg_id: int = 0,
        user_msg_id: int = 0
    ) -> BatchInfo:
        batch = BatchInfo(
            batch_id=batch_id,
            chat_id=chat_id,
            user_id=user_id,
            total_count=total_count,
            is_album=is_album,
            status_msg_id=status_msg_id,
            user_msg_id=user_msg_id
        )
        self.batches[batch_id] = batch
        return batch

    def cancel_batch(self, batch_id: str) -> bool:
        batch = self.batches.get(batch_id)
        if batch and not batch.cancel_event.is_set():
            batch.cancel_event.set()
            for t_id in batch.task_ids:
                self.cancel_task(t_id)
            logger.info(f"Batch {batch_id} marked as cancelled.")
            return True
        return False

    async def enqueue_task(self, task: DownloadTask):
        self.tasks[task.id] = task
        self._user_task_counts[task.user_id] = self._user_task_counts.get(task.user_id, 0) + 1
        
        batch = self.batches.get(task.batch_id)
        if batch:
            batch.task_ids.append(task.id)

        await self.queue.put(task)
        logger.info(f"Task {task.id} enqueued for user {task.user_id}")

    async def _prompt_zip_choice(self, client, task: DownloadTask, filename: str, count: int) -> str:
        """Prompts user with inline buttons when a ZIP contains > 50 images."""
        fut = asyncio.get_running_loop().create_future()
        self.decision_futures[task.id] = fut

        keyboard = InlineKeyboardMarkup([
            [
                InlineKeyboardButton(f"🖼️ Images Only ({count})", callback_data=f"zipchoice:{task.id}:images"),
                InlineKeyboardButton("📦 ZIP File Only", callback_data=f"zipchoice:{task.id}:zip")
            ],
            [
                InlineKeyboardButton("✨ Send Both (ZIP + Images)", callback_data=f"zipchoice:{task.id}:both")
            ]
        ])

        try:
            prompt_msg = await client.send_message(
                chat_id=task.chat_id,
                text=(
                    f"📦 **Large Image Archive Detected!**\n"
                    f"File: `{filename}` contains **{count} images**.\n\n"
                    f"Kripya option choose karein ki aapko ye images kaise chahiye (60s timer):"
                ),
                reply_markup=keyboard
            )
        except Exception as e:
            logger.warning(f"Failed to send zip choice prompt: {e}")
            self.decision_futures.pop(task.id, None)
            return "both"

        choice = "both"
        try:
            choice = await asyncio.wait_for(fut, timeout=60.0)
        except asyncio.TimeoutError:
            try:
                await prompt_msg.edit_text(
                    f"⏰ **Timeout (60s):** Auto-selected **Both (ZIP + Images)** for `{filename}`."
                )
            except Exception:
                pass
        finally:
            self.decision_futures.pop(task.id, None)

        return choice

    def cancel_task(self, task_id: str) -> bool:
        task = self.tasks.get(task_id)
        if task and task.status not in ("Done", "Failed", "Cancelled"):
            task.status = "Cancelled"
            task.cancel_event.set()
            fut = self.decision_futures.pop(task_id, None)
            if fut and not fut.done():
                fut.cancel()
            logger.info(f"Task {task_id} marked as cancelled.")
            return True
        return False

    def cancel_all_for_user(self, user_id: int) -> int:
        cancelled_count = 0
        for task in self.tasks.values():
            if task.user_id == user_id and task.status not in ("Done", "Failed", "Cancelled"):
                task.status = "Cancelled"
                task.cancel_event.set()
                cancelled_count += 1
        for batch in self.batches.values():
            if batch.user_id == user_id and not batch.cancel_event.is_set():
                batch.cancel_event.set()
                cancelled_count += 1
        return cancelled_count

    async def start_workers(self, client, num_workers: int = MAX_CONCURRENT_TASKS):
        for i in range(num_workers):
            worker = asyncio.create_task(self._worker_loop(client, i + 1))
            self._workers.append(worker)
        logger.info(f"Started {num_workers} background queue workers.")

    async def _worker_loop(self, client, worker_id: int):
        while True:
            task: DownloadTask = await self.queue.get()
            try:
                if task.cancel_event.is_set():
                    task.status = "Cancelled"
                    await self._handle_task_completion(client, task, "Cancelled")
                    continue

                await self._process_task(client, task)

            except Exception as e:
                logger.error(f"Worker {worker_id} unhandled exception on task {task.id}: {e}", exc_info=True)
            finally:
                self.queue.task_done()

    async def _process_task(self, client, task: DownloadTask):
        task_dir = DOWNLOAD_DIR / task.id
        task_dir.mkdir(parents=True, exist_ok=True)
        downloaded_file = None
        user_settings = await get_user_settings(task.user_id)
        batch = self.batches.get(task.batch_id)
        is_album_mode = bool(batch and batch.is_album)

        try:
            self.ensure_chat_draft_ticker(client, task.chat_id)
            async with self.semaphore:
                # Step 1: Extraction
                task.status = "Extracting"
                if task.status_msg_id and task.chat_id not in self._chat_draft_tasks:
                    await update_status_message(
                        client=client,
                        chat_id=task.chat_id,
                        message_id=task.status_msg_id,
                        task_id=task.id,
                        action="🔍 Resolving media stream...",
                        file_name=task.url.split("/")[-1] or "Media Stream",
                        is_album=is_album_mode,
                        force=True
                    )

                clean_url, archive_password = _split_url_and_password(task.url)
                if archive_password:
                    task.archive_password = archive_password

                try:
                    media_info = await asyncio.wait_for(extract_media_link(clean_url), timeout=60.0)
                except asyncio.TimeoutError:
                    raise RuntimeError("Extraction timed out after 60s (host unresponsive).")

                if not media_info or not media_info.get("url"):
                    raise RuntimeError("No downloadable video or media stream could be extracted from page.")

                if task.cancel_event.is_set():
                    raise asyncio.CancelledError()

                stream_url = media_info["url"]
                stream_type = media_info.get("type", "direct")
                title = resolve_clean_title(media_info, clean_url)
                task.file_name = title
                headers = media_info.get("headers", {})

                # Step 2: Download
                task.status = "Downloading"
                target_path = task_dir / title
                start_dl_time = time.time()

                async def dl_progress(current, total):
                    if task.cancel_event.is_set():
                        raise asyncio.CancelledError()
                    elapsed = max(0.01, time.time() - start_dl_time)
                    task.current_bytes = current
                    task.total_bytes = total
                    task.speed_bps = current / elapsed if current > 0 else 0.0
                    action_text = "📥 Downloading video for album..." if is_album_mode else "📥 Downloading media stream..."
                    if task.status_msg_id and task.chat_id not in self._chat_draft_tasks:
                        await update_status_message(
                            client=client,
                            chat_id=task.chat_id,
                            message_id=task.status_msg_id,
                            task_id=task.id,
                            action=action_text,
                            current=current,
                            total=total,
                            start_time=start_dl_time,
                            file_name=title,
                            is_album=is_album_mode
                        )

                if stream_type == "gallery":
                    gallery_res = await download_gallery_dl(
                        url=stream_url,
                        target_dir=task_dir / "gallery",
                        progress_callback=dl_progress,
                        cancel_event=task.cancel_event
                    )
                    if not gallery_res.get("success"):
                        raise RuntimeError("Gallery download completed with no media files.")
                elif stream_type == "ytdlp":
                    downloaded_file = await download_ytdlp_media(
                        url=stream_url,
                        target_path=target_path.with_suffix(".mp4"),
                        headers=headers,
                        progress_callback=dl_progress,
                        cancel_event=task.cancel_event
                    )
                elif stream_type == "m3u8":
                    downloaded_file = await download_m3u8_stream(
                        m3u8_url=stream_url,
                        target_path=target_path.with_suffix(".mp4"),
                        headers=headers,
                        progress_callback=dl_progress,
                        cancel_event=task.cancel_event
                    )
                else:
                    downloaded_file = await download_direct_stream(
                        url=stream_url,
                        target_path=target_path,
                        headers=headers,
                        progress_callback=dl_progress,
                        cancel_event=task.cancel_event
                    )

            # self.semaphore released before splitting / delivery turn waiting / uploading
            if stream_type == "gallery":
                await self.wait_delivery_turn(task.chat_id, task.batch_id, task.cancel_event)
                await self._wait_for_active_chat_batch(task.chat_id, task.batch_id, task.cancel_event)
                task.status = "Uploading Gallery"
                if gallery_res["images"]:
                    await upload_photo_albums(client, task.chat_id, gallery_res["images"])
                for vid in gallery_res["videos"]:
                    if task.cancel_event.is_set():
                        raise asyncio.CancelledError()
                    await upload_file(
                        client=client,
                        chat_id=task.chat_id,
                        file_path=vid,
                        caption=f"🎬 `{vid.name}`",
                        custom_thumb=user_settings.get("custom_thumb")
                    )
                for other_f in gallery_res["others"]:
                    if task.cancel_event.is_set():
                        raise asyncio.CancelledError()
                    await upload_file(
                        client=client,
                        chat_id=task.chat_id,
                        file_path=other_f,
                        caption=f"📎 `{other_f.name}`",
                        as_document=True
                    )
                task.status = "Done"
                await self._handle_task_completion(client, task, "Done")
                return

            if task.cancel_event.is_set():
                raise asyncio.CancelledError()

            # Step 3: Handle Archive files (.zip, .rar, .7z, split & password archives)
            if user_settings.get("auto_extract_zip", True) and is_archive_file(downloaded_file):
                task.status = "Extracting Archive"
                await update_status_message(
                    client=client,
                    chat_id=task.chat_id,
                    message_id=task.status_msg_id,
                    task_id=task.id,
                    action="📦 Extracting media from archive...",
                    force=True
                )

                archive_result = await async_extract_archive(
                    downloaded_file, task.id, password=task.archive_password
                )

                if archive_result["is_encrypted"]:
                    await client.send_message(
                        chat_id=task.chat_id,
                        text=f"⚠️ **Note:** `{downloaded_file.name}` is password-protected. Uploading as raw archive document (Tip: append `::password` to link to auto-extract)."
                    )
                elif archive_result["success"] and (archive_result["videos"] or archive_result["images"]):
                    img_count = len(archive_result["images"])
                    choice = "images"  # default for <= 50 images

                    if img_count > 50:
                        choice = await self._prompt_zip_choice(
                            client, task, downloaded_file.name, img_count
                        )

                    await self.wait_delivery_turn(task.chat_id, task.batch_id, task.cancel_event)
                    await self._wait_for_active_chat_batch(task.chat_id, task.batch_id, task.cancel_event)
                    task.status = "Uploading Media"

                    # 1. Send raw Archive file if user chose 'zip' or 'both'
                    if choice in ("zip", "both"):
                        await upload_file(
                            client=client,
                            chat_id=task.chat_id,
                            file_path=downloaded_file,
                            caption=f"📦 `{downloaded_file.name}`",
                            as_document=True
                        )

                    # 2. Send Extracted Images as Albums if user chose 'images' or 'both'
                    if choice in ("images", "both") and archive_result["images"]:
                        await upload_photo_albums(client, task.chat_id, archive_result["images"])

                    # 3. Always send any videos found in archive
                    for vid in archive_result["videos"]:
                        if task.cancel_event.is_set():
                            raise asyncio.CancelledError()
                        await upload_file(
                            client=client,
                            chat_id=task.chat_id,
                            file_path=vid,
                            caption=f"🎥 `{vid.name}`",
                            custom_thumb=user_settings.get("custom_thumb")
                        )

                    await async_remove_path(archive_result["extract_path"])
                    task.status = "Done"
                    await self._handle_task_completion(client, task, "Done")
                    return

            # Step 4: Video Splitting Check (1.95 GiB standard / 3.90 GiB with Premium Hybrid User session)
            if not downloaded_file.exists():
                raise FileNotFoundError(f"Downloaded media file not found: {downloaded_file.name}")

            dump_channel = await get_dump_channel()
            split_limit = TelegramManager.get_effective_split_limit(task.chat_id, dump_channel)
            parts_to_upload = [downloaded_file]
            if downloaded_file.stat().st_size > split_limit:
                limit_gb = split_limit / (1024 ** 3)
                task.status = "Splitting"
                await update_status_message(
                    client=client,
                    chat_id=task.chat_id,
                    message_id=task.status_msg_id,
                    task_id=task.id,
                    action=f"✂ File > {limit_gb:.2f}GB. Splitting into parts...",
                    force=True
                )
                parts_to_upload = await split_video_file(downloaded_file, split_limit)
                # Free disk space immediately by removing original oversized file if split succeeded
                if len(parts_to_upload) > 1 and downloaded_file not in parts_to_upload:
                    try:
                        downloaded_file.unlink(missing_ok=True)
                        logger.info(f"Unlinked original oversized file {downloaded_file.name} to free disk space.")
                    except Exception as e:
                        logger.debug(f"Could not unlink original file {downloaded_file}: {e}")

            batch = self.batches.get(task.batch_id)
            if batch and batch.is_album:
                task.status = "Ready for Album"
                file_size = downloaded_file.stat().st_size if downloaded_file.exists() else 0
                file_name = downloaded_file.name
                caption = user_settings.get("custom_caption") or f"🎬 `{file_name}`"
                album_dir = DOWNLOAD_DIR / f"album_{batch.batch_id}"
                album_dir.mkdir(parents=True, exist_ok=True)
                for part in parts_to_upload:
                    dest_path = album_dir / part.name
                    if dest_path.exists():
                        dest_path = album_dir / f"{task.id[:6]}_{part.name}"
                    if part.exists():
                        shutil.move(str(part), str(dest_path))
                        batch.album_ready_items.append((dest_path, caption, task.status_msg_id))
                await update_status_message(
                    client=client,
                    chat_id=task.chat_id,
                    message_id=task.status_msg_id,
                    task_id=task.id,
                    action="✅ Download Complete! ⏳ Bundling into Video Album...",
                    current=file_size,
                    total=file_size,
                    file_name=file_name,
                    is_album=True,
                    force=True
                )
                await self._handle_task_completion(client, task, "Done")
                return

            # Step 5: Ordered Uploading
            await self.wait_delivery_turn(task.chat_id, task.batch_id, task.cancel_event)
            await self._wait_for_active_chat_batch(task.chat_id, task.batch_id, task.cancel_event)
            task.status = "Uploading"
            for part in parts_to_upload:
                if task.cancel_event.is_set():
                    raise asyncio.CancelledError()

                part_size = part.stat().st_size
                start_up_time = time.time()

                async def up_progress(current, total):
                    if task.cancel_event.is_set():
                        raise asyncio.CancelledError()
                    elapsed = max(0.01, time.time() - start_up_time)
                    task.file_name = part.name
                    task.current_bytes = current
                    task.total_bytes = total or part_size
                    task.speed_bps = current / elapsed if current > 0 else 0.0
                    if task.status_msg_id and task.chat_id not in self._chat_draft_tasks:
                        await update_status_message(
                            client=client,
                            chat_id=task.chat_id,
                            message_id=task.status_msg_id,
                            task_id=task.id,
                            action="📤 Uploading Video Player to Telegram...",
                            current=current,
                            total=total or part_size,
                            start_time=start_up_time,
                            file_name=part.name,
                            is_album=False
                        )

                caption = user_settings.get("custom_caption") or f"🎬 `{part.name}`"
                if (
                    part_size > MAX_SPLIT_SIZE_BYTES
                    and dump_channel
                    and TelegramManager.is_premium_user
                    and task.chat_id > 0
                ):
                    # Upload 2GB-4GB file via Premium User session to Dump Channel, then relay to private chat
                    dumped = await upload_single_to_dump(
                        client=client,
                        dump_chat_id=dump_channel,
                        file_path=part,
                        caption=caption,
                        custom_thumb=user_settings.get("custom_thumb"),
                        progress_callback=up_progress
                    )
                    await deliver_dumped_album(
                        client=client,
                        target_chat_id=task.chat_id,
                        dump_chat_id=dump_channel,
                        dumped_items=[dumped]
                    )
                else:
                    await upload_file(
                        client=client,
                        chat_id=task.chat_id,
                        file_path=part,
                        caption=caption,
                        custom_thumb=user_settings.get("custom_thumb"),
                        progress_callback=up_progress
                    )

            task.status = "Done"
            await self._handle_task_completion(client, task, "Done")

        except asyncio.CancelledError:
            task.status = "Cancelled"
            await self._handle_task_completion(client, task, "Cancelled")

        except Exception as e:
            logger.error(f"Task {task.id} failed: {e}")
            task.status = "Failed"
            task.error_msg = str(e)
            await self._handle_task_completion(client, task, "Failed")

        finally:
            await async_remove_path(task_dir)

    async def _handle_task_completion(self, client, task: DownloadTask, outcome: str):
        # Decrement user task count
        curr = self._user_task_counts.get(task.user_id, 1)
        self._user_task_counts[task.user_id] = max(0, curr - 1)

        batch = self.batches.get(task.batch_id)

        # Update individual task status message: Delete upon success so chat stays clean
        if task.status_msg_id:
            for attempt in range(3):
                try:
                    if outcome == "Done":
                        if not (batch and batch.is_album):
                            await client.delete_messages(
                                chat_id=task.chat_id,
                                message_ids=task.status_msg_id
                            )
                    elif outcome == "Cancelled":
                        await safe_edit_status_text(
                            client=client,
                            chat_id=task.chat_id,
                            message_id=task.status_msg_id,
                            text=f"<blockquote>🚫 <b>Task Cancelled</b>\n🔗 <code>{task.url}</code></blockquote>",
                            force=True,
                        )
                    else:
                        await safe_edit_status_text(
                            client=client,
                            chat_id=task.chat_id,
                            message_id=task.status_msg_id,
                            text=f"<blockquote>❌ <b>Task Failed</b>\n🔗 <code>{task.url}</code>\n<b>Reason:</b> <code>{task.error_msg}</code></blockquote>",
                            force=True,
                        )
                    break  # Success
                except (FloodWait, FloodPremiumWait) as fw:
                    wait_s = int(getattr(fw, "value", 5) * 1.2) + 1
                    logger.warning(f"FloodWait updating task status ({task.id}): sleeping {wait_s}s")
                    await asyncio.sleep(wait_s)
                except (MessageNotModified, Exception) as e:
                    logger.debug(f"Could not update final task status for {task.id}: {e}")
                    break

        # Batch progress check
        if not batch:
            await self.release_delivery_turn(task.chat_id, task.batch_id)
            self._maybe_release_chat_card(task.chat_id)
            return

        if outcome == "Done":
            batch.done_count += 1
        elif outcome == "Cancelled":
            batch.cancelled_count += 1
        else:
            batch.failed_count += 1
            batch.failed_urls.append((task.url, task.error_msg))

        # Check if entire batch is complete
        total_processed = batch.done_count + batch.failed_count + batch.cancelled_count
        if total_processed >= batch.total_count:
            try:
                if batch.is_album and batch.album_ready_items:
                    user_settings = await get_user_settings(batch.user_id)
                    album_videos = [(item[0], item[1]) for item in batch.album_ready_items]
                    try:
                        await upload_video_albums(
                            client=client,
                            chat_id=batch.chat_id,
                            video_items=album_videos,
                            custom_thumb=user_settings.get("custom_thumb")
                        )
                    except Exception as e:
                        logger.error(f"Failed to upload album batch {batch.batch_id}: {e}")
                    finally:
                        # Clean up album status messages and folder
                        for _, _, s_id in batch.album_ready_items:
                            if s_id:
                                try:
                                    await client.delete_messages(chat_id=batch.chat_id, message_ids=s_id)
                                except Exception:
                                    pass
                        album_dir = DOWNLOAD_DIR / f"album_{batch.batch_id}"
                        await async_remove_path(album_dir)
                        batch.album_ready_items.clear()

                # Auto-delete source link message for single/batch downloads upon 100% success
                if not batch.is_album:
                    if batch.done_count > 0 and batch.failed_count == 0 and batch.cancelled_count == 0 and batch.user_msg_id:
                        try:
                            u_set = await get_user_settings(batch.user_id)
                            if u_set.get("auto_delete_link", True):
                                await client.delete_messages(chat_id=batch.chat_id, message_ids=batch.user_msg_id)
                                batch.user_msg_id = 0
                        except Exception as de:
                            logger.debug(f"Could not delete user source message: {de}")

                await self._send_batch_summary(client, batch)
            finally:
                await self.release_delivery_turn(batch.chat_id, batch.batch_id)
                self._maybe_release_chat_card(batch.chat_id)

    async def process_album_pipeline(self, client, batch: BatchInfo, urls: list[str], status_msg_id: int):
        """
        Executes an album job using Double-Buffered Pipelining (Producer-Consumer):
        - Chunks links into packs of up to 10 (Telegram max media group).
        - Chunk N downloads while Chunk N-1 uploads concurrently, doubling throughput.
        - Wipes uploaded video files immediately after upload to conserve disk.
        - Dynamic disk guard: pauses next download if disk space < 5GB until upload clears.
        - Single unified dashboard message with throttled updates.
        - Safe pagination of completion summary.
        """
        batch.status_msg_id = status_msg_id
        total_files = len(urls)
        # Option A: Smart mathematically balanced album chunks (no orphan 1-file chunk)
        chunks = split_into_album_chunks(urls, max_size=10, min_size=2)
        total_albums = len(chunks)
        user_settings = await get_user_settings(batch.user_id)
        # Option B: Check if high-speed Dump Channel relay is configured
        dump_channel = await get_dump_channel()

        # Track user task load & register batch for live draft UI
        curr_load = self._user_task_counts.get(batch.user_id, 0)
        self._user_task_counts[batch.user_id] = curr_load + total_files
        self._chat_active_album_batches.setdefault(batch.chat_id, {})[batch.batch_id] = batch
        self.ensure_chat_draft_ticker(client, batch.chat_id)

        completed_files = 0
        uploaded_albums = 0
        current_dl_info = None
        current_up_info = None
        last_milestone_bucket = -1

        async def refresh_dashboard(force: bool = False):
            nonlocal last_milestone_bucket
            if not status_msg_id:
                return
            # When send_message_draft is actively streaming in private chat, skip editMessageText spam
            if batch.chat_id in self._chat_draft_tasks:
                return
            pct_now = int((completed_files / max(1, total_files)) * 100)
            bucket = pct_now // 25
            if not force and bucket <= last_milestone_bucket:
                return
            last_milestone_bucket = max(last_milestone_bucket, bucket)
            try:
                await update_album_pipeline_dashboard(
                    client=client,
                    chat_id=batch.chat_id,
                    message_id=status_msg_id,
                    batch_id=batch.batch_id,
                    total_files=total_files,
                    completed_files=completed_files,
                    total_albums=total_albums,
                    uploaded_albums=uploaded_albums,
                    current_dl=current_dl_info,
                    current_up=current_up_info,
                    force=force
                )
            except Exception as e:
                logger.debug(f"Failed to refresh album dashboard: {e}")

        current_upload_task = None
        prev_chunk_dir = None

        try:
            for chunk_idx, chunk_urls in enumerate(chunks):
                if batch.cancel_event.is_set():
                    logger.info(f"Album pipeline {batch.batch_id} cancelled.")
                    break

                # 1. Dynamic Disk Guard: If free disk < 5GB and an upload is active, wait for it
                if get_free_disk_gb() < 5.0 and current_upload_task and not current_upload_task.done():
                    logger.info("Free disk < 5GB. Pausing next chunk download until current upload clears disk.")
                    await current_upload_task
                    if prev_chunk_dir:
                        await async_remove_path(prev_chunk_dir)
                        prev_chunk_dir = None

                # 2. Download Chunk chunk_idx sharing global bounded worker pool (prevents 60-stream burst saturation)
                chunk_dir = DOWNLOAD_DIR / f"album_{batch.batch_id}_chunk_{chunk_idx}"
                chunk_dir.mkdir(parents=True, exist_ok=True)
                downloaded_items = []
                active_dls = {}
                active_ups = getattr(batch, "_live_active_ups", None)
                if active_ups is None:
                    active_ups = {}
                    batch._live_active_ups = active_ups
                batch._live_active_dls = active_dls
                dl_semaphore = self.semaphore
                dl_lock = asyncio.Lock()

                async def process_item(item_idx: int, url: str):
                    nonlocal completed_files, current_dl_info
                    if batch.cancel_event.is_set():
                        return

                    album_parts = []
                    try:
                        async with dl_semaphore:
                            if batch.cancel_event.is_set():
                                return

                            # Minimal micro-stagger (0.05s) just to prevent exact millisecond socket collisions
                            stagger = 0.05 * (item_idx % ALBUM_CONCURRENT_DOWNLOADS)
                            if stagger > 0:
                                await asyncio.sleep(stagger)
                                if batch.cancel_event.is_set():
                                    return

                            async with dl_lock:
                                active_dls[item_idx] = {
                                    "file_name": "Resolving stream...",
                                    "current": 0,
                                    "total": 0,
                                    "speed_str": "N/A",
                                    "eta_str": "00:00",
                                    "item_num": item_idx + 1,
                                    "chunk_total": len(chunk_urls)
                                }
                                current_dl_info = {
                                    "active_list": list(active_dls.values()),
                                    "completed_in_pack": len(downloaded_items),
                                    "chunk_total": len(chunk_urls)
                                }
                            await refresh_dashboard(force=True)

                            # Fast-Fail 45s extraction timeout: prevents dead/unresponsive hosts from freezing the queue
                            try:
                                media_info = await asyncio.wait_for(extract_media_link(url), timeout=45.0)
                            except asyncio.TimeoutError:
                                raise RuntimeError("Extraction timed out after 45s (host unresponsive).")

                            if not media_info or not media_info.get("url"):
                                raise RuntimeError("Could not resolve video stream from page.")

                            if batch.cancel_event.is_set():
                                raise asyncio.CancelledError()

                            stream_url = media_info["url"]
                            stream_type = media_info.get("type", "direct")
                            title = resolve_clean_title(media_info, url)
                            headers = media_info.get("headers", {})
                            target_path = chunk_dir / f"{item_idx + 1:02d}_{title}"
                            start_dl_time = time.time()

                            async def dl_progress(current, total):
                                if batch.cancel_event.is_set():
                                    raise asyncio.CancelledError()
                                nonlocal current_dl_info
                                now = time.time()
                                elapsed = now - start_dl_time
                                sp_str = "N/A"
                                et_str = "00:00"
                                if elapsed > 0 and current > 0:
                                    sp = current / elapsed
                                    sp_str = f"{format_size(int(sp))}/s"
                                    if total > current:
                                        et_str = format_time((total - current) / sp)
                                async with dl_lock:
                                    active_dls[item_idx] = {
                                        "file_name": title,
                                        "current": current,
                                        "total": total,
                                        "speed_str": sp_str,
                                        "eta_str": et_str,
                                        "item_num": item_idx + 1,
                                        "chunk_total": len(chunk_urls)
                                    }
                                    current_dl_info = {
                                        "active_list": list(active_dls.values()),
                                        "completed_in_pack": len(downloaded_items),
                                        "chunk_total": len(chunk_urls)
                                    }
                                await refresh_dashboard()

                            if stream_type == "ytdlp":
                                dl_file = await download_ytdlp_media(
                                    url=stream_url,
                                    target_path=target_path.with_suffix(".mp4"),
                                    headers=headers,
                                    progress_callback=dl_progress,
                                    cancel_event=batch.cancel_event
                                )
                            elif stream_type == "m3u8":
                                dl_file = await download_m3u8_stream(
                                    m3u8_url=stream_url,
                                    target_path=target_path.with_suffix(".mp4"),
                                    headers=headers,
                                    progress_callback=dl_progress,
                                    cancel_event=batch.cancel_event
                                )
                            else:
                                dl_file = await download_direct_stream(
                                    url=stream_url,
                                    target_path=target_path,
                                    headers=headers,
                                    progress_callback=dl_progress,
                                    cancel_event=batch.cancel_event
                                )

                            # Ensure album items exceeding effective Telegram limit are split safely
                            album_split_limit = TelegramManager.get_effective_split_limit(batch.chat_id, dump_channel)
                            album_parts = [dl_file]
                            if dl_file.exists() and dl_file.stat().st_size > album_split_limit:
                                logger.info(f"Album item {dl_file.name} exceeds {album_split_limit} bytes. Splitting...")
                                split_parts = await split_video_file(dl_file, album_split_limit)
                                if len(split_parts) > 1 and dl_file not in split_parts:
                                    dl_file.unlink(missing_ok=True)
                                album_parts = split_parts

                            async with dl_lock:
                                active_dls.pop(item_idx, None)
                                current_dl_info = {
                                    "active_list": list(active_dls.values()),
                                    "completed_in_pack": len(downloaded_items),
                                    "chunk_total": len(chunk_urls)
                                }
                            await refresh_dashboard(force=True)

                        # --- dl_semaphore is released here! Next download begins immediately ---

                        chunk_start = sum(len(c) for c in chunks[:chunk_idx])
                        global_idx = chunk_start + item_idx + 1

                        for part_idx, sub_part in enumerate(album_parts, 1):
                            if len(album_parts) > 1:
                                badge = f"[{global_idx:02d}/{total_files:02d} Part {part_idx}/{len(album_parts)}]"
                            else:
                                badge = f"[{global_idx:02d}/{total_files:02d}]"

                            custom_cap = user_settings.get("custom_caption")
                            if custom_cap:
                                part_caption = f"🎬 `{badge}` {custom_cap}"
                            else:
                                part_caption = f"🎬 `{badge}` `{sub_part.name}`"

                            # Option B (Dump Relay Mode): Upload immediately and clear local disk
                            if dump_channel:
                                try:
                                    start_up_time = time.time()
                                    async def dump_progress(curr, tot):
                                        if batch.cancel_event.is_set():
                                            raise asyncio.CancelledError()
                                        nonlocal current_up_info
                                        now = time.time()
                                        elapsed = now - start_up_time
                                        sp = 0.0
                                        sp_str = "N/A"
                                        if elapsed > 0 and curr > 0:
                                            sp = curr / elapsed
                                            sp_str = f"{format_size(int(sp))}/s"
                                        up_entry = {
                                            "file_name": sub_part.name,
                                            "current": curr,
                                            "total": tot,
                                            "speed_str": sp_str,
                                            "speed_bps": int(sp),
                                            "album_num": chunk_idx + 1,
                                            "count": len(chunk_urls),
                                            "status": f"Relaying to Dump [{global_idx}/{total_files}]"
                                        }
                                        active_ups[sub_part.name] = up_entry
                                        current_up_info = up_entry
                                        await refresh_dashboard()

                                    dump_info = await upload_single_to_dump(
                                        client=client,
                                        dump_chat_id=dump_channel,
                                        file_path=sub_part,
                                        caption=part_caption,
                                        custom_thumb=user_settings.get("custom_thumb"),
                                        progress_callback=dump_progress
                                    )
                                    async with dl_lock:
                                        downloaded_items.append((dump_info, part_caption, item_idx))
                                except Exception as dump_err:
                                    logger.warning(f"Dump relay failed for {sub_part.name} ({dump_err}), keeping local file...")
                                    async with dl_lock:
                                        downloaded_items.append((sub_part, part_caption, item_idx))
                                finally:
                                    active_ups.pop(sub_part.name, None)
                                    current_up_info = next(iter(active_ups.values()), None)
                            else:
                                # Option A: Keep local file for double-buffered album batching
                                async with dl_lock:
                                    downloaded_items.append((sub_part, part_caption, item_idx))

                        async with dl_lock:
                            batch.done_count += 1

                    except asyncio.CancelledError:
                        batch.cancelled_count += 1
                    except Exception as e:
                        logger.error(f"Failed to process {url} in album batch: {e}")
                        batch.failed_count += 1
                        batch.failed_urls.append((url, str(e)))
                    finally:
                        async with dl_lock:
                            active_dls.pop(item_idx, None)
                            completed_files += 1
                            current_dl_info = {
                                "active_list": list(active_dls.values()),
                                "completed_in_pack": len(downloaded_items),
                                "chunk_total": len(chunk_urls)
                            }
                        await refresh_dashboard(force=True)

                await asyncio.gather(*(process_item(i, u) for i, u in enumerate(chunk_urls)))

                current_dl_info = None
                await refresh_dashboard(force=True)

                if batch.cancel_event.is_set():
                    break

                # Sort downloaded items back to exact natural sequence order
                downloaded_items.sort(key=lambda x: x[2])
                chunk_ready_items = [(f, cap) for f, cap, _ in downloaded_items]

                # 3. If previous upload is still running, wait for it before launching next upload
                if current_upload_task:
                    await current_upload_task
                    if prev_chunk_dir:
                        remove_path(prev_chunk_dir)
                        prev_chunk_dir = None

                # 4. Launch concurrent upload of this chunk (pipelined)
                if chunk_ready_items:
                    async def run_chunk_upload(items, alb_idx, c_dir):
                        nonlocal current_up_info, uploaded_albums
                        if alb_idx == 0:
                            await self.wait_delivery_turn(batch.chat_id, batch.batch_id, batch.cancel_event)

                        # For multi-chunk albums (>10 links), briefly mark delivery in progress so single tasks wait a moment
                        if total_files > 10:
                            self._active_chat_batches[batch.chat_id] = batch.batch_id
                            batch.is_delivering = True

                        current_up_info = {
                            "album_num": alb_idx + 1,
                            "count": len(items),
                            "status": "Transmitting video album to Telegram..."
                        }
                        await refresh_dashboard(force=True)
                        try:
                            # Partition items: Option B (server dumped dicts) and Option A (local Path files)
                            dumped_list = [item[0] for item in items if isinstance(item[0], dict)]
                            local_files = [(item[0], item[1]) for item in items if isinstance(item[0], Path) and item[0].exists()]

                            if dump_channel and dumped_list:
                                await deliver_dumped_album(
                                    client=client,
                                    target_chat_id=batch.chat_id,
                                    dump_chat_id=dump_channel,
                                    dumped_items=dumped_list
                                )

                            if local_files:
                                await upload_video_albums(
                                    client=client,
                                    chat_id=batch.chat_id,
                                    video_items=local_files,
                                    custom_thumb=user_settings.get("custom_thumb"),
                                    chunk_size=10
                                )

                            uploaded_albums += 1
                        except Exception as ex:
                            logger.error(f"Error uploading video album {alb_idx + 1}: {ex}")
                        finally:
                            if total_files > 10:
                                batch.is_delivering = False
                            current_up_info = None
                            await async_remove_path(c_dir)
                            await refresh_dashboard(force=True)

                    prev_chunk_dir = chunk_dir
                    current_upload_task = asyncio.create_task(
                        run_chunk_upload(chunk_ready_items, chunk_idx, chunk_dir)
                    )
                else:
                    await async_remove_path(chunk_dir)

            # Wait for final upload to complete
            if current_upload_task:
                await current_upload_task
                if prev_chunk_dir:
                    await async_remove_path(prev_chunk_dir)
                    prev_chunk_dir = None

        finally:
            # Release ordered delivery turn so subsequent forwarded posts proceed immediately
            await self.release_delivery_turn(batch.chat_id, batch.batch_id)
            chat_alb_map = self._chat_active_album_batches.get(batch.chat_id)
            if chat_alb_map is not None:
                chat_alb_map.pop(batch.batch_id, None)
                if not chat_alb_map:
                    self._chat_active_album_batches.pop(batch.chat_id, None)

            # Release chat-level active batch reservation and reset delivery status
            if self._active_chat_batches.get(batch.chat_id) == batch.batch_id:
                self._active_chat_batches.pop(batch.chat_id, None)
            batch.is_delivering = False

            # Decrement user task load
            curr_load = self._user_task_counts.get(batch.user_id, 0)
            self._user_task_counts[batch.user_id] = max(0, curr_load - total_files)

            # Clean any remaining temp directories for this batch
            for p in DOWNLOAD_DIR.glob(f"album_{batch.batch_id}_*"):
                await async_remove_path(p)

            # Finish dashboard message
            if status_msg_id:
                if batch.cancel_event.is_set():
                    for attempt in range(3):
                        try:
                            await client.edit_message_text(
                                chat_id=batch.chat_id,
                                message_id=status_msg_id,
                                text=f"<blockquote>🚫 <b>Album Batch Cancelled</b>\n🆔 <code>{batch.batch_id[:8]}</code></blockquote>"
                            )
                            break
                        except (FloodWait, FloodPremiumWait) as fw:
                            wait_s = int(getattr(fw, "value", 5) * 1.2) + 1
                            await asyncio.sleep(wait_s)
                        except Exception:
                            break
                else:
                    try:
                        await client.delete_messages(chat_id=batch.chat_id, message_ids=status_msg_id)
                    except Exception:
                        pass

            if not batch.cancel_event.is_set():
                # Auto-delete user link message for album upon 100% success
                if batch.done_count > 0 and batch.failed_count == 0 and batch.cancelled_count == 0 and batch.user_msg_id:
                    try:
                        u_set = await get_user_settings(batch.user_id)
                        if u_set.get("auto_delete_link", True):
                            await client.delete_messages(chat_id=batch.chat_id, message_ids=batch.user_msg_id)
                            batch.user_msg_id = 0
                    except Exception as de:
                        logger.debug(f"Could not delete user album source message: {de}")

            await self._send_batch_summary(client, batch)
            self._maybe_release_chat_card(batch.chat_id)

    async def _send_batch_summary(self, client, batch: BatchInfo):
        # If everything finished cleanly with no failures, keep chat clean (no summary spam)
        if batch.failed_count == 0 and batch.cancelled_count == 0:
            self.batches.pop(batch.batch_id, None)
            return

        header = [
            "<blockquote>🏁 <b>Batch Processing Report</b>",
            f"✅ <b>Finished:</b> {batch.done_count}",
            f"❌ <b>Failed:</b> {batch.failed_count}",
            f"🚫 <b>Cancelled:</b> {batch.cancelled_count}"
        ]

        messages_to_send = []
        current_chunk = list(header)
        current_length = sum(len(line) + 1 for line in current_chunk)

        if batch.failed_urls:
            current_chunk.append("\n<b>Failed Links:</b>")
            current_length += 16
            for url, err in batch.failed_urls:
                safe_url = html.escape(str(url))
                safe_err = html.escape(str(err).replace("\n", " ")[:60])
                line = f"• <code>{safe_url}</code> — <i>{safe_err}</i>"
                if current_length + len(line) + 1 > 3500:
                    current_chunk.append("</blockquote>")
                    messages_to_send.append("\n".join(current_chunk))
                    current_chunk = [f"<blockquote><b>Failed Links (Continued):</b>\n{line}"]
                    current_length = len(current_chunk[0])
                else:
                    current_chunk.append(line)
                    current_length += len(line) + 1

        if current_chunk:
            if not current_chunk[-1].endswith("</blockquote>"):
                current_chunk.append("</blockquote>")
            messages_to_send.append("\n".join(current_chunk))

        for msg_text in messages_to_send:
            for attempt in range(3):
                try:
                    send_kwargs = dict(chat_id=batch.chat_id, text=msg_text)
                    if HTML_PARSE_MODE:
                        send_kwargs["parse_mode"] = HTML_PARSE_MODE
                    await client.send_message(**send_kwargs)
                    await asyncio.sleep(0.5)
                    break
                except (FloodWait, FloodPremiumWait) as fw:
                    wait_s = int(getattr(fw, "value", 5) * 1.2) + 1
                    logger.warning(f"FloodWait in batch summary send: sleeping {wait_s}s")
                    await asyncio.sleep(wait_s)
                except Exception as e:
                    logger.error(f"Failed to send batch summary chunk for {batch.batch_id}: {e}")
                    break

        self.batches.pop(batch.batch_id, None)


# Global singleton instance
queue_manager = QueueManager()
