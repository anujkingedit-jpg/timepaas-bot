import asyncio
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from bot.core.parallel_upload import apply_parallel_upload_patch, _read_chunk_at
from bot.core.progress import (
    FloodWait,
    _CHAT_FLOOD_UNTIL,
    _CHAT_LAST_EDIT_TIME,
    _LAST_DRAFT_TEXT,
    _LAST_DRAFT_TIME,
    _LAST_MESSAGE_TEXT,
    _DRAFT_UNSUPPORTED_CHATS,
    clear_live_draft,
    is_chat_flood_limited,
    render_chat_draft_text,
    safe_edit_status_text,
    send_live_draft,
)
from bot.core.queue_manager import BatchInfo, DownloadTask, QueueManager


class TestBurstAndSpeedUpgrades(unittest.TestCase):

    def test_parallel_upload_patch_and_chunk_reader(self):
        patched = apply_parallel_upload_patch()
        # Returns True when pyrogram is installed, or False cleanly if absent
        self.assertIsInstance(patched, bool)

        # Verify positional chunk reader works accurately on current OS
        with tempfile.NamedTemporaryFile(delete=False) as tf:
            tf.write(b"0123456789ABCDEF")
            tpath = Path(tf.name)
        try:
            fd = __import__("os").open(str(tpath), __import__("os").O_RDONLY | getattr(__import__("os"), "O_BINARY", 0))
            lock = threading.Lock()
            try:
                self.assertEqual(_read_chunk_at(fd, 4, 0, lock), b"0123")
                self.assertEqual(_read_chunk_at(fd, 4, 10, lock), b"ABCD")
            finally:
                __import__("os").close(fd)
        finally:
            tpath.unlink(missing_ok=True)

    def test_floodwait_shield_non_blocking_and_text_diff(self):
        async def run_test():
            chat_id = 555001
            _CHAT_FLOOD_UNTIL.pop(chat_id, None)
            _CHAT_LAST_EDIT_TIME.pop(chat_id, None)
            _LAST_MESSAGE_TEXT.pop(f"{chat_id}:10", None)

            client = MagicMock()
            client.edit_message_text = AsyncMock()

            # 1. First edit goes through
            ok1 = await safe_edit_status_text(client, chat_id, 10, "Hello 10%")
            self.assertTrue(ok1)
            self.assertEqual(client.edit_message_text.call_count, 1)

            # 2. Identical text skips API call via text-diff guard (even after resetting pacer)
            _CHAT_LAST_EDIT_TIME[chat_id] = 0.0
            ok2 = await safe_edit_status_text(client, chat_id, 10, "Hello 10%")
            self.assertFalse(ok2)
            self.assertEqual(client.edit_message_text.call_count, 1)

            # 3. Rapid back-to-back edit within 1.5s pacer skips cleanly
            _CHAT_LAST_EDIT_TIME[chat_id] = time.time()
            ok3 = await safe_edit_status_text(client, chat_id, 10, "Hello 20%")
            self.assertFalse(ok3)
            self.assertEqual(client.edit_message_text.call_count, 1)

            # 4. FloodWait sets chat-wide cooldown and returns immediately (non-blocking!)
            _CHAT_LAST_EDIT_TIME[chat_id] = 0.0
            fw_err = FloodWait(12)
            client.edit_message_text = AsyncMock(side_effect=fw_err)
            t0 = time.monotonic()
            ok4 = await safe_edit_status_text(client, chat_id, 10, "Hello 30%")
            elapsed = time.monotonic() - t0
            self.assertFalse(ok4)
            self.assertLess(elapsed, 0.5, "FloodWait Shield must never block downloads/uploads")
            self.assertTrue(is_chat_flood_limited(chat_id))

            # 5. Subsequent calls skip without touching API while under cooldown
            client.edit_message_text.reset_mock()
            ok5 = await safe_edit_status_text(client, chat_id, 11, "Another msg")
            self.assertFalse(ok5)
            self.assertEqual(client.edit_message_text.call_count, 0)

        asyncio.run(run_test())

    def test_live_draft_streaming_and_classic_ui_preservation(self):
        async def run_test():
            chat_id = 555002
            _CHAT_FLOOD_UNTIL.pop(chat_id, None)
            _LAST_DRAFT_TIME.pop(chat_id, None)
            _DRAFT_UNSUPPORTED_CHATS.discard(chat_id)
            _LAST_DRAFT_TEXT.pop(f"{chat_id}:777", None)

            client = MagicMock()
            client.send_message_draft = AsyncMock(return_value=True)

            tasks = [
                DownloadTask(
                    id="t1",
                    user_id=1,
                    chat_id=chat_id,
                    url="https://example.com/v.mp4",
                    status_msg_id=0,
                    batch_id="b1",
                    status="Downloading",
                    file_name="ep01.mp4",
                    current_bytes=50 * 1024 * 1024,
                    total_bytes=100 * 1024 * 1024,
                    speed_bps=10 * 1024 * 1024,
                )
            ]
            draft_text = render_chat_draft_text(tasks, [], aria2_speed_bps=0)
            self.assertIn("<blockquote>", draft_text)
            self.assertNotIn("<blockquote expandable", draft_text)
            self.assertIn("🏃", draft_text)  # Preserves mascot bar as requested

            ok = await send_live_draft(client, chat_id, 777, draft_text, force=True)
            self.assertTrue(ok)
            self.assertTrue(client.send_message_draft.called)

            await clear_live_draft(client, chat_id, 777)
            self.assertEqual(client.send_message_draft.call_count, 1)
            self.assertNotIn(f"{chat_id}:777", _LAST_DRAFT_TEXT)

            # Also verify batch _live_active_ups upload progress renders cleanly in live draft
            mock_batch = MagicMock()
            mock_batch.total_count = 3
            mock_batch.done_count = 1
            mock_batch.failed_count = 0
            mock_batch.cancelled_count = 0
            mock_batch._live_active_dls = {}
            mock_batch._live_active_ups = {
                "part02.mp4": {
                    "file_name": "part02.mp4",
                    "current": 40 * 1024 * 1024,
                    "total": 100 * 1024 * 1024,
                    "speed_str": "12.5 MB/s",
                    "speed_bps": 12_500_000,
                }
            }
            up_draft = render_chat_draft_text([], [mock_batch], aria2_speed_bps=0)
            self.assertIn("📤", up_draft)
            self.assertIn("part02.mp4", up_draft)
            self.assertIn("12.5 MB/s", up_draft)

        asyncio.run(run_test())

    def test_burst_single_card_and_ordered_delivery_gate(self):
        async def run_test():
            qm = QueueManager()
            chat_id = 666001

            # Only the 1st forwarded message claims a UI card; subsequent 14 attach silently
            self.assertTrue(qm.try_claim_chat_card(chat_id, 101))
            for mid in range(102, 116):
                self.assertFalse(qm.try_claim_chat_card(chat_id, mid))

            # Register delivery order OUT OF ORDER (103, 101, 102) as 32 async workers might
            qm.register_delivery_order(chat_id, "b103", 103)
            qm.register_delivery_order(chat_id, "b101", 101)
            qm.register_delivery_order(chat_id, "b102", 102)

            # Force registration timestamps past 0.8s grace window for fast test execution
            qm._delivery_queues[chat_id] = [
                (uid, seq, bid, time.monotonic() - 2.0)
                for uid, seq, bid, _ in qm._delivery_queues[chat_id]
            ]

            delivered_order = []

            async def worker(bid, finish_dl_delay):
                await asyncio.sleep(finish_dl_delay)
                await qm.wait_delivery_turn(chat_id, bid)
                try:
                    delivered_order.append(bid)
                finally:
                    await qm.release_delivery_turn(chat_id, bid)

            # b103 finishes downloading fastest, b101 slowest -> must still deliver 101 -> 102 -> 103
            await asyncio.gather(
                worker("b103", 0.01),
                worker("b102", 0.03),
                worker("b101", 0.08),
            )
            self.assertEqual(delivered_order, ["b101", "b102", "b103"])

        asyncio.run(run_test())

    def test_15_forwarded_posts_burst_accepted_without_limit_drop(self):
        async def run_test():
            from bot.handlers.message_parser import process_submitted_urls
            from bot.core.queue_manager import queue_manager

            client = MagicMock()
            client.send_message_draft = AsyncMock(return_value=True)
            chat_id = 777123
            queue_manager._chat_burst_reserved.discard(chat_id)
            queue_manager._delivery_queues.pop(chat_id, None)

            created_cards = []

            async def fake_reply(text, reply_markup=None):
                m = MagicMock()
                m.id = 9000 + len(created_cards)
                created_cards.append(text)
                return m

            with patch("bot.handlers.message_parser.queue_manager.enqueue_task", new_callable=AsyncMock) as mock_enq, \
                 patch("bot.handlers.message_parser.queue_manager.process_album_pipeline", new_callable=AsyncMock) as mock_alb:
                for idx in range(15):
                    msg = MagicMock()
                    msg.id = 200 + idx
                    msg.chat.id = chat_id
                    msg.from_user.id = chat_id
                    msg.reply_text = AsyncMock(side_effect=fake_reply)
                    # Mix 15-link, 10-link, and 1-link forwarded posts (>120 total links)
                    if idx % 3 == 0:
                        urls = " ".join(f"https://host{idx}.com/v{j}.mp4" for j in range(15))
                    elif idx % 3 == 1:
                        urls = " ".join(f"https://host{idx}.com/v{j}.mp4" for j in range(10))
                    else:
                        urls = f"https://host{idx}.com/single.mp4"
                    await process_submitted_urls(client, msg, urls, is_album=None)

                # All 15 posts accepted without hitting 100-link rejection
                self.assertEqual(mock_enq.call_count + mock_alb.call_count, 15)
                # Only 1 Receipt/Status card created instead of 15 separate cards!
                self.assertEqual(len(created_cards), 1)
                self.assertEqual(
                    [x[0] for x in queue_manager._delivery_queues.get(chat_id, [])],
                    list(range(200, 215)),
                )

            # Cleanup test state
            queue_manager._chat_burst_reserved.discard(chat_id)
            queue_manager._delivery_queues.pop(chat_id, None)
            queue_manager._user_task_counts.pop(chat_id, None)
            queue_manager.batches.clear()

        asyncio.run(run_test())

    def test_semaphore_released_before_wait_delivery_turn_no_deadlock(self):
        """
        Regression test: single tasks waiting in wait_delivery_turn() MUST NOT hold
        queue_manager.semaphore, otherwise an earlier album batch waiting to acquire
        queue_manager.semaphore for downloads deadlocks permanently.
        """
        async def run_test():
            import tempfile
            from pathlib import Path

            qm = QueueManager()
            qm.semaphore = asyncio.Semaphore(1)
            chat_id = 888001

            qm.register_delivery_order(chat_id, "album_b1", 10)
            qm.register_delivery_order(chat_id, "single_b2", 11)
            qm._delivery_queues[chat_id] = [
                (uid, seq, bid, time.monotonic() - 2.0)
                for uid, seq, bid, _ in qm._delivery_queues[chat_id]
            ]

            with tempfile.TemporaryDirectory() as tmpdir:
                sample_file = Path(tmpdir) / "clip.mp4"
                sample_file.write_bytes(b"video-data")

                t2 = DownloadTask(
                    id="single_t2",
                    user_id=1,
                    chat_id=chat_id,
                    url="https://example.com/clip.mp4",
                    status_msg_id=0,
                    batch_id="single_b2",
                )
                qm.tasks[t2.id] = t2

                client = MagicMock()
                client.delete_messages = AsyncMock()

                events = []

                async def earlier_album_worker():
                    # Wait briefly until single_t2 enters wait_delivery_turn
                    for _ in range(50):
                        if "single_waiting" in events:
                            break
                        await asyncio.sleep(0.01)
                    # Must be able to acquire qm.semaphore (not held by waiting single_t2!)
                    await asyncio.wait_for(qm.semaphore.acquire(), timeout=1.0)
                    try:
                        events.append("album_downloaded")
                    finally:
                        qm.semaphore.release()
                    await qm.release_delivery_turn(chat_id, "album_b1")
                    events.append("album_released")

                async def fake_wait_turn(cid, bid, cancel_event=None):
                    events.append("single_waiting")
                    await QueueManager.wait_delivery_turn(qm, cid, bid, cancel_event)

                with patch("bot.core.queue_manager.get_user_settings", new_callable=AsyncMock, return_value={}), \
                     patch("bot.core.queue_manager.extract_media_link", new_callable=AsyncMock, return_value={"url": "https://cdn.example.com/clip.mp4", "type": "direct"}), \
                     patch("bot.core.queue_manager.download_direct_stream", new_callable=AsyncMock, return_value=sample_file), \
                     patch("bot.core.queue_manager.get_dump_channel", new_callable=AsyncMock, return_value=None), \
                     patch("bot.core.queue_manager.upload_file", new_callable=AsyncMock), \
                     patch("bot.core.queue_manager.async_remove_path", new_callable=AsyncMock), \
                     patch.object(qm, "ensure_chat_draft_ticker", return_value=None), \
                     patch.object(qm, "wait_delivery_turn", side_effect=fake_wait_turn):
                    await asyncio.wait_for(
                        asyncio.gather(qm._process_task(client, t2), earlier_album_worker()),
                        timeout=3.0,
                    )

                self.assertEqual(events, ["single_waiting", "album_downloaded", "album_released"])
                self.assertEqual(t2.status, "Done")

        asyncio.run(run_test())

    def test_big_upload_cap_and_session_recovery(self):
        from bot.core.uploader import _UPLOAD_SEMAPHORE
        from bot.core.parallel_upload import _get_big_upload_sem

        # Preserves uploader semaphore invariant expected by existing suite
        self.assertEqual(_UPLOAD_SEMAPHORE._value, 4)

        async def run_test():
            sem = _get_big_upload_sem()
            self.assertEqual(sem._value, 2)

        asyncio.run(run_test())


if __name__ == "__main__":
    unittest.main()
