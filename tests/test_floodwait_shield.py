import asyncio
import time
import unittest
from unittest.mock import AsyncMock, MagicMock

from bot.core.progress import (
    FloodWait,
    _CHAT_FLOOD_STRIKES,
    _CHAT_FLOOD_UNTIL,
    _CHAT_LAST_EDIT_TIME,
    _CHAT_LAST_STRIKE_AT,
    _CHAT_RECOVERY_UNTIL,
    _LAST_MESSAGE_TEXT,
    _LAST_UPDATE_TIMES,
    clear_message_tracking,
    is_chat_flood_limited,
    is_chat_in_recovery,
    register_chat_flood_wait,
    safe_edit_status_text,
    safe_reply_text,
    wait_for_chat_flood_cooldown,
)


class FloodWaitShieldTests(unittest.TestCase):
    def setUp(self):
        self.chat_ids = [991001, 991002, 991003, 991004, 991005]
        for cid in self.chat_ids:
            _CHAT_FLOOD_UNTIL.pop(cid, None)
            _CHAT_FLOOD_STRIKES.pop(cid, None)
            _CHAT_LAST_STRIKE_AT.pop(cid, None)
            _CHAT_RECOVERY_UNTIL.pop(cid, None)
            _CHAT_LAST_EDIT_TIME.pop(cid, None)
            clear_message_tracking(cid, 10)
            clear_message_tracking(cid, 11)
            clear_message_tracking(cid, 12)

    def test_safe_edit_non_blocking_cooldown_and_text_diff(self):
        async def run_test():
            cid = 991001
            client = MagicMock()
            client.edit_message_text = AsyncMock(return_value=True)

            # 1. First edit goes through
            ok1 = await safe_edit_status_text(client, cid, 10, "<b>Progress 10%</b>", force=True)
            self.assertTrue(ok1)
            self.assertEqual(client.edit_message_text.call_count, 1)

            # 2. Exact duplicate text skipped even if intervals reset
            _CHAT_LAST_EDIT_TIME[cid] = 0.0
            _LAST_UPDATE_TIMES[f"{cid}:10"] = 0.0
            ok2 = await safe_edit_status_text(client, cid, 10, "<b>Progress 10%</b>", force=True)
            self.assertFalse(ok2)
            self.assertEqual(client.edit_message_text.call_count, 1)

            # 3. FloodWait sets non-blocking cooldown and returns immediately without sleeping 20s
            try:
                fw_exc = FloodWait(20)
            except TypeError:
                fw_exc = FloodWait()
                fw_exc.value = 20

            client.edit_message_text = AsyncMock(side_effect=fw_exc)
            t0 = time.monotonic()
            ok3 = await safe_edit_status_text(client, cid, 10, "<b>Progress 50%</b>", force=True)
            elapsed = time.monotonic() - t0
            self.assertFalse(ok3)
            self.assertLess(elapsed, 0.5)
            self.assertTrue(is_chat_flood_limited(cid))

            # 4. Subsequent edits skip silently while cooling down
            client.edit_message_text = AsyncMock(return_value=True)
            ok4 = await safe_edit_status_text(client, cid, 11, "<b>Another card</b>", force=True)
            self.assertFalse(ok4)
            self.assertEqual(client.edit_message_text.call_count, 0)

        asyncio.run(run_test())

    def test_per_chat_edit_pacing_across_multiple_cards(self):
        async def run_test():
            cid = 991002
            client = MagicMock()
            client.edit_message_text = AsyncMock(return_value=True)

            ok1 = await safe_edit_status_text(client, cid, 10, "<b>Card 1</b>", force=False)
            self.assertTrue(ok1)

            # Different message in same chat cannot spam immediately after Card 1
            ok2 = await safe_edit_status_text(client, cid, 11, "<b>Card 2</b>", force=False)
            self.assertFalse(ok2)
            self.assertEqual(client.edit_message_text.call_count, 1)

        asyncio.run(run_test())

    def test_wait_for_chat_flood_cooldown_waits_and_clears(self):
        async def run_test():
            cid = 991003
            _CHAT_FLOOD_UNTIL[cid] = time.time() + 0.2
            t0 = time.monotonic()
            await wait_for_chat_flood_cooldown(cid, min_gap=0.0)
            elapsed = time.monotonic() - t0
            self.assertGreaterEqual(elapsed, 0.15)
            self.assertFalse(is_chat_flood_limited(cid))

        asyncio.run(run_test())

    def test_safe_reply_text_retries_after_floodwait(self):
        async def run_test():
            cid = 991004

            try:
                fw_exc = FloodWait(0)
            except TypeError:
                fw_exc = FloodWait()
                fw_exc.value = 0

            msg_obj = MagicMock()
            msg_obj.chat.id = cid
            sent_mock = MagicMock()
            sent_mock.id = 505

            calls = 0

            async def flaky_reply(text, **kwargs):
                nonlocal calls
                calls += 1
                if calls == 1:
                    raise fw_exc
                return sent_mock

            msg_obj.reply_text = AsyncMock(side_effect=flaky_reply)
            # Clear wait_s quickly by tightening sleep in test or allowing 1s retry
            res = await safe_reply_text(msg_obj, "<blockquote>Queued</blockquote>", min_gap=0.0)
            self.assertIs(res, sent_mock)
            self.assertEqual(calls, 2)

        asyncio.run(run_test())

    def test_escalating_safety_buffer_and_post_release_recovery_mode(self):
        async def run_test():
            cid = 991005

            # Strike 1 on FloodWait(20) adds >=5s extra breathing buffer + activates 90s recovery
            wait_1 = register_chat_flood_wait(cid, 20)
            self.assertGreaterEqual(wait_1, 25.5)
            self.assertTrue(is_chat_in_recovery(cid))

            # Simulate cooldown expiring later -> Strike 2 escalates buffer (+40% = 8s+)
            _CHAT_FLOOD_UNTIL[cid] = time.time() - 1.0
            wait_2 = register_chat_flood_wait(cid, 20)
            self.assertGreaterEqual(wait_2, 28.5)
            self.assertGreater(wait_2, wait_1)

            # Once cooldown releases, Recovery Mode slows card edits (6.0s min interval even after 2.5s)
            _CHAT_FLOOD_UNTIL.pop(cid, None)
            client = MagicMock()
            client.edit_message_text = AsyncMock(return_value=True)

            ok1 = await safe_edit_status_text(client, cid, 10, "<b>Recovery Edit 1</b>", force=False)
            self.assertTrue(ok1)

            # Simulate 2.5s passing (normally >2.0s would pass, but Recovery Mode enforces 6.0s!)
            _CHAT_LAST_EDIT_TIME[cid] = time.time() - 2.5
            _LAST_UPDATE_TIMES[f"{cid}:11"] = time.time() - 5.0
            ok2 = await safe_edit_status_text(client, cid, 11, "<b>Recovery Edit 2</b>", force=False)
            self.assertFalse(ok2)
            self.assertEqual(client.edit_message_text.call_count, 1)

        asyncio.run(run_test())


if __name__ == "__main__":
    unittest.main()
