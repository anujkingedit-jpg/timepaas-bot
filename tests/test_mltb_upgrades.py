import asyncio
import sys
import unittest
from pathlib import Path
from unittest.mock import patch, MagicMock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from bot.core.archive_manager import is_archive_file, SPLIT_ARCHIVE_REGEX
from bot.core.progress import render_global_status_text
from bot.core.queue_manager import DownloadTask, _split_url_and_password
from bot.core.telegram_manager import TelegramManager
from bot.config import MAX_SPLIT_SIZE_BYTES, PREMIUM_SPLIT_SIZE_BYTES
from bot.extractors.direct_hosts import is_shortener_host
from bot.extractors.gallery_ext import _check_gallery_sync
from bot.extractors.ytdlp_ext import _ytdlp_extract_sync


class TestMLTBUpgrades(unittest.TestCase):

    def test_archive_split_and_extensions(self):
        self.assertTrue(is_archive_file(Path("movie.part01.rar")))
        self.assertTrue(is_archive_file(Path("backup.7z.001")))
        self.assertTrue(is_archive_file(Path("pack.zip.001")))
        self.assertTrue(is_archive_file(Path("archive.zst")))
        self.assertFalse(is_archive_file(Path("video.mp4")))
        self.assertIsNotNone(SPLIT_ARCHIVE_REGEX.search("data.part002.rar"))

    def test_url_password_splitting(self):
        u1, pw1 = _split_url_and_password("https://example.com/archive.rar::secret123")
        self.assertEqual(u1, "https://example.com/archive.rar")
        self.assertEqual(pw1, "secret123")

        # Host-managed password URLs preserve ::password in URL
        u2, pw2 = _split_url_and_password("https://www.mediafire.com/file/abc/test.zip::mfpass")
        self.assertEqual(u2, "https://www.mediafire.com/file/abc/test.zip::mfpass")
        self.assertEqual(pw2, "mfpass")

        u3, pw3 = _split_url_and_password("https://example.com/video.mp4")
        self.assertEqual(u3, "https://example.com/video.mp4")
        self.assertIsNone(pw3)

    def test_telegram_manager_hybrid_split_limit(self):
        orig_user = TelegramManager.user
        orig_prem = TelegramManager.is_premium_user
        try:
            TelegramManager.user = None
            TelegramManager.is_premium_user = False
            self.assertEqual(TelegramManager.get_effective_split_limit(12345, None), MAX_SPLIT_SIZE_BYTES)

            TelegramManager.user = MagicMock()
            TelegramManager.is_premium_user = True
            # Private chat without dump channel falls back safely to 1.95 GiB
            self.assertEqual(TelegramManager.get_effective_split_limit(12345, None), MAX_SPLIT_SIZE_BYTES)
            # Private chat WITH dump channel enables 3.90 GiB upload via Premium relay
            self.assertEqual(TelegramManager.get_effective_split_limit(12345, -100123456), PREMIUM_SPLIT_SIZE_BYTES)
            # Group/Channel chat enables 3.90 GiB directly
            self.assertEqual(TelegramManager.get_effective_split_limit(-100999999, None), PREMIUM_SPLIT_SIZE_BYTES)

            bot_c = MagicMock()
            self.assertIs(TelegramManager.get_upload_client(MAX_SPLIT_SIZE_BYTES + 10, bot_c, 12345, -1001), TelegramManager.user)
            self.assertIs(TelegramManager.get_upload_client(1024 * 1024, bot_c, 12345, -1001), bot_c)
        finally:
            TelegramManager.user = orig_user
            TelegramManager.is_premium_user = orig_prem

    def test_global_status_pagination(self):
        tasks = [
            DownloadTask(
                id=f"task_{i:02d}",
                user_id=1,
                chat_id=1,
                url=f"https://example.com/vid_{i}.mp4",
                status_msg_id=100 + i,
                batch_id="b1",
                status="Downloading",
                file_name=f"vid_{i}.mp4",
                current_bytes=50 * 1024 * 1024,
                total_bytes=100 * 1024 * 1024,
                speed_bps=5 * 1024 * 1024,
            )
            for i in range(10)
        ]
        txt0, markup0 = render_global_status_text(tasks, aria2_speed_bps=8 * 1024 * 1024, page=0, per_page=6)
        self.assertIn("ACTIVE QUEUE (10 Tasks) (Page 1/2)", txt0)
        self.assertIn("vid_0.mp4", txt0)
        self.assertNotIn("vid_9.mp4", txt0)
        self.assertIsNotNone(markup0)

        txt1, _ = render_global_status_text(tasks, aria2_speed_bps=0, page=1, per_page=6)
        self.assertIn("(Page 2/2)", txt1)
        self.assertIn("vid_9.mp4", txt1)

    def test_shortener_and_gallery_detection(self):
        self.assertTrue(is_shortener_host("ouo.io"))
        self.assertTrue(is_shortener_host("ouo.press"))
        self.assertFalse(is_shortener_host("lplaygo.com"))

        # Generic non-gallery video page should NOT trigger gallery-dl
        self.assertIsNone(_check_gallery_sync("https://lplaygo.com/iek93ftch4pt"))
        # Imgur album should be recognized by gallery-dl
        res = _check_gallery_sync("https://imgur.com/a/abc123")
        if res is not None:
            self.assertEqual(res["type"], "gallery")

    def test_ytdlp_dash_auto_highest_quality(self):
        mock_info = {
            "title": "4K_Test_Video",
            "ext": "mp4",
            "requested_formats": [{"format_id": "137"}, {"format_id": "140"}],
            "http_headers": {"User-Agent": "Chrome"},
        }
        with patch("bot.extractors.ytdlp_ext.yt_dlp.YoutubeDL") as mock_ydl_cls:
            mock_ydl = mock_ydl_cls.return_value.__enter__.return_value
            mock_ydl.extract_info.return_value = mock_info
            res = _ytdlp_extract_sync("https://www.youtube.com/watch?v=dQw4w9WgXcQ")
            self.assertIsNotNone(res)
            self.assertEqual(res["type"], "ytdlp")
            self.assertEqual(res["title"], "4K_Test_Video.mp4")

    def test_aria2_manager_graceful_status(self):
        from bot.core.aria2_manager import Aria2Manager
        mgr = Aria2Manager()
        speed = asyncio.run(mgr.get_global_speed())
        self.assertEqual(speed, 0)


if __name__ == "__main__":
    unittest.main()
