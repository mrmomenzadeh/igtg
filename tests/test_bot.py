"""Unit tests for the Instagram -> Telegram DM forwarder."""

import asyncio
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
os.environ.setdefault("DATA_DIR", tempfile.mkdtemp(prefix="igtg-test-"))

import bot  # noqa: E402
from instagrapi.types import Media  # noqa: E402
from telegram import InputFile  # noqa: E402
from telegram.error import TelegramError  # noqa: E402


def make_media(**overrides):
    """Build an instagrapi Media object with realistic HttpUrl fields."""
    data = {
        "pk": "12345",
        "id": "12345",
        "code": "ABC123",
        "taken_at": 1700000000,
        "media_type": 1,
        "like_count": 10,
        "caption_text": "Hello #world #test",
        "user": {"pk": "42", "username": "alice"},
        "usertags": [],
        "sponsor_tags": [],
        "thumbnail_url": "https://cdn.example.com/photo.jpg?seed=1",
    }
    data.update(overrides)
    return Media.model_validate(data)


def make_message(**overrides):
    data = {
        "id": "dm-1",
        "user_id": "42",
        "is_sent_by_viewer": False,
        "media_share": make_media(),
    }
    data.update(overrides)
    return SimpleNamespace(**data)


class TestConfig(unittest.TestCase):
    def test_parse_admin_ids_ignores_invalid_entries(self):
        self.assertEqual(bot._parse_admin_ids("123, abc, 456, , 789"), [123, 456, 789])
        self.assertEqual(bot._parse_admin_ids("your_telegram_user_id_here"), [])
        self.assertEqual(bot._parse_admin_ids(""), [])

    def test_parse_poll_interval(self):
        self.assertEqual(bot._parse_poll_interval("15"), 15)
        self.assertEqual(bot._parse_poll_interval("0"), 1)
        self.assertEqual(bot._parse_poll_interval("-5"), 1)
        self.assertEqual(bot._parse_poll_interval("not-a-number"), 30)


class TestDataManager(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.path = Path(self.tmpdir.name) / "data.json"
        self.dm = bot.DataManager(self.path)

    def tearDown(self):
        self.tmpdir.cleanup()

    def test_persistence_and_deduplication(self):
        async def run():
            await self.dm.mark_dm_processed("dm-1")
            await self.dm.mark_dm_processed("dm-1")
            await self.dm.add_user("42", "alice", 999)
            await self.dm.log_failure(
                bot.FailedOperation("media_fetch", "boom", "dm-2", "now", 3)
            )
            self.assertEqual(self.dm.get_stats()["processed_dms"], 1)

            loaded = bot.DataManager(self.path)
            self.assertTrue(loaded.is_dm_processed("dm-1"))
            self.assertEqual(loaded.get_all_users()[0]["instagram_username"], "alice")
            self.assertEqual(loaded.get_stats()["failed_operations"], 1)

        asyncio.run(run())

    def test_corrupted_file_is_backed_up(self):
        self.path.write_text("{not valid json", encoding="utf-8")
        loaded = bot.DataManager(self.path)
        self.assertEqual(loaded.get_stats()["processed_dms"], 0)
        backups = list(Path(self.tmpdir.name).glob("data.json.*.bak"))
        self.assertEqual(len(backups), 1)
        self.assertEqual(backups[0].read_text(encoding="utf-8"), "{not valid json")

    def test_invalid_section_types_are_reset(self):
        self.path.write_text(
            json.dumps({"processed_dms": "oops", "users": {}, "failed_operations": []}),
            encoding="utf-8",
        )
        loaded = bot.DataManager(self.path)
        self.assertEqual(loaded.data["processed_dms"], [])

    def test_processed_dm_cap(self):
        self.dm.data["processed_dms"] = [f"dm-{i}" for i in range(10000)]

        async def run():
            await self.dm.mark_dm_processed("dm-new")

        asyncio.run(run())
        self.assertEqual(len(self.dm.data["processed_dms"]), 10000)
        self.assertIn("dm-new", self.dm.data["processed_dms"])
        self.assertNotIn("dm-0", self.dm.data["processed_dms"])


class TestMediaProcessor(unittest.TestCase):
    def test_single_photo_returns_plain_str(self):
        media = make_media()
        items = bot.MediaProcessor.extract_media_items(media)
        self.assertEqual(len(items), 1)
        self.assertIsInstance(items[0].url, str)
        self.assertFalse(items[0].is_video)
        self.assertIn("photo.jpg", items[0].url.lower())
        # Plain str is required by TelegramSender's extension checks
        self.assertTrue(items[0].url.lower().startswith("https://"))

    def test_single_video_with_query_string(self):
        media = make_media(
            media_type=2,
            video_url="https://cdn.example.com/video.mp4?_nc_cat=101&oh=abc",
        )
        items = bot.MediaProcessor.extract_media_items(media)
        self.assertEqual(len(items), 1)
        self.assertTrue(items[0].is_video)
        self.assertIsInstance(items[0].url, str)

    def test_album_mixed_and_capped_at_ten(self):
        resources = [
            {
                "pk": str(i),
                "media_type": 2 if i % 2 == 0 else 1,
                "video_url": f"https://cdn.example.com/v{i}.mp4" if i % 2 == 0 else None,
                "thumbnail_url": f"https://cdn.example.com/p{i}.jpg",
            }
            for i in range(12)
        ]
        media = make_media(media_type=8, resources=resources)
        items = bot.MediaProcessor.extract_media_items(media)
        self.assertEqual(len(items), 10)
        self.assertTrue(items[0].is_video)
        self.assertFalse(items[1].is_video)
        self.assertEqual(bot.MediaProcessor.extract_media_urls(media), [i.url for i in items])

    def test_image_versions2_fallback(self):
        media = make_media(
            thumbnail_url=None,
            image_versions2={"candidates": [
                {"url": "https://cdn.example.com/fallback.jpg", "width": 100, "height": 100}
            ]},
        )
        items = bot.MediaProcessor.extract_media_items(media)
        self.assertEqual(items[0].url, "https://cdn.example.com/fallback.jpg")

    def test_format_caption(self):
        media = make_media(media_type=1)
        caption = bot.MediaProcessor.format_caption(media)
        self.assertIn("Hello #world #test", caption)
        self.assertEqual(caption.count("#world"), 1)  # no duplicate hashtags
        self.assertIn("2023-11-14 22:13:20 UTC", caption)
        self.assertIn("@alice", caption)
        self.assertIn("https://www.instagram.com/p/ABC123/", caption)

    def test_format_caption_reel_and_naive_timestamp(self):
        media = make_media(
            media_type=2,
            product_type="clips",
            taken_at="2023-11-14 22:13:20",
            caption_text="",
        )
        caption = bot.MediaProcessor.format_caption(media)
        self.assertIn("https://www.instagram.com/reel/ABC123/", caption)
        self.assertIn("2023-11-14 22:13:20 UTC", caption)

    def test_format_caption_truncation_preserves_link(self):
        media = make_media(caption_text="x" * 2000)
        caption = bot.MediaProcessor.format_caption(media)
        self.assertLessEqual(len(caption), 1024)
        self.assertIn("... (truncated)", caption)
        self.assertIn("https://www.instagram.com/p/ABC123/", caption)


class TestTelegramSender(unittest.TestCase):
    def setUp(self):
        self.app = SimpleNamespace(bot=SimpleNamespace(
            send_photo=AsyncMock(),
            send_video=AsyncMock(),
            send_media_group=AsyncMock(),
        ))
        self.instagram = MagicMock()
        self.instagram.download_media = AsyncMock(return_value=b"fake-media-bytes")
        self.sender = bot.TelegramSender(self.app, self.instagram)
        self.sleep_patch = patch("asyncio.sleep", new=AsyncMock())
        self.sleep_patch.start()

    def tearDown(self):
        self.sleep_patch.stop()

    def test_send_single_photo_downloads_and_sends_input_file(self):
        items = [bot.MediaItem("https://cdn.example.com/photo.jpg", False)]
        ok = asyncio.run(self.sender.send_media(111, [items[0].url], "cap", media_items=items))
        self.assertTrue(ok)
        kwargs = self.app.bot.send_photo.call_args.kwargs
        self.assertIsInstance(kwargs["photo"], InputFile)
        self.assertTrue(kwargs["photo"].filename.endswith(".jpg"))
        self.assertEqual(kwargs["caption"], "cap")
        self.assertEqual(kwargs["chat_id"], 111)

    def test_send_single_video(self):
        items = [bot.MediaItem("https://cdn.example.com/v.mp4?token=1", True)]
        ok = asyncio.run(self.sender.send_media(111, [items[0].url], "cap", media_items=items))
        self.assertTrue(ok)
        kwargs = self.app.bot.send_video.call_args.kwargs
        self.assertIsInstance(kwargs["video"], InputFile)
        self.assertTrue(kwargs["video"].filename.endswith(".mp4"))

    def test_album_chunks_over_ten_with_single_caption(self):
        items = [
            bot.MediaItem(f"https://cdn.example.com/{i}.jpg", False) for i in range(12)
        ]
        ok = asyncio.run(self.sender.send_media(111, [i.url for i in items], "cap", media_items=items))
        self.assertTrue(ok)
        calls = self.app.bot.send_media_group.call_args_list
        self.assertEqual(len(calls), 2)
        self.assertEqual(len(calls[0].kwargs["media"]), 10)
        self.assertEqual(len(calls[1].kwargs["media"]), 2)
        self.assertEqual(calls[0].kwargs["media"][0].caption, "cap")
        self.assertIsNone(calls[0].kwargs["media"][1].caption)
        self.assertIsNone(calls[1].kwargs["media"][0].caption)

    def test_retry_uses_fresh_input_file(self):
        self.app.bot.send_photo.side_effect = [TelegramError("temporary"), None]
        items = [bot.MediaItem("https://cdn.example.com/photo.jpg", False)]
        ok = asyncio.run(self.sender.send_media(111, [items[0].url], "cap", media_items=items))
        self.assertTrue(ok)
        self.assertEqual(self.app.bot.send_photo.call_count, 2)
        self.assertEqual(self.instagram.download_media.call_count, 2)
        first = self.app.bot.send_photo.call_args_list[0].kwargs["photo"]
        second = self.app.bot.send_photo.call_args_list[1].kwargs["photo"]
        self.assertIsNot(first, second)
        self.assertEqual(second.input_file_content, b"fake-media-bytes")

    def test_retry_resumes_album_chunks(self):
        self.app.bot.send_media_group.side_effect = [None, TelegramError("chunk 2")]
        sender = bot.TelegramSender(self.app, self.instagram)
        items = [
            bot.MediaItem(f"https://cdn.example.com/{i}.jpg", False) for i in range(12)
        ]
        # Third call (retry) succeeds; only chunk 2 should be re-sent
        self.app.bot.send_media_group.side_effect = [None, TelegramError("chunk 2"), None]
        with patch.object(bot, "MAX_SEND_RETRIES", 2):
            ok = asyncio.run(sender.send_media(111, [i.url for i in items], "cap", media_items=items))
        self.assertTrue(ok)
        calls = self.app.bot.send_media_group.call_args_list
        self.assertEqual(len(calls), 3)
        self.assertEqual(len(calls[2].kwargs["media"]), 2)

    def test_no_downloader_falls_back_to_url(self):
        sender = bot.TelegramSender(self.app)
        ok = asyncio.run(sender.send_media(111, ["https://cdn.example.com/p.jpg"], "cap"))
        self.assertTrue(ok)
        self.assertEqual(self.app.bot.send_photo.call_args.kwargs["photo"],
                         "https://cdn.example.com/p.jpg")

    def test_empty_media_returns_false(self):
        self.assertFalse(asyncio.run(self.sender.send_media(111, [], "cap")))


class TestDMProcessor(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.data = bot.DataManager(Path(self.tmpdir.name) / "data.json")
        self.instagram = MagicMock()
        self.instagram.get_media_info = AsyncMock(side_effect=lambda pk: make_media(pk=pk))
        self.telegram = MagicMock()
        self.telegram.send_media = AsyncMock(return_value=True)
        self.processor = bot.DMProcessor(self.instagram, self.telegram, self.data, [111, 222])

    def tearDown(self):
        self.tmpdir.cleanup()

    def test_process_message_resolves_sender_in_group_thread(self):
        thread = SimpleNamespace(users=[
            SimpleNamespace(pk="42", username="alice"),
            SimpleNamespace(pk="99", username="bob"),
            SimpleNamespace(pk="100", username="carol"),
        ])
        message = make_message(user_id="99", media_share=make_media(pk="777"))
        asyncio.run(self.processor._process_message(thread, message))
        self.instagram.get_media_info.assert_awaited_once_with("777")
        self.assertEqual(self.telegram.send_media.await_count, 2)
        sent_items = self.telegram.send_media.await_args.kwargs["media_items"]
        self.assertIsInstance(sent_items[0].url, str)
        self.assertEqual(self.data.get_all_users()[0]["instagram_username"], "bob")
        self.assertTrue(self.data.is_dm_processed("dm-1"))

    def test_duplicate_is_skipped(self):
        asyncio.run(self.data.mark_dm_processed("dm-1"))
        thread = SimpleNamespace(users=[SimpleNamespace(pk="42", username="alice")])
        asyncio.run(self.processor._process_message(thread, make_message()))
        self.instagram.get_media_info.assert_not_awaited()
        self.telegram.send_media.assert_not_awaited()

    def test_non_media_and_own_messages_are_marked_processed(self):
        thread = SimpleNamespace(users=[SimpleNamespace(pk="42", username="alice")])
        asyncio.run(self.processor._process_message(thread, make_message(media_share=None)))
        asyncio.run(self.processor._process_message(thread, make_message(id="dm-2", is_sent_by_viewer=True)))
        self.assertTrue(self.data.is_dm_processed("dm-1"))
        self.assertTrue(self.data.is_dm_processed("dm-2"))
        self.telegram.send_media.assert_not_awaited()

    def test_falls_back_to_embedded_media_when_media_info_fails(self):
        self.instagram.get_media_info = AsyncMock(return_value=None)
        thread = SimpleNamespace(users=[SimpleNamespace(pk="42", username="alice")])
        asyncio.run(self.processor._process_message(thread, make_message()))
        self.assertEqual(self.telegram.send_media.await_count, 2)
        self.assertTrue(self.data.is_dm_processed("dm-1"))

    def test_partial_admin_failure_does_not_mark_processed(self):
        self.telegram.send_media = AsyncMock(side_effect=[True, False])
        thread = SimpleNamespace(users=[SimpleNamespace(pk="42", username="alice")])
        asyncio.run(self.processor._process_message(thread, make_message()))
        self.assertFalse(self.data.is_dm_processed("dm-1"))
        self.assertEqual(self.data.get_stats()["failed_operations"], 1)

    def test_all_messages_in_thread_processed(self):
        self.instagram.get_direct_threads = AsyncMock(return_value=[
            SimpleNamespace(messages=[make_message(id="dm-2"), make_message(id="dm-1")],
                            users=[SimpleNamespace(pk="42", username="alice")])
        ])
        asyncio.run(self.processor.process_all_dms())
        self.assertTrue(self.data.is_dm_processed("dm-1"))
        self.assertTrue(self.data.is_dm_processed("dm-2"))

    def test_shared_media_extraction(self):
        clip = make_media(media_type=2, video_url="https://cdn.example.com/clip.mp4")
        self.assertEqual(
            bot.DMProcessor._get_shared_media(make_message(media_share=None, clip=clip)),
            clip,
        )
        reel = make_message(media_share=None, reel_share={"media": {
            "pk": "9", "id": "9", "code": "XYZ", "taken_at": 1700000000,
            "media_type": 2, "like_count": 1, "caption_text": "",
            "user": {"pk": "1", "username": "u"}, "usertags": [], "sponsor_tags": [],
            "video_url": "https://cdn.example.com/reel.mp4",
        }})
        extracted = bot.DMProcessor._get_shared_media(reel)
        self.assertIsInstance(extracted, Media)
        self.assertEqual(extracted.code, "XYZ")


class TestBotCommands(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.data = bot.DataManager(Path(self.tmpdir.name) / "data.json")
        self.commands = bot.BotCommands(self.data, [111])
        self.message = MagicMock()
        self.message.reply_text = AsyncMock()
        self.message.reply_text.return_value = MagicMock(edit_text=AsyncMock())
        self.update = SimpleNamespace(
            message=self.message, effective_user=SimpleNamespace(id=111, username="admin")
        )
        self.context = SimpleNamespace(
            args=[],
            bot=SimpleNamespace(send_message=AsyncMock()),
            application=SimpleNamespace(job_queue=SimpleNamespace(jobs=[object()])),
        )

    def tearDown(self):
        self.tmpdir.cleanup()

    def test_admin_only_commands_block_non_admins(self):
        self.update.effective_user.id = 999
        for handler in (self.commands.stats, self.commands.users,
                        self.commands.broadcast, self.commands.health):
            asyncio.run(handler(self.update, self.context))
        self.assertEqual(self.message.reply_text.await_count, 4)
        self.assertIn("only available to admins", self.message.reply_text.await_args.args[0])

    def test_stats_and_users_escape_html(self):
        asyncio.run(self.data.add_user("42", "<b>alice</b>", 999))
        asyncio.run(self.commands.stats(self.update, self.context))
        self.assertIn("Total Users: 1", self.message.reply_text.await_args.args[0])
        asyncio.run(self.commands.users(self.update, self.context))
        text = self.message.reply_text.await_args.args[0]
        self.assertIn("&lt;b&gt;alice&lt;/b&gt;", text)
        self.assertEqual(self.message.reply_text.await_args.kwargs["parse_mode"], "HTML")

    def test_broadcast_escapes_message_and_counts_failures(self):
        asyncio.run(self.data.add_user("42", "alice", 999))
        asyncio.run(self.data.add_user("43", "bob", 1000))
        self.context.args = ["hello", "<tag>", "&", "friends"]
        self.context.bot.send_message.side_effect = [None, TelegramError("blocked")]
        with patch("asyncio.sleep", new=AsyncMock()):
            asyncio.run(self.commands.broadcast(self.update, self.context))
        first_call = self.context.bot.send_message.call_args_list[0].kwargs
        self.assertEqual(first_call["text"], "📢 <b>Broadcast Message:</b>\n\nhello &lt;tag&gt; &amp; friends")
        self.assertEqual(first_call["parse_mode"], "HTML")
        self.assertIn("Sent: 1", self.message.reply_text.return_value.edit_text.await_args.args[0])
        self.assertIn("Failed: 1", self.message.reply_text.return_value.edit_text.await_args.args[0])

    def test_health_reports_polling(self):
        asyncio.run(self.commands.health(self.update, self.context))
        self.assertIn("Polling: Active", self.message.reply_text.await_args.args[0])
        self.context.application.job_queue.jobs = []
        asyncio.run(self.commands.health(self.update, self.context))
        self.assertIn("Polling: Inactive", self.message.reply_text.await_args.args[0])


class TestInstagramManager(unittest.TestCase):
    def test_download_media_sync_reads_bytes(self):
        response = MagicMock()
        response.__enter__.return_value = response
        response.iter_content.return_value = [b"abc", b"", b"def"]
        with patch("bot.requests.get", return_value=response):
            self.assertEqual(bot.InstagramManager._download_media_sync("https://x/y.jpg"), b"abcdef")
        response.raise_for_status.assert_called_once()

    def test_download_media_sync_rejects_oversized_files(self):
        response = MagicMock()
        response.__enter__.return_value = response
        response.iter_content.return_value = [b"a" * (1024 * 1024)] * 46
        with patch("bot.requests.get", return_value=response):
            with self.assertRaises(ValueError):
                bot.InstagramManager._download_media_sync("https://x/y.mp4")

    def test_login_persists_session(self):
        tmpdir = tempfile.TemporaryDirectory()
        try:
            settings_file = Path(tmpdir.name) / "settings.json"
            settings_file.write_text("{}", encoding="utf-8")
            manager = bot.InstagramManager("user", "pass", settings_file)
            manager.client = MagicMock()
            asyncio.run(manager.login())
            manager.client.load_settings.assert_called_once_with(
                settings_file, override_app_version=True
            )
            manager.client.login.assert_called_once_with("user", "pass")
            manager.client.dump_settings.assert_called_once_with(settings_file)
        finally:
            tmpdir.cleanup()


class TestApplication(unittest.TestCase):
    def test_bot_initialization_and_handlers(self):
        with patch.multiple(
            bot,
            TELEGRAM_BOT_TOKEN="123456:ABCDEF1234567890abcdef1234567890",
            INSTAGRAM_USERNAME="ig_user",
            INSTAGRAM_PASSWORD="ig_pass",
            ADMIN_IDS=[111],
            DATA_FILE=Path(tempfile.mkdtemp()) / "data.json",
            SETTINGS_FILE=Path(tempfile.mkdtemp()) / "settings.json",
        ):
            app = bot.InstagramTelegramBot()
            registered = {
                command
                for handlers in app.app.handlers.values()
                for handler in handlers
                for command in getattr(handler, "commands", set())
            }
            self.assertEqual(registered, {"start", "stats", "users", "broadcast", "health"})
            self.assertIs(app.telegram_sender.instagram, app.instagram_manager)
            app.instagram_manager.login = AsyncMock()
            job_queue = MagicMock()
            asyncio.run(app._startup(SimpleNamespace(job_queue=job_queue)))
            job_queue.run_repeating.assert_called_once()
            asyncio.run(app._shutdown(SimpleNamespace(job_queue=job_queue)))

    def test_missing_config_raises(self):
        with patch.multiple(
            bot,
            TELEGRAM_BOT_TOKEN=None,
            INSTAGRAM_USERNAME=None,
            INSTAGRAM_PASSWORD=None,
            ADMIN_IDS=[],
        ):
            with self.assertRaises(ValueError) as ctx:
                bot.InstagramTelegramBot()
            self.assertIn("TELEGRAM_BOT_TOKEN", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
