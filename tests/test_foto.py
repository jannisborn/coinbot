import unittest
from collections import defaultdict
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pandas as pd
from telegram import Bot, Update

from coinbot.core import CoinBot
from coinbot.foto import CoinPhoto, PhotoLookup
from coinbot.utils import CURRENT_YEAR, fuzzy_search_country


class PhotoTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.bot = CoinBot.__new__(CoinBot)
        self.bot.user_prefs = {1: {"language": "English", "username": "Collector"}}
        self.bot.base_llm = "accounts/fireworks/models/deepseek-v4p1-flash-1017"
        self.bot.eu_llm = Mock()
        self.bot.ger_llm = Mock()
        self.bot.db = SimpleNamespace(
            df=pd.DataFrame(
                [
                    ("germany", 2002, "2 cent", "d", False, "missing"),
                    ("germany", 2002, "5 cent", "d", False, "collected"),
                    ("italy", 2001, "2 euro", None, False, "unavailable"),
                    ("italy", 2002, "2 euro", None, False, "collected"),
                    ("italy", 2002, "1 euro", None, False, "unavailable"),
                ],
                columns=["Country", "Year", "Coin Value", "Source", "Special", "Status"],
            )
        )
        self.bot.search_coin_in_db = AsyncMock(wraps=self.bot.search_coin_in_db)
        self.photos = PhotoLookup(self.bot)
        self.context = SimpleNamespace(user_data={})
        self.telegram = AsyncMock(spec=Bot)
        self.telegram.get_file.return_value.download_as_bytearray.return_value = b"jpeg"
        self.telegram.send_message.return_value = SimpleNamespace(chat_id=1, message_id=42)
        self.message = {
            "message_id": 10,
            "date": 123,
            "chat": {"id": 1, "type": "private"},
            "from": {"id": 1, "first_name": "Collector", "is_bot": False},
            "photo": [
                {"file_id": str(i), "file_unique_id": str(i), "width": i, "height": i}
                for i in [90, 800]
            ],
        }
        self.completions = self.bot.eu_llm.client.with_options.return_value.chat.completions.create
        self.log = self.enterContext(patch("coinbot.core.log_to_csv"))

    async def photo(self, caption=None, **fields):
        defaults = {
            "country": "Germany",
            "year": 2002,
            "mint": "D",
            "values": [1, 2, 5],
            "special": False,
            "subject": "Oak twig",
        }
        coin = CoinPhoto(**(defaults | fields))
        self.completions.return_value.choices = [
            SimpleNamespace(message=SimpleNamespace(content=coin.model_dump_json()))
        ]
        update = Update.de_json(
            {"update_id": 1, "message": dict(self.message, caption=caption)}, self.telegram
        )
        await self.photos.handle(update, self.context)

    async def choose(self, choice, message_id=42):
        query = {
            "id": "test",
            "from": self.message["from"],
            "chat_instance": "1",
            "data": f"foto:{choice}",
            "message": dict(
                self.message,
                message_id=message_id,
                **{"from": {"id": 99, "first_name": "Bot", "is_bot": True}},
            ),
        }
        update = Update.de_json({"update_id": 2, "callback_query": query}, self.telegram)
        await self.photos.choose(update, self.context)

    async def test_unambiguous_photo_reuses_text_lookup(self):
        self.bot.db = SimpleNamespace(
            df=pd.DataFrame(
                [
                    {
                        "Country": "italy",
                        "Year": 2002,
                        "Coin Value": "50 cent",
                        "Source": None,
                        "Special": False,
                        "Status": "missing",
                        "Amount": 40,
                        "Staged": False,
                        "Collector": None,
                        "Collected": None,
                    }
                ]
            )
        )
        await self.photo(country="Italy", values=[50], mint=None)
        self.telegram.get_file.assert_awaited_once()
        self.assertIn("800", str(self.telegram.get_file.await_args))
        args = self.completions.call_args.kwargs
        self.assertEqual(args["model"], self.bot.base_llm)
        self.assertEqual(args["reasoning_effort"], "max")
        self.assertEqual(args["response_format"]["type"], "json_schema")
        image = args["messages"][0]["content"][1]["image_url"]["url"]
        self.assertEqual(image, "data:image/jpeg;base64,anBlZw==")
        self.bot.eu_llm.assert_not_called()
        self.assertEqual(self.log.call_args.args[0], "[photo]")
        self.assertIn("last_found_coin", self.bot.user_prefs[1])
        self.assertFalse(self.bot.db.df.at[0, "Staged"])
        self.completions.assert_called_once()
        messages = [call.kwargs["text"] for call in self.telegram.send_message.await_args_list]
        self.assertIn("prediction", messages[0])
        self.assertEqual(messages[1], "Italy 2002 50 Cent")

    async def test_repeat_photo_reuses_reading_until_explicit_retry(self):
        self.bot.search_coin_in_db = AsyncMock()
        await self.photo(country="Italy", mint=None, values=[200], subject="Dante")
        await self.photo()
        self.completions.assert_called_once()
        self.assertEqual(self.bot.search_coin_in_db.await_count, 2)
        self.assertEqual(
            self.bot.search_coin_in_db.await_args.kwargs["message"], "Italy 2002 2 Euro"
        )
        await self.photo(caption="retry", values=[5])
        self.assertEqual(self.completions.call_count, 2)
        self.assertEqual(
            self.bot.search_coin_in_db.await_args.kwargs["message"], "Germany 2002 5 Cent D"
        )

    async def test_cached_reading_preserves_ambiguity_and_respects_captions(self):
        self.bot.search_coin_in_db = AsyncMock()
        await self.photo()
        await self.choose("5")
        await self.photo()
        self.completions.assert_called_once()
        self.bot.search_coin_in_db.assert_awaited_once()
        await self.photo(caption="2 cent")
        self.assertEqual(
            self.bot.search_coin_in_db.await_args.kwargs["message"], "Germany 2002 2 Cent D"
        )

    async def test_conflicting_portrait_triggers_retry_for_valid_issue(self):
        await self.photo(country="Italy", values=[200], mint=None, subject="Bertha von Suttner")
        self.assertEqual(self.completions.call_count, 2)
        self.bot.search_coin_in_db.assert_not_awaited()

    async def test_invalid_year_retries_once_with_feedback(self):
        self.bot.search_coin_in_db = AsyncMock()
        coin = CoinPhoto(
            country="Italy", year=2001, mint=None, values=[200], special=False, subject=""
        )

        def response(year):
            content = coin.model_copy(update={"year": year}).model_dump_json()
            return SimpleNamespace(
                choices=[SimpleNamespace(message=SimpleNamespace(content=content))]
            )

        self.completions.side_effect = [response(2001), response(2002)]
        await self.photo()
        first, retry = [c.kwargs["messages"][0]["content"] for c in self.completions.call_args_list]
        self.assertEqual(first[1], retry[1])
        self.assertIn("2001", retry[0]["text"])
        self.assertIn("earliest issue year for Italy is 2002", retry[0]["text"])
        messages = [c.kwargs["text"] for c in self.telegram.send_message.await_args_list]
        self.assertIn("wait", messages[0])
        self.assertEqual(messages[-1], "Italy 2002 2 Euro")
        self.bot.search_coin_in_db.assert_awaited_once()

    async def test_second_invalid_prediction_stops_before_lookup(self):
        for year, value in [(1997, 200), (CURRENT_YEAR + 1, 200), (2002, 100), (2002, 50)]:
            with self.subTest(year=year, value=value):
                self.completions.reset_mock()
                await self.photo(country="Italy", year=year, mint=None, values=[value])
                self.assertEqual(self.completions.call_count, 2)
                self.bot.search_coin_in_db.assert_not_awaited()

    async def test_value_then_mint_and_expired_buttons(self):
        self.bot.search_coin_in_db = AsyncMock()
        await self.photo(mint=None)
        self.bot.search_coin_in_db.assert_not_awaited()
        keyboard = self.telegram.send_message.await_args.kwargs["reply_markup"].inline_keyboard
        self.assertEqual([b.text for b in keyboard[0][:3]], ["1 Cent", "2 Cent", "5 Cent"])
        await self.choose("5", message_id=99)
        await self.choose("123")
        self.telegram.edit_message_reply_markup.assert_not_awaited()
        self.telegram.send_message.return_value = SimpleNamespace(chat_id=1, message_id=43)
        await self.choose("5")
        self.bot.search_coin_in_db.assert_not_awaited()
        await self.choose("D", message_id=43)
        await self.choose("J", message_id=43)
        self.bot.search_coin_in_db.assert_awaited_once()
        self.assertEqual(
            self.bot.search_coin_in_db.await_args.kwargs["message"], "Germany 2002 5 Cent D"
        )
        self.assertEqual(
            self.telegram.send_message.await_args.kwargs["text"], "Germany 2002 5 Cent D"
        )

    async def test_special_filters_use_sender_and_only_issue_year(self):
        self.bot.db = SimpleNamespace(
            df=pd.DataFrame(
                [
                    {
                        "Country": "germany",
                        "Year": 2023,
                        "Special": True,
                        "Source": "j",
                        "Name": "Hamburg",
                        "Amount": 20,
                        "Status": "missing",
                    }
                ]
            )
        )
        self.bot.vectorstorage = Mock()
        self.bot.vectorstorage.query.side_effect = lambda text, df: df
        self.bot.keep_displaying_special = AsyncMock()
        await self.photo(year=2023, mint=None, values=[], special=True, subject="Hamburg 2024 D")
        await self.choose("J")
        self.assertEqual(
            self.bot.search_coin_in_db.await_args.kwargs["message"],
            "Special Germany Hamburg 2023 J",
        )
        self.assertEqual(self.bot.user_prefs[1]["last_found_coin"][3:6], ("j", True, "Hamburg"))
        self.assertEqual(fuzzy_search_country("San Marino 2023"), ("san marino", "San Marino"))

    async def test_caption_resolves_value(self):
        self.bot.search_coin_in_db = AsyncMock()
        await self.photo(caption="2 cent")
        self.assertEqual(
            self.bot.search_coin_in_db.await_args.kwargs["message"], "Germany 2002 2 Cent D"
        )

    async def test_no_lookup_for_bad_or_incomplete_images(self):
        await self.photo(year=None)
        await self.photo(country=None)
        await self.photo(special=None)
        self.completions.side_effect = ValueError("private content")
        await self.photo()
        self.bot.search_coin_in_db.assert_not_awaited()
        self.assertNotIn("private content", str(self.telegram.send_message.await_args))

    async def test_first_photo_starts_setup_without_sending_the_image(self):
        self.bot.user_prefs = defaultdict(dict)
        await self.photo()
        self.assertTrue(self.bot.user_prefs[1]["collecting_language"])
        await self.photo()
        self.telegram.get_file.assert_not_awaited()
        self.completions.assert_not_called()
