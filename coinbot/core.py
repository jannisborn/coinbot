import asyncio
import os
import sys
import threading
from collections import defaultdict
from datetime import timezone
from random import random
from typing import List, Tuple

import pandas as pd
import requests
from loguru import logger
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Message, Update
from telegram.constants import ChatAction
from telegram.ext import (
    ApplicationBuilder,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    Defaults,
    MessageHandler,
    filters,
)

from coinbot.db import DataBase
from coinbot.foto import CoinPhoto, PhotoLookup
from coinbot.llm import (
    INSTRUCTION_MESSAGE_1,
    INSTRUCTION_MESSAGE_2,
    LLM,
    get_feature_value,
)
from coinbot.slack import SlackClient
from coinbot.utils import (
    CURRENT_YEAR,
    contains_germany,
    fuzzy_search_country,
    get_file_content,
    get_tuple,
    get_year,
    large_int_to_readable,
    log_to_csv,
    sane_no_country,
)
from coinbot.vectorstorage import VectorStorage

log_level = os.getenv("LOGLEVEL", "DEBUG")
logger.configure(handlers=[{"sink": sys.stdout, "level": log_level}])

MISS_HINTS: List[str] = ["miss", "provided", "not", "none"]
USER_MSG: str = " Only one more thing: What's your name? 🤗"


class CoinBot:
    def __init__(
        self,
        public_link: str,
        telegram_token: str,
        llm_token: str,
        slack_token: str,
        latest_csv_path: str,
        vectorstorage_path: str,
        base_llm: str,
        embedding_model: str,
    ):
        """
        Args:
            public_link: Public link (Dropbox) to the database (xlsm)
            telegram_token: Token to post to Telegram
            llm_token: Token to submit queries to Fireworks
            slack_token: Token to post on Slack. If None, no slack is used.
            latest_csv_path: Path to the CSV used in the last execution of the bot
            vectorstorage_path: Post to a npz file with embeddings for special coins
            base_llm: Which Fireworks LLM should be used.
            embedding_model: Which Fireworks embedding model should be used.
        """
        # Load tokens and initialize variables
        self.telegram_token = telegram_token
        self.llm_token = llm_token
        self.base_llm = base_llm
        self.embedding_model = embedding_model
        self.latest_csv_path = latest_csv_path

        # Initialize language preferences dictionary
        self.user_prefs = defaultdict(
            lambda: {"collecting_language": False, "collecting_username": False}
        )

        # Initialize the bot and dispatcher
        self.application = (
            ApplicationBuilder()
            .token(self.telegram_token)
            .defaults(Defaults(tzinfo=timezone.utc))
            .build()
        )
        self.dp = self.application

        # Register handlers
        self.dp.add_handler(CommandHandler("start", self.start))
        self.dp.add_handler(
            MessageHandler(filters.TEXT & (~filters.COMMAND), self.handle_text_message)
        )
        photos = PhotoLookup(self)
        self.dp.add_handler(
            MessageHandler(filters.UpdateType.MESSAGE & filters.PHOTO, photos.handle, block=False)
        )
        self.dp.add_handler(CallbackQueryHandler(photos.choose, pattern=r"^foto:"))
        self.dp.add_handler(CallbackQueryHandler(self.callback_query_handler))
        self.dp.add_error_handler(self.error_handler)

        self.filepath = os.path.join(
            os.path.dirname(os.path.dirname(__file__)), "coins.xlsm"
        )
        self.file_etag = None
        self.public_link = public_link
        self.fetch_file(link=public_link)
        self.db = DataBase(self.filepath, latest_csv_path=latest_csv_path)
        self.vectorstorage_path = vectorstorage_path
        self.vectorstorage = VectorStorage.load(
            vectorstorage_path, token=llm_token, embedding_model=embedding_model
        )
        self.update_special_coin_index()
        self.known_users = [x.lower() for x in self.db.df.Collector.unique() if isinstance(x, str)]

        self.set_llms()
        self.slack = slack_token is not None
        if self.slack:
            self.slackbot = SlackClient(slack_token)

    async def start(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        await update.message.reply_text("Hi!")

    async def error_handler(self, update: object, context: ContextTypes.DEFAULT_TYPE):
        logger.error('Update "{}" caused error "{}"', update, context.error)

    @staticmethod
    def _message(update):
        return update.message if getattr(update, "message", None) is not None else update

    @staticmethod
    def _user_id(update) -> int:
        if getattr(update, "callback_query", None) is not None:
            return update.callback_query.from_user.id
        if getattr(update, "from_user", None) is not None:
            return update.from_user.id
        return update.message.from_user.id

    @staticmethod
    def _text(update) -> str:
        """Return the input for CSV logging, using a placeholder for photos."""
        if getattr(update, "callback_query", None) is not None:
            return update.callback_query.data
        if getattr(update, "data", None) is not None:
            return update.data
        return update.message.text or "[photo]"

    def fetch_file(self, link: str) -> bool:
        """
        Download a file from a given path and save to `self.filepath`.

        Args:
            link: The public link from which to download the file

        Returns:
            Whether a new file was fetched
        """
        response = requests.get(link)
        # Check if the request was successful
        if response.status_code == 200 and response.headers["Etag"] != self.file_etag:
            self.file_etag = response.headers["Etag"]
            # Write the content of the response to a file
            with open(self.filepath, "wb") as f:
                f.write(response.content)
            logger.info(f"File downloaded successfully from {link}")
            return True
        elif response.headers["Etag"] == self.file_etag:
            logger.debug(f"{self.filepath} is up-to-date. Skipping download.")
        else:
            logger.warning(f"Failed to download file from {link}")
        return False

    def start_periodic_reload(self, interval: int = 3600 * 6):
        """Starts the periodic reloading of data."""
        # Set up a timer to call this method after `interval` seconds
        threading.Timer(interval, self.reload_data, [interval]).start()

    def reload_data(self, interval: int = 3600 * 6):
        """Fetches the file and re-initializes the database."""
        try:
            updated = self.fetch_file(link=self.public_link)
        except Exception as e:
            logger.error(f"Failed to reload data: {e}")
            updated = False
        if updated:
            self.db = DataBase(self.filepath, latest_csv_path=self.latest_csv_path)
        self.update_special_coin_index()
        threading.Timer(interval, self.reload_data, [interval]).start()

    def update_special_coin_index(self):
        """Embed new special coin names from the current spreadsheet."""
        names = self.db.df.loc[self.db.df.Special, "Name"].dropna().tolist()
        try:
            added = self.vectorstorage.add_missing(names)
            if added:
                self.vectorstorage.save(self.vectorstorage_path)
                logger.info(f"Added {added} special coin names to the vector index")
        except Exception as e:
            logger.error(f"Failed to update special coin vector index: {e}")

    async def setup(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
        """
        Set up the user's language preference and collect their name.
        Returns whether the user message was part of the setup process.
        """

        user_id = update.message.from_user.id
        text = (update.message.text or "").strip()
        overwrite_language = text.lower().startswith(
            "language:"
        ) or text.lower().startswith("sprache:")
        overwrite_username = text.lower().startswith(
            ("username:", "name:", "user:")
        )

        if text.lower().startswith("status"):
            await self.return_message(update, self.db.get_status(msg=text.lower()))
            return True
        elif text.lower().startswith('hoarder'):
            await self.return_message(update, str(self.db.df.Collector.value_counts()).split('\nName')[0])
            return True

        if overwrite_username:
            if "username" in self.user_prefs[user_id].keys():
                response = (
                    f"Username used to be {self.user_prefs[user_id]['username']}.\n"
                )
            else:
                response = ""
            new_username = text.split(":")[-1].strip()
            response += f"Username has now been set to {new_username}.\n"
            self.user_prefs[user_id]["username"] = new_username
            if new_username.lower() in self.known_users:
                response += self.get_user_statistic(new_username)
            await self.return_message(update, response)
            return True

        elif overwrite_language:
            if "language" in self.user_prefs[user_id].keys():
                response = (
                    f"Language used to be {self.user_prefs[user_id]['language']}.\n"
                )
            else:
                response = ""
            new_language = text.split(":")[-1].strip()
            response += f"Language has now been set to {new_language}."
            self.user_prefs[user_id]["language"] = new_language
            if self.user_prefs[user_id]["collecting_username"]:
                await asyncio.sleep(0.5)
                await self.return_message(update, USER_MSG)
            elif not self.user_prefs[user_id]["collecting_language"]:
                await asyncio.sleep(0.5)
                response += "\nHere are the instructions again:\n"
                await context.bot.send_chat_action(
                    chat_id=update.message.chat_id, action=ChatAction.TYPING
                )
                response_message = await self.return_message(
                    update, response + INSTRUCTION_MESSAGE_1
                )
                await asyncio.sleep(1)
                await self.return_message(update, response + INSTRUCTION_MESSAGE_2)

                # Pinning the message
                await context.bot.unpin_all_chat_messages(chat_id=update.message.chat_id)
                await context.bot.pin_chat_message(
                    chat_id=update.message.chat_id,
                    message_id=response_message.message_id,
                    disable_notification=False,
                )
            return True

        elif text.lower().startswith("help"):
            await context.bot.send_chat_action(
                chat_id=update.message.chat_id, action=ChatAction.TYPING
            )
            response_message = await self.return_message(update, INSTRUCTION_MESSAGE_1)
            await asyncio.sleep(1)
            await self.return_message(update, INSTRUCTION_MESSAGE_2)

            # Pin instructions
            await context.bot.pin_chat_message(
                chat_id=update.message.chat_id,
                message_id=response_message.message_id,
                disable_notification=False,
            )
            return True

        # Check if the user's language preference is already set
        elif user_id not in self.user_prefs:
            await update.message.reply_text(
                "Welcome!\nThis is Jannis' coincollector! 🪙\n\nWhich language do you want me to speak?"
            )
            self.user_prefs[user_id]["collecting_language"] = True
            return True
        elif self.user_prefs[user_id]["collecting_language"]:
            # Set language
            self.user_prefs[user_id]["language"] = text.capitalize().strip()
            response = f"Language was set to {text}. You can always change it by writing\n`Language: YOUR_LANGUAGE`."
            if text.capitalize() == "English":
                await asyncio.sleep(0.2)
            await self.return_message(update, response + USER_MSG)
            self.user_prefs[user_id]["collecting_language"] = False
            self.user_prefs[user_id]["collecting_username"] = True
            return True
        elif self.user_prefs[user_id]["collecting_username"]:
            self.user_prefs[user_id]["username"] = text
            await context.bot.unpin_all_chat_messages(chat_id=update.message.chat_id)
            txt = f"Nice to meet you, {text}!🤝 You can always change your username by texting\n`Name: YOUR_NAME`\n"
            if text.lower().strip() in self.known_users:
                txt += self.get_user_statistic(text)

            txt += "Here is the manual:"
            

            if self.user_prefs[user_id]["language"] != "English":
                txt += "(Sorry translating this may take a while)"
            reponse_name = await self.return_message(update, txt)

            # Pinning the message to change username
            await context.bot.pin_chat_message(
                chat_id=update.message.chat_id,
                message_id=reponse_name.message_id,
                disable_notification=False,
            )
            await context.bot.send_chat_action(
                chat_id=update.message.chat_id, action=ChatAction.TYPING
            )
            await asyncio.sleep(2)
            response_message = await self.return_message(update, INSTRUCTION_MESSAGE_1)
            await asyncio.sleep(1)
            response_message_2 = await self.return_message(update, INSTRUCTION_MESSAGE_2)

            # Pin instructions
            await context.bot.pin_chat_message(
                chat_id=update.message.chat_id,
                message_id=response_message.message_id,
                disable_notification=False,
            )
            self.user_prefs[user_id]["collecting_username"] = False
            return True
        elif "language" in self.user_prefs[user_id].keys():
            # Language was already set
            return False
        else:
            await update.message.reply_text("No language recognized, consider setting it")
            return False

    def get_user_statistic(self, name: str) -> str:
        name = name.capitalize()
        name_df = self.db.df[self.db.df.Collector == name]
        if len(name_df) == 0:
            return ""

        first_date = name_df.sort_values(by='Collected').head(1).Collected.iloc[0]
        if first_date == "01.01.2024":
            date_df = self.db.df[self.db.df.Collected > first_date]
        else:
            date_df = self.db.df[self.db.df.Collected >= first_date]
        relative = len(date_df[date_df.Collector == name]) / len(date_df)

        msg = f"🚀You collected {len(name_df)} coins, this is {100*relative:.1f}% since your first collection on {first_date}🚀\n"
        return msg


    async def return_message(
        self, update: Update, text: str, amount: int = 0, reply_markup=None
    ) -> Message:
        """Send a localized reply and log the input and response."""
        message = self._message(update)
        user_id = self._user_id(update)
        if amount > 0:
            number_text = large_int_to_readable(amount * 1000)
            text = f"{text}\n\n(Coin was minted {number_text} times)"

        if user_id not in self.user_prefs.keys():
            language = "English"
        else:
            language = self.user_prefs[user_id].get("language", "English")
        if language == "English":
            response_message = await message.reply_text(
                text, parse_mode="Markdown", reply_markup=reply_markup
            )
        else:
            self.translate_llm = LLM(
                model=self.base_llm,
                token=self.llm_token,
                task_prompt=(
                    f"You are a translation tool. Translate the following into {language}. Translate exactly and word by word. NEVER make any meta comments! IMPORTANT: Do NOT translate text enclosed by `` such as `Special Austria` or `Series missing`. "
                    "This is the most important. Keep everything enclosed in backtick (or grave accent) as is. "
                    "Here's the text to translate:\n\n"
                ),
                temperature=0,
                remind_task=1,
            )
            text = self.translate_llm(text)
            text = (
                text
                if text != ""
                else "A translation error occurred. Please set language to English"
            )
            response_message = await message.reply_text(text, reply_markup=reply_markup)

        log_to_csv(self._text(update), text)
        return response_message

    async def verify(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        user_id = update.message.from_user.id
        # Check if the user's language preference is set
        if user_id not in self.user_prefs:
            # Ask for the user's language preference
            await update.message.reply_text("Which language do you want me to speak?")
            return False
        return True

    async def handle_text_message(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Cancel any pending photo prompt and route the user's text."""
        context.user_data.pop("foto", None)
        if random() < 0.005:
            output = self.joke_llm(update.message.text)
            await self.return_message(update, output)
            return
        is_setting_up = await self.setup(update, context)
        if is_setting_up:
            return

        if not await self.verify(update, context):
            return

        # Determine whether query is about searching a coin or querying a series
        msg = update.message.text.lower().strip()
        if msg.startswith("series"):
            await self.extract_and_report_series(update, msg)
        elif msg.startswith("staged"):
            await self.report_staged(update)
        else:
            # Query the DB with a specific coin
            await self.search_coin_in_db(update, context)

    async def report_staged(self, update: Update):
        tdf = self.db.df[self.db.df["Staged"].fillna(False)]
        if len(tdf) == 0:
            await update.message.reply_text(
                "No coins are currently staged", parse_mode="Markdown"
            )

        tdf = tdf.sort_values(by=["Country", "Year", "Coin Value"])
        for _, r in tdf.iterrows():
            match = get_tuple(
                r.Country,
                r.Year,
                r["Source"],
                value=r["Coin Value"],
                isspecial=r["Special"],
                name=r["Name"],
            )
            response = f"{match} - by {r.Collector}"
            await update.message.reply_text(response, parse_mode="Markdown")

    async def extract_and_report_series(self, update: Update, text):
        """
        Report the status of a series (year, country)-tuple of coins.
        """
        if missing := "missing" in text.lower():
            text = text.replace("missing", "")
        output = self.eu_llm(text).lower()
        logger.debug(f"EU model says {output}")
        country, year, value = self.extract_features(output)
        coin_df = self.db.df[~self.db.df["Special"]]
        if (
            has_country := not any([x in country for x in MISS_HINTS])
            and country.strip() != ""
        ):
            coin_df = coin_df[coin_df["Country"] == country]
        if has_year := year > 1990 and year < 9999:
            coin_df = coin_df[coin_df["Year"] == year]
        if (
            has_value := not any([x in value for x in MISS_HINTS])
            and value.strip() != ""
        ):
            coin_df = coin_df[coin_df["Coin Value"] == value]
        if has_country and not has_value and not has_year:
            av_idx = 0
            while (
                av_idx < len(coin_df)
                and coin_df["Status"].iloc[av_idx] == "unavailable"
            ):
                av_idx += 1
            coin_df = coin_df.iloc[av_idx:]
        if len(coin_df) == 0:
            response = f"🤷🏻‍♂️ For year {year} and country {country} no data was found. Check your input 🧐"
            return await self.return_message(update, response)
        elif len(coin_df[coin_df.Status == "unavailable"]) == len(coin_df):
            response = f"🤷 For year {year} and country {country} no coin was minted, so 'all' coins are collected 🥳"
            return await self.return_message(update, response)
        if missing:
            miss_df = coin_df[coin_df.Status == "missing"]
            counts = coin_df.Status.value_counts().to_dict()
            if "collected" not in counts.keys():
                response = f"🤷 These coins are likely so new that they are not even tracked in the source DB yet."
                return await self.return_message(update, response)
            elif len(miss_df) == 0:
                response = (
                    f"🚀 Great! All those {counts['collected']} coins were collected"
                )
                return await self.return_message(update, response)
            else:
                fraction = counts['collected']/(counts['collected']+counts['missing'])
                emoji = self.db._emoji(fraction)
                response = f"{emoji} {counts['collected']}/{counts['collected']+counts['missing']} were collected ({fraction*100:.2f}%)!"
            await self.return_message(update, response)
            coin_df = miss_df

        # Remove years before the first year
        first_year = (
            coin_df[coin_df.Status != "unavailable"]
            .sort_values(by="Year", ascending=True)
            .Year.values[0]
        )
        coin_df = coin_df[coin_df.Year >= first_year]

        await self.report_series(update, coin_df)

    async def report_series(self, update, coin_df: pd.DataFrame, special: bool = False):
        """
        Report the search status of a series of results.
        """
        message = self._message(update)
        msg_counter = 0
        image_cache = {}
        dict_mapper = {"unavailable": "⚫", "collected": "✅", "missing": "❌"}
        for j, (i, row) in enumerate(coin_df.iterrows()):
            status = row["Status"]
            icon = dict_mapper[status]

            if special:
                if pd.isna(row.Link):
                    image = None
                elif row.Link:
                    image = image_cache.get(row.Link)
                    if row.Link not in image_cache:
                        image = get_file_content(row.Link)
                        image_cache[row.Link] = image
                else:
                    image = None
                match = get_tuple(
                    row.Country, row.Year, row["Source"], name=row.Name, isspecial=True
                )
            else:
                match = get_tuple(
                    row.Country, row.Year, row["Source"], value=row["Coin Value"]
                )

            meta = ""
            if special and status.lower() == 'collected':
                # Special coins display collector and collection date
                collector = row["Collector"]
                collected = row['Collected']
                delimiter = "" if pd.isna(collector) and pd.isna(collected)  else " "
                if not pd.isna(collector) or not pd.isna(collected):
                    meta += f" ("
                if not pd.isna(collector):
                    meta += f"by {collector}{delimiter}"
                if not pd.isna(collected):
                    prefix = "before" if str(collected) == '01.01.2024' else "on"
                    meta += f"{prefix} {collected}"

            if status != "unavailable" and row["Amount"] > 0:
                prefix = "; " if "(" in meta else " ("
                meta += f"{prefix}Mints: " + large_int_to_readable(row["Amount"] * 1000)
            if "(" in meta:
                meta += ")"
            stat_txt = status.upper()
            stat_txt += f" (Staged by {row.Collector})" if row["Staged"] else ""

            response = f"{match}:\n{icon}{stat_txt}{icon}{meta}"

            if special:
                if image is None:
                    response = response.replace("(Mints:", "📷 No picture 📷(Mints:")
                    await message.reply_text(response, parse_mode="Markdown")
                else:
                    try:
                        await message.reply_photo(
                            photo=image, caption=response, parse_mode="Markdown"
                        )
                    except Exception as exc:
                        logger.warning(f"Failed to send special coin image: {exc}")
                        response = response.replace("(Mints:", "📷 No picture 📷(Mints:")
                        await message.reply_text(response, parse_mode="Markdown")
            else:
                await message.reply_text(response, parse_mode="Markdown")
            msg_counter += 1
            await asyncio.sleep(0.2)
            if msg_counter % 10 == 0:
                await asyncio.sleep(1)

    def extract_features(self, llm_output: str) -> Tuple[str, int, str]:
        """
        Extracts the country, year, value, and source from the LLM output.

        Args:
            llm_output: The output from the LLM model.

        Returns:
            Tuple[str, int, str, str]: The country, year, value, and source.
        """
        c = get_feature_value(llm_output, "country")
        value = get_feature_value(llm_output, "value").lower().strip()
        value = (
            value.replace("€", " euro")
            .replace("cents", "cent")
            .replace("euros", "euro")
            .replace("euro cent", "cent")
            .replace("  ", " ")
            .replace(' ct', ' cent')
            .strip()
        )

        if (
            "cent" not in value
            and "euro" not in value
            and not any([x in value for x in MISS_HINTS])
            and value.strip() != ""
        ):
            if int(value) in [5, 10, 20, 50]:
                value += " cent"

        year = get_feature_value(llm_output, "year")
        logger.debug(f"Raw features {c}, {value}, {year}")
        try:
            year = int(year)
        except ValueError:
            year = -1

        country = c.strip().lower().replace(".", "")
        return country, year, value

    async def get_year_from_full(self, update, text: str) -> int:
        years = []
        for word in text.split(" "):
            y = get_year(word)
            if y < 1999 or y > CURRENT_YEAR:
                continue
            years.append(y)
        if len(years) > 1:
            await self.return_message(update, f"Found more than one year {years}, try again!")
            return -1
        elif len(years) == 0:
            return -1
        return years[0]

    async def search_special_coin(self, update: Update, message: str):
        """Filter commemorative coins and rank matches by subject when provided."""
        # User asked for a special/commemorative coin
        text = message[len("special") :].strip()
        user_id = self._user_id(update)

        # Extract basic features
        year = await self.get_year_from_full(update, text)
        country, matched = fuzzy_search_country(text)
        source = None
        for x in text.split(" "):
            if x.upper() in ["A", "D", "F", "G", "J"]:
                source = x.lower()

        logger.debug(
            f"Special coin: {text}, Country: {country}, Year: {year}, Source: {source}"
        )
        coin_df = self.db.df[self.db.df["Special"]]

        num_specials = len(coin_df)
        query = ""
        if year != -1:
            coin_df = coin_df[coin_df["Year"] == year]
            query += f"`Year: {year}`, "
            logger.debug(f"After Year {year}: {len(coin_df)} entries remain")
        if country != "":
            coin_df = coin_df[coin_df["Country"] == country]
            query += f"`Country: {country.capitalize()}`, "
            logger.debug(f"After country {country}: {len(coin_df)} entries remain")
        if source is not None:
            coin_df = coin_df[coin_df.Source == source]
            logger.debug(f"After source {source}: {len(coin_df)} entries remain")

        text = text.replace(str(year), "").replace(matched, "").strip()
        logger.debug(f"Remaining text: {text}")
        if len(text.split(" ")) > 0 and len(text) > 0 and len(coin_df) > 0:
            # The query contains more information. Pass this to the vectorstorage
            coin_df = self.vectorstorage.query(text, coin_df)
            query += f"`Description: {text}`"
            index = True
        else:
            index = False

        if len(coin_df) == 0:
            await self.return_message(
                update,
                f"For your special coin with:\n{query}\nthere are no special 2 euro coins. Please retry!",
            )
            return
        elif not index and len(coin_df) == num_specials:
            await self.return_message(
                update, "Be more specific, the query could not be parsed. Please retry!"
            )
            return

        if coin_df.Status.values[0] == "missing":
            self.user_prefs[user_id]["last_found_coin"] = (
                coin_df.Country.values[0],
                coin_df.Year.values[0],
                "2 euro",
                coin_df.Source.values[0],
                True,
                coin_df.Name.values[0],
                coin_df.Amount.values[0]
            )
            stage_button = [
                [
                    InlineKeyboardButton(
                        "Stage first special coin for collection!",
                        callback_data="stage",
                    )
                ]
            ]
            stage_markup = InlineKeyboardMarkup(stage_button)
            stage_msg = "You can stage the *first* match"
        else:
            stage_msg = ""
            stage_markup = None

        if not index:
            await self.return_message(
                update,
                f"Found {len(coin_df)} special coins for your query:\n{query}",
            )
            # coin_df = coin_df.sort_values(by=["Year", "Country", "Name"])
            await self.report_series(update, coin_df, special=True)

            await self.return_message(
                update,
                f"Those were all related special coins. {stage_msg}",
                reply_markup=stage_markup,
            )
            return

        await self.return_message(
            update,
            f"Results for your special coin query:\n{query}.\n{stage_msg}",
            reply_markup=stage_markup,
        )
        # Performed vector index lookup, so needs to enter loop to potentially display more
        self.user_prefs[user_id]["data"] = coin_df
        await self.keep_displaying_special(update, user_id=user_id)

    async def keep_displaying_special(self, update, user_id: int, start_index: int = 0):
        """
        Displays a slice of the DataFrame and asks if the user wants to see more.

        Args:
            update: The Update object used to send messages. Contains the user ID
                and thus also the data to display
            user_id: The user ID.
            start_index: The index to start slicing the DataFrame from.
        """
        message = self._message(update)
        coin_df = self.user_prefs[user_id]["data"]
        end_index = start_index + 5
        slice_df = coin_df.iloc[start_index:end_index]

        # Display these coins using the existing report_series method
        if not slice_df.empty:
            await self.report_series(update, slice_df, special=True)
        else:
            await self.return_message(update, "No more special coins to display.")
            return

        # Check if there are more items to display
        if end_index < len(coin_df):
            # Send a message with a button asking if the user wants to see more
            keyboard = [
                [
                    InlineKeyboardButton(
                        "Show more", callback_data=f"showmore_{end_index}"
                    )
                ]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            await message.reply_text(
                "Would you like to see more?", reply_markup=reply_markup
            )
        else:
            await message.reply_text("Those were all special coins 🙂")

    async def callback_query_handler(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        Handles callback queries for pagination of special coins display.
        """
        query = update.callback_query
        await query.answer()
        user_id = query.from_user.id

        # Extract the index from the callback data
        msg = query.data

        if msg.startswith("showmore_"):
            _, start_index = query.data.split("_")
            start_index = int(start_index)
            logger.debug(
                f"Continue displaying from entry {start_index} for user {user_id}"
            )

            # Continue displaying special coins starting from the next index
            await self.keep_displaying_special(
                query, user_id=user_id, start_index=start_index
            )
        elif msg.startswith("stage"):
            await self.stage_coin(update=query, user_id=user_id)
        else:
            logger.error(f"Unknown query for callback handler {msg}")

    async def stage_coin(self, update, user_id):
        # Seems like user_id has to be passed since within the query handler, the ID of a single user changes
        country, year, value, source, is_special, name, amount = self.user_prefs[user_id][
            "last_found_coin"
        ]

        if not is_special:

            row_indexes = self.db.df.index[
                (self.db.df["Country"] == country)
                & (self.db.df["Coin Value"] == value)
                & (self.db.df["Year"] == year)
                & (
                    (
                        (self.db.df["Country"] == "germany")
                        & (self.db.df["Source"] == source)
                    )
                    | (
                        (self.db.df["Country"] != "germany")
                        & (self.db.df["Source"].isna())
                    )
                )
                & ~self.db.df.Special
            ]
        else:
            row_indexes = self.db.df.index[
                (self.db.df["Country"] == country)
                & (self.db.df["Year"] == year)
                & (self.db.df["Name"] == name)
                & (
                    (
                        (self.db.df["Country"] == "germany")
                        & (self.db.df["Source"] == source)
                    )
                    | (
                        (self.db.df["Country"] != "germany")
                        & (self.db.df["Source"].isna())
                    )
                )
                & self.db.df.Special
            ]
        assert len(row_indexes) == 1, f"More than one row {len(row_indexes)}"

        completed_before = (
            self.db.completed_slices(country, year, value, source)
            if not is_special
            else {}
        )
        self.db.df.at[row_indexes[0], "Staged"] = True
        self.db.df.at[row_indexes[0], "Collector"] = self.user_prefs[user_id][
            "username"
        ]
        # NOTE: In case coin was previously unavailable (e.g., because it is new), now set to missing, otherwise stats are wrong
        self.db.df.at[row_indexes[0], "Status"] = "missing"
        self.db.save_df()

        if not is_special:
            completed_after = self.db.completed_slices(country, year, value, source)
            newly_completed = [
                (dimensions, name, count)
                for (dimensions, name), count in completed_after.items()
                if (dimensions, name) not in completed_before
            ]
            if newly_completed:
                newly_completed.sort(key=lambda item: -item[0])
                if newly_completed[0][0] == 2:
                    celebration = "🏆🥇🤩 Incredible! You completed a major collection milestone!"
                else:
                    celebration = "🏆 You completed a coin collection!"
                for dimensions, name, count in newly_completed:
                    icon = "🏆🥇🤩" if dimensions == 2 else "🏆"
                    coin_word = "coin" if count == 1 else "coins"
                    celebration += f"\n{icon} {name}: {count} {coin_word}"
                celebration += "\nAll available coins are collected or staged!"
                await self.return_message(update, celebration)

        if self.slack:
            match = get_tuple(country, year, source, value=value, isspecial=is_special, name=name)
            amount = amount / 1000
            response = f"🚀🥳 Hooray! The coin {match} was just staged 🤩"
            self.slackbot(
                    f"User {self.user_prefs[user_id]['username']}: {response} (Amount: {amount:.2f}M)"
            )



        # Subsequently print status update
        await self.return_message(
            update,
            self.db.status_delta(year=year, value=value, country=country),
        )

    async def search_coin_in_db(
        self, update, context: ContextTypes.DEFAULT_TYPE, message: str | None = None,
        *, photo: CoinPhoto | None = None,
    ):
        """Look up a typed description or one obtained from a photo."""

        try:
            user_id = self._user_id(update)
            if message is None:
                message = update.message.text
            logger.debug(f"Received: {message}")

            if message.lower().startswith("special"):
                return await self.search_special_coin(update, message)

            if photo is None and sane_no_country(message):
                message += " Germany "

            if photo is not None:
                country, year, value, source = photo.regular_fields()
            elif contains_germany(message, threshold=99):
                output = self.ger_llm(message).lower()
                logger.debug(f"German model says {output}")
                if any([x in output for x in MISS_HINTS]) or any(
                    [x not in output for x in ["source", "year", "country", "value"]]
                ):
                    await self.return_message(
                        update,
                        text=output
                        + "\nFor a German coin, you need to provide the features `year`, `country`, `coin value` and `mint location` (A, D, F, G or J)",
                    )
                    return

                source = get_feature_value(output, "source").lower()
            else:
                output = self.eu_llm(message, history=False).lower()
                logger.debug(f"EU model says {output}")
                if any([x in output for x in MISS_HINTS]) or any(
                    [x not in output for x in ["year", "country", "value"]]
                ):
                    await self.return_message(
                        update,
                        text=output
                        + "\nYou need to provide the features `year`, `country` and `coin value`",
                    )
                    return
                source = None
            if photo is None:
                country, year, value = self.extract_features(output)
            logger.debug(f"Features for lookup: {country, year, value, source}")

            # Search in the dataframe
            coin_df = self.db.df[
                (self.db.df["Country"] == country)
                & (self.db.df["Coin Value"] == value)
                & (self.db.df["Year"] == year)
                & (
                    (
                        (self.db.df["Country"] == "germany")
                        & (self.db.df["Source"] == source)
                    )
                    | (
                        (self.db.df["Country"] != "germany")
                        & (self.db.df["Source"].isna())
                    )
                )
                & (~self.db.df.Special)
            ]

            match = get_tuple(country, year, source, value=value)

            # Respond to the user
            if len(coin_df) == 0:
                response = f"🤷🏻‍♂️ The coin {match} was not found. Check your input 🧐"
                logger.info(f"Returns: {response}\n")
                await self.return_message(update, response)
                return

            coin_status = coin_df["Status"].values[0]
            coin_staged = bool(coin_df["Staged"].values[0])
            amount = coin_df["Amount"].values[0]
            collector = coin_df["Collector"].values[0]
            collected = coin_df['Collected'].values[0]

            stage_markup = None
            found_new = False
            if coin_staged:
                response = f"Cool!😎 Coin {match} not yet in collection, BUT already staged by {collector}!"
            elif coin_status == "unavailable" and year == CURRENT_YEAR:
                response = f"🔮 Hooray! Your coin {match} is so NEW that it is not even tracked in the database!"
                amount = 0
                found_new = True
            elif coin_status == "unavailable":
                response = f"🤯 Are you sure? The coin {match} should not exist. If you indeed have it, it's a SUPER rare find!🦄"
                amount = 0
                found_new = True
            elif coin_status == "missing":
                response = (
                    f"🚀🎉 Hooray! The coin {match} is not yet in the collection 🤩"
                )
                found_new = True

            elif coin_status == "collected":
                response = f"😢 No luck! The coin {match} was already collected"
                delimiter = "" if pd.isna(collector) and pd.isna(collected)  else " "
                if not pd.isna(collector) or not pd.isna(collected):
                    response += f" ("
                if not pd.isna(collector):
                    response += f"by {collector}{delimiter}"
                if not pd.isna(collected):
                    prefix = "before" if str(collected) == '01.01.2024' else "on"
                    response += f"{prefix} {collected}"
                if not pd.isna(collector) or not pd.isna(collected):
                    response += ")"
                else:
                    response += " 😢"
            else:
                response = "❓Coin not found."

            if found_new:
                self.user_prefs[user_id]["last_found_coin"] = (
                    country,
                    year,
                    value,
                    source,
                    False,
                    "N.A.",
                    amount
                )
                stage_button = [
                    [
                        InlineKeyboardButton(
                            "Stage coin for collection!", callback_data="stage"
                        )
                    ]
                ]
                stage_markup = InlineKeyboardMarkup(stage_button)

            response = response.split("\n")[0]
            await self.return_message(
                update, response, amount=amount, reply_markup=stage_markup
            )

        except Exception as e:
            await self._message(update).reply_text(f"An error occurred: {e}")

    def run(self):
        logger.info("Starting bot")
        self.start_periodic_reload()
        self.application.run_polling()

    def set_llms(self):
        self.eu_llm = LLM(
            model=self.base_llm,
            token=self.llm_token,
            task_prompt="You are a feature extractor! Extract 3 features, the english (!) country name, the coin value (in euro or cents) and the year. Never give the coin value in fractional values, use 10 cent rather than 0.1 euro, but use 2 euro, not 200 cents.  Use a colon (:) before each feature value. Always reply with values for all three features, if one is missing reply with `Missing feature` for that feature. E.g., `year: 2020\n value: Missing feature\n Country: Finland`.  Be concise and efficient!",
            temperature=0.6,
        )
        self.ger_llm = LLM(
            model=self.base_llm,
            token=self.llm_token,
            task_prompt=(
                "You are a feature extractor! Extract 4 features, Country, the coin value (in euro or cents), year and source. The source is given as single character, A, D, F, G or J. Never give the coin value in fractional values, use 10 cent rather than 0.1 euro, but use 2 euro, not 200 cents. If one of the three features is missing reply simply with `Missing feature`. Do not overlook the source!"
                "Use a colon (:) before each feature value and separate each feature by newlines. Be concise and efficient!"
            ),
            temperature=0.6,
        )
        self.joke_llm = LLM(
            model=self.base_llm,
            token=self.llm_token,
            task_prompt=(
                "Tell me a very short joke about the following coin. Start with `Here's a funny story about your coin:`"
            ),
            temperature=1.0,
        )
