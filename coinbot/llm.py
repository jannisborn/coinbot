import re

import numpy as np
from openai import OpenAI

INSTRUCTION_MESSAGE_1 = """
I'm helping you to identify & collect **rare** EURO coins. Just ask me about a coin. I always need the value, the country and the year of the coin. I will let you know how many times the coin was minted and if it's already available in Jannis' coin collection. 
If it's not in the collection, please keep it and give it to Jannis soon, I'm sure he will be happy 🤩 \n
For example, if you write: \n\n`Spain 2010 1 Euro`\n\n I will tell you that the coin was minted 40 million times but that it's already in Jannis' collection.

You can also send a photo of the national side of one euro coin. I'll use Fireworks to identify it. Add a caption like `20 Cent` to specify its value.

Remember that for German coins you also need to enter the minting site which is a single character (A, D, F, G, J), e.g.,: \n`20 Cent 2021 Germany D`.\

You can also request a list of coins, just start your message with `Series`, for example:
`Series France 2010` ➡️ Lists all coins from France from 2010.
`Series missing 2001` ➡️ Lists all coins from 2001 that are still missing in the collection.
"""
INSTRUCTION_MESSAGE_2 = """
To search a 2 Euro special coin (the official term is "commemorative coin"), use the "Special" keyword:
`Special Austria` ➡️ Lists all special coins from Austria.
`Special Germany 2015` ➡️ Lists all special coins from Germany from 2015.
`Special Olympics` ➡️ Lists all special coins with the word "Olympics" in the name.
`Special Germany Hamburg 2023` ➡️ Lists all German special coins from 2023 related to Hamburg.

Last, to get a report about the current collection status write: `Status`
Write `Status 02.01.2024` to see the DB collection status as of that date.
Write `Status Diff 02.01.2024 26.07.2024` to see the delta in the status between those dates.
Write `Status Staged` to see the delta between the DB with and without staged coins.

Write `Staged` to see all coins that are soon-to-be-added in the collection.
Write `Hoarders` to see a list of the most successful collectors.

If you need to see this message again, just type `help`.
Now you're ready! Get started and happy coin collecting 😊
"""


def get_feature_value(output: str, feature: str) -> str:
    if feature not in output:
        return ""
    value = output.split(f"{feature}:")[-1].split("\n")[0].strip()
    cleaned_value = re.sub(r'[!@#$%^&*()_+\-=\[\]{};\'\\:"|,.<>\/?]', "", value)
    return cleaned_value


class LLM:
    def __init__(
        self,
        token: str,
        task_prompt: str,
        model: str = "accounts/fireworks/models/deepseek-v4p1-flash-1017",
        temperature: float = 0.7,
        remind_task: int = 10,
    ):
        self.token = token
        self.temperature = temperature
        self.task = task_prompt
        self.message_history = [{"role": "system", "content": task_prompt}]
        self.model = model
        self.client = OpenAI(
            api_key=token, base_url="https://api.fireworks.ai/inference/v1"
        )
        self.reminder = remind_task
        self.counter = 0

    def _add_to_message_history(self, role: str, content: str):
        self.message_history.append({"role": role, "content": content})

    def send_message(self, message: str, history: bool = True):
        if self.counter > 0 and self.counter % self.reminder == 0:
            self._add_to_message_history("user", f"Remember the task: {self.task}")
        # Add user's message to the conversation history.
        self._add_to_message_history("user", message)
        response = self.client.chat.completions.create(
            model=self.model,
            messages=self.message_history,
            stream=True,
            temperature=self.temperature,
        )

        # Process and stream the response.
        response_content = ""
        self.counter += 1

        if not history:
            self.message_history = self.message_history[:-1]

        for chunk in response:
            if not chunk.choices:
                continue
            delta = chunk.choices[0].delta.content
            if delta:
                response_content += delta
                yield delta
        if history:
            self._add_to_message_history("assistant", response_content)

    def __call__(self, *args, **kwargs):
        response = self.send_message(*args, **kwargs)
        full_text = "".join([part for part in response])
        return full_text


class Embedding:
    def __init__(self, token: str, model: str = "fireworks/qwen3-embedding-8b"):
        self.token = token
        self.model = model
        self.client = OpenAI(
            api_key=self.token, base_url="https://api.fireworks.ai/inference/v1"
        )

    def embed(self, message: str):
        response = self.client.embeddings.create(model=self.model, input=message)
        return np.array(response.data[0].embedding)

    def __call__(self, *args, **kwargs):
        return self.embed(*args, **kwargs)
