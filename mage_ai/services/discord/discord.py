import requests

from mage_ai.services.discord.config import DiscordConfig
from mage_ai.shared.http_timeout import HTTP_TIMEOUT_SECONDS


def send_discord_message(config: DiscordConfig, message: str, title: str) -> None:
    summary = """
    **{title}**
    {message}
    """.format(title=title, message=message)

    requests.post(
        url=config.webhook_url,
        json={
            "content": summary
        },
        timeout=HTTP_TIMEOUT_SECONDS,
    )
