import requests

from mage_ai.services.google_chat.config import GoogleChatConfig
from mage_ai.shared.http_timeout import HTTP_TIMEOUT_SECONDS


def send_google_chat_message(
    config: GoogleChatConfig,
    message: str,
    title: str = 'Mage pipeline run status logs',
) -> None:
    requests.post(
        url=config.webhook_url,
        json={
            'text': '*{title}*\n{message}'.format(title=title, message=message),
        },
        timeout=HTTP_TIMEOUT_SECONDS,
    )
