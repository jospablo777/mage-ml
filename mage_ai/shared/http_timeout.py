"""
Timeouts of the HTTP calls MageML makes itself: notifications (Slack, Teams, Discord, Google
Chat, Telegram, Opsgenie), a block run's status callback, metadata endpoints. Without one, a
server that accepted the connection and never answered held the calling thread forever
(I-925, as SMTP did in I-910).
"""
HTTP_TIMEOUT_SECONDS = 30
# The ECS task metadata endpoint answers locally, at once.
METADATA_TIMEOUT_SECONDS = 5
