"""Discord and Matrix card adapters for the audit approval relay.

They reuse the bot's existing Discord and Matrix connections. They do not
go through the AI engine or the tool registry.
"""

import asyncio
import logging

import discord

from .lead import APPROVE_EMOJI, SKIP_EMOJI

logger = logging.getLogger(__name__)


async def _wait(check, timeout, step=1.0):
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while not check():
        if loop.time() >= end:
            return False
        await asyncio.sleep(step)
    return True


class DiscordCards:
    name = "discord"
    label = "Discord"
    markdown = True

    def __init__(self, observer, channel_id):
        self.observer = observer
        self.channel_id = str(channel_id)

    @property
    def client(self):
        return getattr(self.observer, "client", None)

    @property
    def bot_user_id(self):
        user = getattr(self.client, "user", None)
        return str(user.id) if user else None

    async def ready(self, timeout=60):
        return await _wait(lambda: bool(self.client and self.client.is_ready()), timeout)

    async def _channel(self):
        channel = self.client.get_channel(int(self.channel_id))
        if channel is None:
            channel = await self.client.fetch_channel(int(self.channel_id))
        return channel

    async def check_private(self):
        """Return a reason when the channel is not private, else None."""
        try:
            channel = await self._channel()
        except Exception:
            return "the channel could not be found; check RATIAUDIT_DISCORD_CHANNEL_ID and bot access"
        guild = getattr(channel, "guild", None)
        if guild is None:
            return "the channel is not in a server"
        if channel.permissions_for(guild.default_role).view_channel:
            return "@everyone can view this channel"
        return None

    async def post(self, text):
        channel = await self._channel()
        sent = await channel.send(text, allowed_mentions=discord.AllowedMentions.none())
        return str(sent.id)

    async def add_choices(self, message_id):
        message = (await self._channel()).get_partial_message(int(message_id))
        for emoji in (APPROVE_EMOJI, SKIP_EMOJI):
            await message.add_reaction(emoji)

    async def edit(self, message_id, text):
        message = (await self._channel()).get_partial_message(int(message_id))
        await message.edit(content=text, allowed_mentions=discord.AllowedMentions.none())


class MatrixCards:
    name = "matrix"
    label = "Matrix"
    markdown = False

    def __init__(self, observer, room_id):
        self.observer = observer
        self.channel_id = str(room_id)

    @property
    def client(self):
        return getattr(self.observer, "client", None)

    @property
    def bot_user_id(self):
        return getattr(self.client, "user_id", None)

    async def ready(self, timeout=60):
        return await _wait(lambda: bool(self.client and self.channel_id in getattr(self.client, "rooms", {})), timeout)

    async def check_private(self):
        """Return a reason when the room is not invite-only, else None."""
        try:
            response = await self.client.room_get_state_event(self.channel_id, "m.room.join_rules")
        except Exception:
            return "the room join rule could not be read"
        content = getattr(response, "content", None)
        rule = content.get("join_rule") if isinstance(content, dict) else None
        if rule != "invite":
            return f"the room join rule is {rule!r}, not 'invite'"
        return None

    async def _send(self, message_type, content):
        from nio import RoomSendResponse

        response = await self.client.room_send(self.channel_id, message_type, content,
                                               ignore_unverified_devices=True)
        if not isinstance(response, RoomSendResponse):
            raise RuntimeError(f"Matrix send failed: {getattr(response, 'message', response)}")
        return response.event_id

    async def post(self, text):
        return await self._send("m.room.message", {"msgtype": "m.text", "body": text})

    async def add_choices(self, message_id):
        for emoji in (APPROVE_EMOJI, SKIP_EMOJI):
            await self._send("m.reaction", {"m.relates_to": {
                "rel_type": "m.annotation", "event_id": message_id, "key": emoji}})

    async def edit(self, message_id, text):
        await self._send("m.room.message", {
            "msgtype": "m.text", "body": "* " + text,
            "m.new_content": {"msgtype": "m.text", "body": text},
            "m.relates_to": {"rel_type": "m.replace", "event_id": message_id},
        })
