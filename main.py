import asyncio
import logging
import os
from pathlib import Path

import twitchio
from aiohttp import web
from dotenv import load_dotenv
from twitchio import eventsub
from twitchio.ext import commands

load_dotenv()

# http://localhost:4343/oauth?scopes=channel%3Abot%20channel%3Aread%3Asubscriptions%20user%3Abot%20user%3Aread%3Achat%20moderator%3Aread%3Afollowers&force_verify=true

LOGGER = logging.getLogger(__name__)
OVERLAY_HOST = "127.0.0.1"
OVERLAY_PORT = 8000
OVERLAY_FILE = Path(__file__).with_name("overlay.html")
overlay_clients: set[web.WebSocketResponse] = set()

def setting(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Missing {name} in .env")
    return value


CLIENT_ID = setting("TWITCH_CLIENT_ID")
CLIENT_SECRET = setting("TWITCH_CLIENT_SECRET")
BOT_ID = setting("TWITCH_BOT_ID")
CHANNEL_ID = setting("TWITCH_CHANNEL_ID")

# api cache
BADGE_IMAGES: dict[tuple[str, str], str] = {}
CHANNEL_ICONS: dict[str, str] = {}

SUBSCRIBERS: dict[str, set[str]] = {}
SUBSCRIBERS_LOADED: set[str] = set()

async def serve_overlay(_: web.Request) -> web.FileResponse:
    return web.FileResponse(OVERLAY_FILE)


async def overlay_websocket(request: web.Request) -> web.WebSocketResponse:
    websocket = web.WebSocketResponse(heartbeat=30)
    await websocket.prepare(request)
    overlay_clients.add(websocket)
    try:
        async for _ in websocket:
            pass
    finally:
        overlay_clients.discard(websocket)
    return websocket


async def load_badges(bot: commands.AutoBot) -> None:
    badge_sets = await bot.fetch_badges()

    users = await bot.fetch_users(ids=[CHANNEL_ID])
    if users:
        badge_sets.extend(await users[0].fetch_badges())

    for badge_set in badge_sets:
        for version in badge_set.versions:
            key = (badge_set.set_id, version.id)
            BADGE_IMAGES[key] = version.image_url_2x

async def update_subscribers(bot: commands.AutoBot) -> None:
    users = await bot.fetch_users(ids=[CHANNEL_ID])
    if not users:
        return

    # Remove the broadcaster from the cache so that we can reload the subscriber list
    SUBSCRIBERS.pop(users[0].id, None)
    SUBSCRIBERS_LOADED.discard(users[0].id)

    broadcaster = users[0]

    try:
        result = await broadcaster.fetch_broadcaster_subscriptions()

        subscribers: set[str] = set()
        subscriber_names: list[str] = []

        async for subscription in result.subscriptions:
            subscribers.add(subscription.user.id)
            subscriber_names.append(subscription.user.display_name)

        SUBSCRIBERS[broadcaster.id] = subscribers
        SUBSCRIBERS_LOADED.add(broadcaster.id)

        print(f"Loaded {len(subscribers)} subscribers:")
        for name in sorted(subscriber_names, key=str.lower):
            print(f"- {name}")

    except twitchio.HTTPException as exc:
        LOGGER.warning("Could not load subscribers: %s", exc)

async def broadcast_control(payload: dict) -> None:
    print(f"Broadcasting message: {payload}")
    for websocket in tuple(overlay_clients):
        if websocket.closed:
            overlay_clients.discard(websocket)
            continue
        try:
            await websocket.send_json(payload)
        except ConnectionResetError:
            LOGGER.info("OBS overlay disconnected while sending a chat message.")
            overlay_clients.discard(websocket)


class ChatBot(commands.AutoBot):
    def __init__(self) -> None:
        super().__init__(
            client_id=CLIENT_ID,
            client_secret=CLIENT_SECRET,
            bot_id=BOT_ID,
            owner_id=CHANNEL_ID,
            prefix="!",
            subscriptions=[
                eventsub.ChatMessageSubscription(
                    broadcaster_user_id=CHANNEL_ID,
                    user_id=BOT_ID,
                ),
                eventsub.ChatMessageDeleteSubscription(
                    broadcaster_user_id=CHANNEL_ID,
                    user_id=BOT_ID,
                ),
                eventsub.ChatClearUserMessagesSubscription(
                    broadcaster_user_id=CHANNEL_ID,
                    user_id=BOT_ID,
                ),
                eventsub.ChannelSubscribeSubscription(
                    broadcaster_user_id=CHANNEL_ID
                ),
                eventsub.ChannelSubscriptionEndSubscription(
                    broadcaster_user_id=CHANNEL_ID
                ),
                eventsub.ChannelSubscribeMessageSubscription(
                    broadcaster_user_id=CHANNEL_ID
                ),
                eventsub.ChannelSubscriptionGiftSubscription(
                    broadcaster_user_id=CHANNEL_ID
                ),
            ],
            force_subscribe=True,
        )

    async def event_message(self, message: twitchio.ChatMessage) -> None:
        print(f"{message.chatter.name}: {message.text}")
        fragments = []
        
        for fragment in message.fragments:
            item = {
                "type": fragment.type,
                "text": fragment.text,
            }
    
            if fragment.emote is not None:
                item["emote_id"] = fragment.emote.id
            elif fragment.gif is not None:
                item["gif_url"] = fragment.gif.url
    
            fragments.append(item)
    
        badges = [
            {
                "set_id": badge.set_id,
                "id": badge.id,
                "url": BADGE_IMAGES.get((badge.set_id, badge.id)),
            }
            for badge in message.badges
        ]
    
        broadcaster = message.broadcaster
    
        subscriber_ids = SUBSCRIBERS.get(message.broadcaster.id, set())
    
        is_subscriber = (
            message.chatter.id in subscriber_ids
            or message.chatter.id == broadcaster.id
        )

        broadcaster_icon = None
        broadcaster = message.source_broadcaster

        if broadcaster is not None:
            broadcaster_icon = CHANNEL_ICONS.get(broadcaster.id)
    
            if broadcaster_icon is None:
                user = await broadcaster.user()
                broadcaster_icon = user.profile_image.url
                CHANNEL_ICONS[broadcaster.id] = broadcaster_icon
    
        color = message.chatter.color
        payload = {
            "message_id": message.id,
            "user_id": message.chatter.id,
            "broadcaster_icon": broadcaster_icon,
            "username": message.chatter.display_name,
            "fragments": fragments,
            "color": color.html if color is not None else None,
            "badges": badges,
            "subscription": is_subscriber, #message.chatter.subscriber,
            "moderator": message.chatter.moderator,
            "broadcaster": message.chatter.broadcaster,
            "vip": message.chatter.vip,
        }
        await broadcast_control(payload)

    async def event_message_delete(self, payload) -> None:
        await broadcast_control({
            "type": "delete",
            "message_id": payload.message_id,
        })

    async def event_chat_clear_user(self, payload) -> None:
        await broadcast_control({
            "type": "delete_user",
            "user_id": payload.user.id,
        })

    async def event_subscription(self, payload) -> None:
        #SUBSCRIBERS.setdefault(payload.broadcaster.id, set()).add(payload.user.id)
        await update_subscribers(self)

    async def event_subscription_message(self, payload) -> None:
        # Resubscriptions don't trigger channel.subscribe.
        #SUBSCRIBERS.setdefault(payload.broadcaster.id, set()).add(payload.user.id)
        await update_subscribers(self)

    async def event_subscription_end(self, payload) -> None:
        #SUBSCRIBERS.setdefault(payload.broadcaster.id, set()).discard(payload.user.id)
        await update_subscribers(self)

    async def event_subscription_gift(self, payload) -> None:
        # Gift events report the gifter and count, not the recipients.
        await update_subscribers(self)


async def main() -> None:
    app = web.Application()
    app.router.add_get("/", serve_overlay)
    app.router.add_get("/ws", overlay_websocket)
    runner = web.AppRunner(app)
    await runner.setup()
    try:
        site = web.TCPSite(runner, OVERLAY_HOST, OVERLAY_PORT)
        await site.start()
        LOGGER.info("OBS chat overlay available at http://%s:%s", OVERLAY_HOST, OVERLAY_PORT)
        async with ChatBot() as bot:
            await bot.login()
            await update_subscribers(bot)
            await load_badges(bot)
            await bot.start(
                with_adapter=True,
                load_tokens=True,
                save_tokens=True,
            )
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())