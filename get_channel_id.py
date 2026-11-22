import asyncio
import os

import twitchio
from dotenv import load_dotenv

load_dotenv()

async def main() -> None:
    async with twitchio.Client(
        client_id=os.environ["TWITCH_CLIENT_ID"],
        client_secret=os.environ["TWITCH_CLIENT_SECRET"],
    ) as client:
        await client.login()
        users = await client.fetch_users(logins=["bot_username", "channel_username"])
        for user in users:
            print(f"{user.name}: {user.id}")

asyncio.run(main())