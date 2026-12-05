import os
import json
import time
import random
import asyncio
from datetime import datetime
import pytz
from aiohttp import web
from telethon import TelegramClient, events
from telethon.sessions import StringSession
from telethon.errors import FloodWaitError

# --- CONFIG ---
API_ID = int(os.environ.get("API_ID"))
API_HASH = os.environ.get("API_HASH")
PORT = int(os.environ.get("PORT", 8080))
IST = pytz.timezone("Asia/Kolkata")

# --- SAFE BROADCAST (6-12 sec gap + FloodWait protection) ---
async def send_to_all_groups(client, msg_text):
    sent_count = 0
    async for dialog in client.iter_dialogs():
        if dialog.is_group:
            try:
                await client.send_message(dialog.id, msg_text)
                sent_count += 1
                await asyncio.sleep(random.uniform(6.0, 12.0))
            except FloodWaitError as e:
                await asyncio.sleep(e.seconds + 5)
            except Exception:
                await asyncio.sleep(4)
    return sent_count

# --- HAR ID KE LIYE ALAG BOT INSTANCE ---
async def run_account(key_name, session_str):
    data_file = f"data_{key_name}.json"

    def load_data():
        if os.path.exists(data_file):
            with open(data_file, "r") as f:
                return json.load(f)
        return {
            "dm_reply": "Hey abhi thoda busy hu baad me baat krta hu",
            "replied_dms": [],
            "schedules": []
        }

    def save_data():
        with open(data_file, "w") as f:
            json.dump(data, f, indent=2)

    data = load_data()
    client = TelegramClient(StringSession(session_str), API_ID, API_HASH)

    # 1. DM Auto-Reply set karna (Saved Messages se)
    @client.on(events.NewMessage(outgoing=True, pattern=r"^\.setdm (.+)"))
    async def set_dm_cmd(event):
        data["dm_reply"] = event.pattern_match.group(1).strip()
        save_data()
        await event.edit(f"DM auto reply update ho gaya:\n{data['dm_reply']}")

    # 2. Daily Schedule (Unlimited, Saare GCs ke liye)
    @client.on(events.NewMessage(outgoing=True, pattern=r"^\.daily (\d{2}:\d{2}) (.+)"))
    async def daily_cmd(event):
        time_str = event.pattern_match.group(1)
        msg = event.pattern_match.group(2).strip()
        sched_id = str(int(time.time() * 1000))[-5:]
        data["schedules"].append({
            "id": sched_id,
            "time": time_str,
            "msg": msg,
            "last_sent": ""
        })
        save_data()
        await event.edit(f"Daily schedule set ho gaya roz {time_str} IST par saare GCs me jayega\nID: {sched_id}")

    @client.on(events.NewMessage(outgoing=True, pattern=r"^\.listschedule$"))
    async def list_sched_cmd(event):
        if not data["schedules"]:
            await event.edit("Koi schedule set nahi hai")
            return
        lines = [f"Active Schedules ({key_name}):"]
        for s in data["schedules"]:
            lines.append(f"ID {s['id']} | {s['time']} IST | {s['msg']}")
        await event.edit("\n".join(lines))

    @client.on(events.NewMessage(outgoing=True, pattern=r"^\.delschedule (\w+)"))
    async def del_sched_cmd(event):
        target_id = event.pattern_match.group(1)
        before = len(data["schedules"])
        data["schedules"] = [s for s in data["schedules"] if s["id"] != target_id]
        save_data()
        if len(data["schedules"]) < before:
            await event.edit(f"Schedule {target_id} delete ho gaya")
        else:
            await event.edit("Ye ID nahi mili")

    # 3. Manual Broadcast (Jab mann kare saare GCs me bhejein)
    @client.on(events.NewMessage(outgoing=True, pattern=r"^\.all (.+)"))
    async def broadcast_all_cmd(event):
        msg = event.pattern_match.group(1).strip()
        await event.edit("Saare groups me safely message bhej raha hu...")
        count = await send_to_all_groups(client, msg)
        await event.edit(f"Done! {count} groups me message bhej diya gaya")

    # Fixed 1-Time DM Auto-Reply
    @client.on(events.NewMessage(incoming=True, func=lambda e: e.is_private))
    async def dm_auto_reply(event):
        sender = await event.get_sender()
        if not sender or sender.bot:
            return
        uid = sender.id
        if uid not in data["replied_dms"]:
            data["replied_dms"].append(uid)
            save_data()
            await asyncio.sleep(random.uniform(5, 10))
            async with client.action(event.chat_id, "typing"):
                await asyncio.sleep(random.uniform(2, 4))
            await event.reply(data["dm_reply"])

    # Scheduler Loop
    async def scheduler_loop():
        while True:
            now_ist = datetime.now(IST)
            curr_hm = now_ist.strftime("%H:%M")
            curr_date = now_ist.strftime("%Y-%m-%d")
            changed = False

            for s in list(data["schedules"]):
                try:
                    if s["time"] == curr_hm and s.get("last_sent") != curr_date:
                        s["last_sent"] = curr_date
                        changed = True
                        asyncio.create_task(send_to_all_groups(client, s["msg"]))
                except Exception:
                    pass
            if changed:
                save_data()
            await asyncio.sleep(15)

    try:
        await client.start()
        print(f"[{key_name}] Successfully started!")
        asyncio.create_task(scheduler_loop())
        await client.run_until_disconnected()
    except Exception as e:
        print(f"[{key_name}] Error/Stopped: {e}")

# --- KEEP-ALIVE WEB SERVER ---
async def handle_ping(request):
    return web.Response(text="Multi-ID Bot is alive!")

async def start_web_server():
    app = web.Application()
    app.router.add_get("/", handle_ping)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()

async def main():
    await start_web_server()
    tasks = []
    for k, v in os.environ.items():
        if k.startswith("SESSION_") and v.strip():
            tasks.append(run_account(k, v.strip()))

    if not tasks:
        print("Koi SESSION_ variable nahi mila! Render Environment me SESSION_1 add karein.")
        while True:
            await asyncio.sleep(60)
    else:
        await asyncio.gather(*tasks)

if __name__ == "__main__":
    asyncio.run(main())
