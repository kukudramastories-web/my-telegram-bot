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

# --- SAFE BROADCAST: ALL GROUPS ---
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

# --- SAFE BROADCAST: ACTIVE GROUPS ONLY ---
async def send_to_active_groups(client, active_ids, msg_text):
    sent_count = 0
    for chat_id in list(active_ids):
        try:
            await client.send_message(chat_id, msg_text)
            sent_count += 1
            await asyncio.sleep(random.uniform(6.0, 12.0))
        except FloodWaitError as e:
            await asyncio.sleep(e.seconds + 5)
        except Exception:
            await asyncio.sleep(4)
    return sent_count

# --- SEPARATE BOT INSTANCE FOR EACH ID ---
async def run_account(key_name, session_str):
    data_file = f"data_{key_name}.json"

    def load_data():
        if os.path.exists(data_file):
            with open(data_file, "r") as f:
                d = json.load(f)
                d.setdefault("active_groups", [])
                d.setdefault("schedules", [])
                d.setdefault("replied_dms", [])
                d.setdefault("dm_reply", "Hey, I'm a bit busy right now. I'll text you later.")
                return d
        return {
            "dm_reply": "Hey, I'm a bit busy right now. I'll text you later.",
            "replied_dms": [],
            "active_groups": [],
            "schedules": []
        }

    def save_data():
        with open(data_file, "w") as f:
            json.dump(data, f, indent=2)

    data = load_data()
    client = TelegramClient(StringSession(session_str), API_ID, API_HASH)

    # --- VERSION CHECK ---
    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*ping\s*$"))
    async def ping_cmd(event):
        await event.edit(f"Bot is LIVE ({key_name}) - All features ready!")

    # --- MANAGE ACTIVE GROUPS LIST ---
    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*addactive\s*$"))
    async def add_active_cmd(event):
        if not event.is_group:
            await event.edit("Use this command inside a group.")
            return
        cid = event.chat_id
        if cid not in data["active_groups"]:
            data["active_groups"].append(cid)
            save_data()
            await event.edit("Added to Active Groups list.")
        else:
            await event.edit("Already in Active Groups list.")
        await asyncio.sleep(3)
        await event.delete()

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*delactive\s*$"))
    async def del_active_cmd(event):
        if not event.is_group:
            await event.edit("Use this command inside a group.")
            return
        cid = event.chat_id
        if cid in data["active_groups"]:
            data["active_groups"].remove(cid)
            save_data()
            await event.edit("Removed from Active Groups list.")
        else:
            await event.edit("This group is not in the Active list.")
        await asyncio.sleep(3)
        await event.delete()

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*listactive\s*$"))
    async def list_active_cmd(event):
        if not data["active_groups"]:
            await event.edit("No active groups added yet.")
            return
        lines = [f"Active Groups ({len(data['active_groups'])}):"]
        for cid in data["active_groups"]:
            try:
                ent = await client.get_entity(cid)
                title = getattr(ent, "title", str(cid))
            except Exception:
                title = str(cid)
            lines.append(f"- {title} ({cid})")
        await event.edit("\n".join(lines))

    # --- 1. SET DM AUTO-REPLY ---
    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*setdm\s+(.+)"))
    async def set_dm_cmd(event):
        data["dm_reply"] = event.pattern_match.group(1).strip()
        save_data()
        await event.edit(f"DM auto-reply updated:\n{data['dm_reply']}")

    # --- 2. SCHEDULES (ALL GROUPS & ACTIVE GROUPS) ---
    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*daily\s+(\d{2}:\d{2})\s+(.+)"))
    async def daily_cmd(event):
        time_str = event.pattern_match.group(1)
        msg = event.pattern_match.group(2).strip()
        sched_id = str(int(time.time() * 1000))[-5:]
        data["schedules"].append({
            "id": sched_id,
            "type": "daily",
            "target": "all",
            "time": time_str,
            "msg": msg,
            "last_sent": ""
        })
        save_data()
        await event.edit(f"Daily schedule set for {time_str} IST (All Groups).\nID: {sched_id}")

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*activedaily\s+(\d{2}:\d{2})\s+(.+)"))
    async def active_daily_cmd(event):
        time_str = event.pattern_match.group(1)
        msg = event.pattern_match.group(2).strip()
        sched_id = str(int(time.time() * 1000))[-5:]
        data["schedules"].append({
            "id": sched_id,
            "type": "daily",
            "target": "active",
            "time": time_str,
            "msg": msg,
            "last_sent": ""
        })
        save_data()
        await event.edit(f"Daily schedule set for {time_str} IST (Active Groups only).\nID: {sched_id}")

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*activeevery\s+(\d+)\s+(.+)"))
    async def active_every_cmd(event):
        mins = int(event.pattern_match.group(1))
        msg = event.pattern_match.group(2).strip()
        if mins < 5:
            await event.edit("Minimum interval is 5 minutes for account safety.")
            return
        sched_id = str(int(time.time() * 1000))[-5:]
        data["schedules"].append({
            "id": sched_id,
            "type": "every",
            "target": "active",
            "interval": mins,
            "msg": msg,
            "next_run": time.time() + (mins * 60)
        })
        save_data()
        await event.edit(f"Repeating timer set: every {mins} mins (Active Groups only).\nID: {sched_id}")

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*listschedule\s*$"))
    async def list_sched_cmd(event):
        if not data["schedules"]:
            await event.edit("No active schedules found.")
            return
        lines = [f"Active Schedules ({key_name}):"]
        for s in data["schedules"]:
            target_tag = "ACTIVE" if s.get("target") == "active" else "ALL"
            if s.get("type") == "every":
                lines.append(f"ID {s['id']} | [{target_tag}] Every {s['interval']}m | {s['msg']}")
            else:
                lines.append(f"ID {s['id']} | [{target_tag}] {s['time']} IST | {s['msg']}")
        await event.edit("\n".join(lines))

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*delschedule\s+(\w+)\s*$"))
    async def del_sched_cmd(event):
        target_id = event.pattern_match.group(1)
        before = len(data["schedules"])
        data["schedules"] = [s for s in data["schedules"] if s["id"] != target_id]
        save_data()
        if len(data["schedules"]) < before:
            await event.edit(f"Schedule {target_id} deleted.")
        else:
            await event.edit("Schedule ID not found.")

    # --- 3. MANUAL BROADCASTS ---
    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*all\s+(.+)"))
    async def broadcast_all_cmd(event):
        msg = event.pattern_match.group(1).strip()
        await event.edit("Sending message safely to all groups...")
        count = await send_to_all_groups(client, msg)
        await event.edit(f"Done! Message sent to {count} groups.")

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*activeall\s+(.+)"))
    async def broadcast_active_cmd(event):
        if not data["active_groups"]:
            await event.edit("No active groups added yet. Use .addactive inside a group first.")
            return
        msg = event.pattern_match.group(1).strip()
        await event.edit("Sending message safely to Active Groups...")
        count = await send_to_active_groups(client, data["active_groups"], msg)
        await event.edit(f"Done! Message sent to {count} active groups.")

    # --- FIXED 1-TIME DM AUTO-REPLY ---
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

    # --- SCHEDULER LOOP ---
    async def scheduler_loop():
        while True:
            now_ts = time.time()
            now_ist = datetime.now(IST)
            curr_hm = now_ist.strftime("%H:%M")
            curr_date = now_ist.strftime("%Y-%m-%d")
            changed = False

            for s in list(data["schedules"]):
                try:
                    stype = s.get("type", "daily")
                    target = s.get("target", "all")

                    if stype == "daily" and s["time"] == curr_hm and s.get("last_sent") != curr_date:
                        s["last_sent"] = curr_date
                        changed = True
                        if target == "active":
                            asyncio.create_task(send_to_active_groups(client, data["active_groups"], s["msg"]))
                        else:
                            asyncio.create_task(send_to_all_groups(client, s["msg"]))

                    elif stype == "every" and now_ts >= s.get("next_run", 0):
                        s["next_run"] = now_ts + (s["interval"] * 60)
                        changed = True
                        if target == "active":
                            asyncio.create_task(send_to_active_groups(client, data["active_groups"], s["msg"]))
                except Exception:
                    pass

            if changed:
                save_data()
            await asyncio.sleep(15)

    try:
        await client.connect()
        if not await client.is_user_authorized():
            print(f"[{key_name}] Session expired/invalid! Skipping this ID.")
            await client.disconnect()
            return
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
        print("No SESSION_ variable found! Add SESSION_1 in Render Environment.")
        while True:
            await asyncio.sleep(60)
    else:
        await asyncio.gather(*tasks)

if __name__ == "__main__":
    asyncio.run(main())
