import os
import re
import json
import time
import random
import asyncio
from datetime import datetime
import pytz
from aiohttp import web
from telethon import TelegramClient, events
from telethon.sessions import StringSession
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import ImportChatInviteRequest
from telethon.errors import (
    FloodWaitError,
    UserAlreadyParticipantError,
    InviteRequestSentError,
)

# --- CONFIG ---
API_ID = int(os.environ.get("API_ID"))
API_HASH = os.environ.get("API_HASH")
PORT = int(os.environ.get("PORT", 8080))
IST = pytz.timezone("Asia/Kolkata")
DAILY_JOIN_LIMIT = 10

# Optional permanent common group ID from Render Environment
_raw_join_gid = os.environ.get("JOIN_GROUP_ID", "").strip()
DEFAULT_JOIN_GROUP_ID = int(_raw_join_gid) if _raw_join_gid.lstrip("-").isdigit() else None

# Shared set of all your own bot account IDs
OWNER_IDS = set()

# --- EXTRACT TELEGRAM LINKS FROM TEXT ---
def extract_links(text):
    found = []
    if not text:
        return found

    # Private / Request-approval links (t.me/+hash or t.me/joinchat/hash)
    for h in re.findall(r"(?:https?://)?(?:t\.me|telegram\.me)/(?:\+|joinchat/)([a-zA-Z0-9_-]+)", text):
        found.append(("private", h))

    # Public links (t.me/username)
    ignore = {"joinchat", "addlist", "c", "s", "share", "proxy", "socks", "setlanguage"}
    for u in re.findall(r"(?:https?://)?(?:t\.me|telegram\.me)/([a-zA-Z][a-zA-Z0-9_]{3,})", text):
        if u.lower() not in ignore:
            found.append(("public", u))

    # @username mentions
    for u in re.findall(r"(?<!\S)@([a-zA-Z][a-zA-Z0-9_]{3,})", text):
        found.append(("public", u))

    return found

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
                d.setdefault("join_group_id", DEFAULT_JOIN_GROUP_ID)
                d.setdefault("auto_join_enabled", bool(DEFAULT_JOIN_GROUP_ID))
                d.setdefault("joined_links", [])
                d.setdefault("daily_join_date", "")
                d.setdefault("daily_join_count", 0)
                if DEFAULT_JOIN_GROUP_ID and not d.get("join_group_id"):
                    d["join_group_id"] = DEFAULT_JOIN_GROUP_ID
                    d["auto_join_enabled"] = True
                return d
        return {
            "dm_reply": "Hey, I'm a bit busy right now. I'll text you later.",
            "replied_dms": [],
            "active_groups": [],
            "schedules": [],
            "join_group_id": DEFAULT_JOIN_GROUP_ID,
            "auto_join_enabled": bool(DEFAULT_JOIN_GROUP_ID),
            "joined_links": [],
            "daily_join_date": "",
            "daily_join_count": 0
        }

    def save_data():
        with open(data_file, "w") as f:
            json.dump(data, f, indent=2)

    data = load_data()
    client = TelegramClient(StringSession(session_str), API_ID, API_HASH)

    # --- VERSION CHECK ---
    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*ping\s*$"))
    async def ping_cmd(event):
        await event.edit(f"Bot is LIVE ({key_name}) - All features + Daily AutoJoin ready!")

    # --- AUTOMATIC DAILY AUTO-JOIN COMMANDS ---
    @client.on(events.NewMessage(pattern=r"(?i)^\.\s*setjoingroup\s*$"))
    async def set_join_group_cmd(event):
        if not event.is_group or event.sender_id not in OWNER_IDS:
            return
        data["join_group_id"] = event.chat_id
        data["auto_join_enabled"] = True
        save_data()
        if event.out:
            await event.edit(
                f"Auto-Join ENABLED for all IDs in this group!\n"
                f"Group ID: `{event.chat_id}`\n"
                f"Limit: {DAILY_JOIN_LIMIT} groups/day per ID.\n\n"
                f"Tip: Add JOIN_GROUP_ID = {event.chat_id} in Render Environment so future IDs auto-start without commands."
            )

    @client.on(events.NewMessage(pattern=r"(?i)^\.\s*stopjoin\s*$"))
    async def stop_join_cmd(event):
        if event.sender_id not in OWNER_IDS:
            return
        data["auto_join_enabled"] = False
        save_data()
        if event.out:
            await event.edit("Daily Auto-Join PAUSED for all IDs.")

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*joinstatus\s*$"))
    async def join_status_cmd(event):
        status = "ON" if data["auto_join_enabled"] else "OFF"
        curr_date = datetime.now(IST).strftime("%Y-%m-%d")
        today_count = data["daily_join_count"] if data["daily_join_date"] == curr_date else 0
        await event.edit(
            f"Auto-Join Status ({key_name}): {status}\n"
            f"Group ID: {data['join_group_id']}\n"
            f"Today's Joins: {today_count}/{DAILY_JOIN_LIMIT}\n"
            f"Total Links Processed: {len(data['joined_links'])}"
        )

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

    # --- BACKGROUND DAILY AUTO-JOIN LOOP (10/DAY PER ID) ---
    async def auto_join_loop():
        await asyncio.sleep(random.uniform(15, 45))
        while True:
            try:
                if not data["auto_join_enabled"] or not data["join_group_id"]:
                    await asyncio.sleep(60)
                    continue

                curr_date = datetime.now(IST).strftime("%Y-%m-%d")
                if data["daily_join_date"] != curr_date:
                    data["daily_join_date"] = curr_date
                    data["daily_join_count"] = 0
                    save_data()

                if data["daily_join_count"] >= DAILY_JOIN_LIMIT:
                    await asyncio.sleep(900)  # Check again after 15 mins for next day
                    continue

                # Scan last 2000 messages in the common group for unjoined links (old + new)
                links_map = {}
                async for msg in client.iter_messages(data["join_group_id"], limit=2000):
                    if msg.text:
                        for ltype, val in extract_links(msg.text):
                            key = f"{ltype}:{val.lower()}"
                            if key not in data["joined_links"]:
                                links_map[key] = (ltype, val)

                targets = list(links_map.items())
                if not targets:
                    await asyncio.sleep(600)  # No new links right now; re-scan in 10 mins
                    continue

                random.shuffle(targets)
                joined_now = 0
                req_now = 0

                for key, (ltype, val) in targets:
                    if not data["auto_join_enabled"]:
                        break
                    if data["daily_join_count"] >= DAILY_JOIN_LIMIT:
                        break
                    try:
                        if ltype == "private":
                            await client(ImportChatInviteRequest(val))
                        else:
                            await client(JoinChannelRequest(val))
                        joined_now += 1
                        data["daily_join_count"] += 1
                        data["joined_links"].append(key)
                        save_data()
                        await asyncio.sleep(random.uniform(75, 130))
                    except InviteRequestSentError:
                        req_now += 1
                        data["daily_join_count"] += 1
                        data["joined_links"].append(key)
                        save_data()
                        await asyncio.sleep(random.uniform(75, 130))
                    except UserAlreadyParticipantError:
                        data["joined_links"].append(key)
                        save_data()
                        await asyncio.sleep(4)
                    except FloodWaitError as e:
                        print(f"[{key_name}] FloodWait {e.seconds}s while joining.")
                        await asyncio.sleep(e.seconds + 15)
                    except Exception as e:
                        data["joined_links"].append(key)
                        save_data()
                        print(f"[{key_name}] Skipped {val}: {e}")
                        await asyncio.sleep(5)

                if joined_now > 0 or req_now > 0:
                    try:
                        await client.send_message(
                            "me",
                            f"Daily Auto-Join Update ({key_name}):\n"
                            f"- Joined: {joined_now}\n"
                            f"- Requests Sent: {req_now}\n"
                            f"- Today's Total: {data['daily_join_count']}/{DAILY_JOIN_LIMIT}"
                        )
                    except Exception:
                        pass

                await asyncio.sleep(300)
            except Exception as e:
                print(f"[{key_name}] Auto-join loop error: {e}")
                await asyncio.sleep(120)

    try:
        await client.connect()
        if not await client.is_user_authorized():
            print(f"[{key_name}] Session expired/invalid! Skipping this ID.")
            await client.disconnect()
            return
        me = await client.get_me()
        OWNER_IDS.add(me.id)
        print(f"[{key_name}] Successfully started!")
        asyncio.create_task(scheduler_loop())
        asyncio.create_task(auto_join_loop())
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
