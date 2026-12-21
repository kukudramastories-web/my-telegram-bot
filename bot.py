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
DAILY_JOIN_LIMIT = 15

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
                d.setdefault("pending_links", [])
                d.setdefault("has_initial_scan", False)
                d.setdefault("daily_join_date", "")
                d.setdefault("daily_join_count", 0)
                d.setdefault("stickers", [])
                d.setdefault("sticker_tasks", {})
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
            "pending_links": [],
            "has_initial_scan": False,
            "daily_join_date": "",
            "daily_join_count": 0,
            "stickers": [],
            "sticker_tasks": {}
        }

    def save_data():
        with open(data_file, "w") as f:
            json.dump(data, f, indent=2)

    data = load_data()
    client = TelegramClient(StringSession(session_str), API_ID, API_HASH)
    my_id = None

    # --- ONE-TIME / MANUAL SCAN HELPER ---
    async def scan_group_links(group_id, limit=1000):
        existing_joined = set(data["joined_links"])
        existing_pending = {item[0] for item in data["pending_links"]}
        added = 0

        async for msg in client.iter_messages(group_id, limit=limit):
            if msg.text:
                for ltype, val in extract_links(msg.text):
                    key = f"{ltype}:{val.lower()}"
                    if key not in existing_joined and key not in existing_pending:
                        data["pending_links"].append([key, ltype, val])
                        existing_pending.add(key)
                        added += 1

        data["has_initial_scan"] = True
        save_data()
        return added

    # --- VERSION CHECK ---
    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*ping\s*$"))
    async def ping_cmd(event):
        await event.edit(f"Bot is LIVE ({key_name}) - AutoJoin + Sticker Rotation ready!")

    # --- STICKER ROTATION COMMANDS ---
    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*addsticker\s*$"))
    async def add_sticker_cmd(event):
        reply = await event.get_reply_message()
        if not reply or not reply.sticker:
            await event.edit("Reply to a sticker with .addsticker")
            return

        if event.is_private and event.chat_id == my_id:
            saved_id = reply.id
        else:
            saved_msg = await client.send_file("me", reply.media)
            saved_id = saved_msg.id

        if saved_id not in data["stickers"]:
            data["stickers"].append(saved_id)
            save_data()
        await event.edit(f"Sticker added! Total saved: {len(data['stickers'])}")
        if event.is_group:
            await asyncio.sleep(3)
            await event.delete()

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*clearstickers\s*$"))
    async def clear_stickers_cmd(event):
        data["stickers"] = []
        save_data()
        await event.edit("All saved stickers cleared.")

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*startsticker\s+(\d+)\s*$"))
    async def start_sticker_cmd(event):
        if not event.is_group:
            await event.edit("Use .startsticker <minutes> inside the target group.")
            return
        if not data["stickers"]:
            await event.edit("No stickers saved yet. Reply to stickers with .addsticker first.")
            return
        mins = int(event.pattern_match.group(1))
        if mins < 1:
            mins = 1
        cid = str(event.chat_id)
        data["sticker_tasks"][cid] = {
            "interval": mins,
            "next_run": time.time() + 10,
            "last_idx": -1
        }
        save_data()
        await event.edit(f"Sticker rotation started: every {mins} min(s) in this group.")
        await asyncio.sleep(3)
        await event.delete()

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*stopsticker\s*$"))
    async def stop_sticker_cmd(event):
        cid = str(event.chat_id)
        if cid in data["sticker_tasks"]:
            del data["sticker_tasks"][cid]
            save_data()
            await event.edit("Sticker rotation stopped in this group.")
        else:
            await event.edit("Sticker rotation is not running in this group.")
        if event.is_group:
            await asyncio.sleep(3)
            await event.delete()

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*stickerstatus\s*$"))
    async def sticker_status_cmd(event):
        lines = [
            f"Sticker Status ({key_name}):",
            f"- Saved Stickers: {len(data['stickers'])}",
            f"- Active Groups: {len(data['sticker_tasks'])}"
        ]
        for cid, info in data["sticker_tasks"].items():
            try:
                ent = await client.get_entity(int(cid))
                title = getattr(ent, "title", cid)
            except Exception:
                title = cid
            lines.append(f"  • {title}: every {info['interval']}m")
        await event.edit("\n".join(lines))

    # --- AUTOMATIC DAILY AUTO-JOIN COMMANDS ---
    @client.on(events.NewMessage(pattern=r"(?i)^\.\s*setjoingroup\s*$"))
    async def set_join_group_cmd(event):
        if not event.is_group or event.sender_id not in OWNER_IDS:
            return
        data["join_group_id"] = event.chat_id
        data["auto_join_enabled"] = True
        save_data()
        if event.out:
            await event.edit("Scanning all links once and enabling Daily Auto-Join...")
        added = await scan_group_links(event.chat_id, limit=1000)
        if event.out:
            await event.edit(
                f"Auto-Join ENABLED for all IDs!\n"
                f"Group ID: `{event.chat_id}`\n"
                f"New links saved: {added} | Total Queue: {len(data['pending_links'])}\n"
                f"Limit: {DAILY_JOIN_LIMIT} groups/day per ID (no daily scanning).\n"
                f"Use .scanlinks whenever you upload new links."
            )

    @client.on(events.NewMessage(pattern=r"(?i)^\.\s*scanlinks\s*$"))
    async def scan_links_cmd(event):
        if not event.is_group or event.sender_id not in OWNER_IDS:
            return
        data["join_group_id"] = event.chat_id
        if event.out:
            await event.edit("Scanning group for new links across all IDs...")
        added = await scan_group_links(event.chat_id, limit=1000)
        if event.out:
            await event.edit(
                f"Scan Complete!\n"
                f"New links added: {added}\n"
                f"Total Pending in Queue: {len(data['pending_links'])}"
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
            f"Pending in Queue: {len(data['pending_links'])}\n"
            f"Total Processed: {len(data['joined_links'])}"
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

    # --- BACKGROUND STICKER ROTATION LOOP ---
    async def sticker_loop():
        while True:
            now_ts = time.time()
            changed = False

            if data["stickers"] and data["sticker_tasks"]:
                for cid, task in list(data["sticker_tasks"].items()):
                    if now_ts >= task.get("next_run", 0):
                        try:
                            total = len(data["stickers"])
                            last_idx = task.get("last_idx", -1)
                            if total > 1:
                                choices = [i for i in range(total) if i != last_idx]
                                idx = random.choice(choices)
                            else:
                                idx = 0

                            msg_id = data["stickers"][idx]
                            saved_msg = await client.get_messages("me", ids=msg_id)
                            if saved_msg and saved_msg.media:
                                await client.send_file(int(cid), saved_msg.media)
                                task["last_idx"] = idx
                                task["next_run"] = time.time() + (task["interval"] * 60) + random.uniform(5, 15)
                                changed = True
                            else:
                                # Sticker deleted from Saved Messages; remove it
                                data["stickers"].pop(idx)
                                changed = True
                        except FloodWaitError as e:
                            task["next_run"] = time.time() + e.seconds + 10
                            changed = True
                        except Exception as e:
                            print(f"[{key_name}] Sticker send error in {cid}: {e}")
                            task["next_run"] = time.time() + (task["interval"] * 60)
                            changed = True

            if changed:
                save_data()
            await asyncio.sleep(10)

    # --- BACKGROUND DAILY AUTO-JOIN LOOP (QUEUE BASED, NO DAILY SCAN) ---
    async def auto_join_loop():
        await asyncio.sleep(random.uniform(20, 60))
        while True:
            try:
                if not data["auto_join_enabled"] or not data["join_group_id"]:
                    await asyncio.sleep(300)
                    continue

                if not data["has_initial_scan"] and not data["pending_links"]:
                    await scan_group_links(data["join_group_id"], limit=1000)

                curr_date = datetime.now(IST).strftime("%Y-%m-%d")
                if data["daily_join_date"] == curr_date:
                    await asyncio.sleep(3600)
                    continue

                if not data["pending_links"]:
                    await asyncio.sleep(3600)
                    continue

                data["daily_join_date"] = curr_date
                data["daily_join_count"] = 0
                random.shuffle(data["pending_links"])
                save_data()

                joined_now = 0
                req_now = 0

                while data["pending_links"] and data["daily_join_count"] < DAILY_JOIN_LIMIT:
                    if not data["auto_join_enabled"]:
                        break

                    key, ltype, val = data["pending_links"].pop(0)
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
                        await asyncio.sleep(3)
                    except FloodWaitError as e:
                        data["pending_links"].insert(0, [key, ltype, val])
                        save_data()
                        print(f"[{key_name}] FloodWait {e.seconds}s while joining.")
                        await asyncio.sleep(e.seconds + 15)
                    except Exception as e:
                        data["joined_links"].append(key)
                        save_data()
                        print(f"[{key_name}] Skipped {val}: {e}")
                        await asyncio.sleep(4)

                if joined_now > 0 or req_now > 0:
                    try:
                        await client.send_message(
                            "me",
                            f"Daily Auto-Join Update ({key_name}):\n"
                            f"- Joined: {joined_now}\n"
                            f"- Requests Sent: {req_now}\n"
                            f"- Today's Total: {data['daily_join_count']}/{DAILY_JOIN_LIMIT}\n"
                            f"- Remaining in Queue: {len(data['pending_links'])}"
                        )
                    except Exception:
                        pass

                await asyncio.sleep(3600)
            except Exception as e:
                print(f"[{key_name}] Auto-join loop error: {e}")
                await asyncio.sleep(600)

    try:
        await client.connect()
        if not await client.is_user_authorized():
            print(f"[{key_name}] Session expired/invalid! Skipping this ID.")
            await client.disconnect()
            return
        me = await client.get_me()
        my_id = me.id
        OWNER_IDS.add(my_id)
        print(f"[{key_name}] Successfully started!")
        asyncio.create_task(scheduler_loop())
        asyncio.create_task(sticker_loop())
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
