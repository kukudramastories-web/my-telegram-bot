import os
import re
import gc
import json
import time
import random
import asyncio
from datetime import datetime
import pytz
import aiohttp
from aiohttp import web
from telethon import TelegramClient, events, types
from telethon.sessions import StringSession
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import ImportChatInviteRequest
from telethon.errors import (
    FloodWaitError,
    UserAlreadyParticipantError,
    InviteRequestSentError,
    ChatWriteForbiddenError,
    UserBannedInChannelError,
    ChatSendStickersForbiddenError,
    ChatSendMediaForbiddenError,
    ChannelPrivateError,
    FileReferenceExpiredError,
)

# --- CONFIG ---
API_ID = int(os.environ.get("API_ID"))
API_HASH = os.environ.get("API_HASH")
PORT = int(os.environ.get("PORT", 8080))
IST = pytz.timezone("Asia/Kolkata")
DAILY_JOIN_LIMIT = 15

# BotFather Alert Settings (set in Render Environment Variables)
LOG_BOT_TOKEN = os.environ.get("LOG_BOT_TOKEN", "").strip()
_raw_log_cid = os.environ.get("LOG_CHAT_ID", "").strip()
LOG_CHAT_ID = int(_raw_log_cid) if _raw_log_cid.lstrip("-").isdigit() else None
DM_ALERT_COOLDOWN_SECS = 300       # 5 min cooldown per DM sender
STATUS_ALERT_COOLDOWN_SECS = 3600  # 1 hr dedupe for same group status event

# Time (seconds) to wait before confirming a sticker survived (not auto-deleted)
STICKER_DELETE_WAIT_SECS = 12
DEFAULT_STICKER_REQ_MSG = "please allow my stickers yr 😔"

# Errors where the account is muted/banned or cannot write in the group
LEAVE_ERRORS = (ChatWriteForbiddenError, UserBannedInChannelError, ChannelPrivateError)
STICKER_BLOCKED_ERRORS = (ChatSendStickersForbiddenError, ChatSendMediaForbiddenError)

# Default random text replies for groups where stickers/media are blocked by Telegram permissions
DEFAULT_FALLBACK_TEXTS = [
    "hii",
    "hello",
    "👀",
    "kya haal hai",
    "koi hai kya",
    "hello guys"
]

# Optional permanent common group ID from Render Environment
_raw_join_gid = os.environ.get("JOIN_GROUP_ID", "").strip()
DEFAULT_JOIN_GROUP_ID = int(_raw_join_gid) if _raw_join_gid.lstrip("-").isdigit() else None

# Shared set of all your own bot account IDs
OWNER_IDS = set()

# --- CENTRAL BOTFATHER ALERT QUEUE ---
LOG_QUEUE = asyncio.Queue(maxsize=500)
LOG_HTTP_SESSION = None

def is_log_configured():
    return bool(LOG_BOT_TOKEN) and (LOG_CHAT_ID is not None)

async def get_log_session():
    global LOG_HTTP_SESSION
    if LOG_HTTP_SESSION is None or LOG_HTTP_SESSION.closed:
        LOG_HTTP_SESSION = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15))
    return LOG_HTTP_SESSION

async def send_bot_api_direct(text):
    if not is_log_configured():
        return False, "LOG_BOT_TOKEN or LOG_CHAT_ID is not set in Render Environment."
    url = f"https://api.telegram.org/bot{LOG_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": LOG_CHAT_ID,
        "text": str(text)[:3900],
        "disable_web_page_preview": True
    }
    try:
        session = await get_log_session()
        async with session.post(url, json=payload) as resp:
            body = await resp.json(content_type=None)
            if resp.status == 429:
                retry_after = int(body.get("parameters", {}).get("retry_after", 5))
                return False, f"RATE_LIMIT:{retry_after}"
            if resp.status == 200 and body.get("ok"):
                return True, "OK"
            return False, body.get("description", f"HTTP {resp.status}")
    except Exception as e:
        return False, str(e)

def queue_log_alert(text):
    if not is_log_configured():
        return
    try:
        LOG_QUEUE.put_nowait(str(text)[:3900])
    except asyncio.QueueFull:
        pass

async def log_worker():
    if not is_log_configured():
        print("[LOG_BOT] LOG_BOT_TOKEN / LOG_CHAT_ID not configured; alerts paused.")
        return
    gap_secs = 3.2 if LOG_CHAT_ID < 0 else 1.1  # Respects ~20 msg/min Telegram group limit
    print(f"[LOG_BOT] Alert worker ready -> chat_id={LOG_CHAT_ID}")
    while True:
        try:
            msg = await LOG_QUEUE.get()
            ok, err = await send_bot_api_direct(msg)
            if not ok and err.startswith("RATE_LIMIT:"):
                try:
                    wait_s = min(int(err.split(":")[1]) + 1, 60)
                except Exception:
                    wait_s = 10
                await asyncio.sleep(wait_s)
                await send_bot_api_direct(msg)
            elif not ok:
                print(f"[LOG_BOT] Send failed: {err}")
            LOG_QUEUE.task_done()
            await asyncio.sleep(gap_secs)
        except Exception as e:
            print(f"[LOG_BOT] Worker error: {e}")
            await asyncio.sleep(5)

def format_user_label(entity):
    if entity is None:
        return "Unknown"
    first = getattr(entity, "first_name", None) or ""
    last = getattr(entity, "last_name", None) or ""
    full = (first + " " + last).strip() or getattr(entity, "title", None) or "User"
    uname = getattr(entity, "username", None)
    if uname:
        full += f" (@{uname})"
    if getattr(entity, "bot", False):
        full += " [bot]"
    return full

def get_msg_preview(event, max_len=250):
    txt = (getattr(event, "raw_text", None) or "").strip()
    if txt:
        return txt[:max_len] + ("..." if len(txt) > max_len else "")
    if getattr(event, "sticker", None):
        return "[Sticker]"
    if getattr(event, "gif", None):
        return "[GIF]"
    if getattr(event, "photo", None):
        return "[Photo]"
    if getattr(event, "video", None):
        return "[Video]"
    if getattr(event, "voice", None):
        return "[Voice message]"
    if getattr(event, "audio", None):
        return "[Audio]"
    if getattr(event, "document", None):
        return "[Document / Media]"
    return "[Empty / Service message]"

def build_msg_link(chat_id, chat_username, msg_id):
    if chat_username:
        return f"https://t.me/{chat_username}/{msg_id}"
    cid_str = str(chat_id)
    if cid_str.startswith("-100"):
        return f"https://t.me/c/{cid_str[4:]}/{msg_id}"
    return ""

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

# --- SAFE TEXT BROADCAST: ALL GROUPS ---
async def send_to_all_groups(client, msg_text, on_muted=None):
    sent_count = 0
    left_count = 0
    async for dialog in client.iter_dialogs():
        if dialog.is_group:
            try:
                await client.send_message(dialog.id, msg_text)
                sent_count += 1
                await asyncio.sleep(random.uniform(6.0, 12.0))
            except FloodWaitError as e:
                await asyncio.sleep(e.seconds + 5)
            except LEAVE_ERRORS as e:
                if on_muted and await on_muted(dialog.id, type(e).__name__, dialog.entity):
                    left_count += 1
                await asyncio.sleep(2)
            except Exception:
                await asyncio.sleep(4)
    return sent_count, left_count

# --- SAFE TEXT BROADCAST: ACTIVE GROUPS ONLY ---
async def send_to_active_groups(client, active_ids, msg_text, on_muted=None):
    sent_count = 0
    left_count = 0
    for chat_id in list(active_ids):
        try:
            await client.send_message(chat_id, msg_text)
            sent_count += 1
            await asyncio.sleep(random.uniform(6.0, 12.0))
        except FloodWaitError as e:
            await asyncio.sleep(e.seconds + 5)
        except LEAVE_ERRORS as e:
            if on_muted and await on_muted(chat_id, type(e).__name__):
                left_count += 1
            await asyncio.sleep(2)
        except Exception:
            await asyncio.sleep(4)
    return sent_count, left_count

# --- SEPARATE BOT INSTANCE FOR EACH ID ---
async def run_account(key_name, session_str):
    data_file = f"data_{key_name}.json"
    sticker_cache = {}          # msg_id -> media object in RAM
    pending_sticker_checks = {} # (cid_int, msg_id) -> tracking dict
    last_rotating_req_ts = {}   # cid_int -> timestamp cooldown for .startsticker requests
    dm_alert_last_ts = {}       # user_id -> timestamp cooldown for DM alerts
    status_alert_last_ts = {}   # (cid_int, event_type) -> timestamp dedupe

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
                d.setdefault("daily_stickers", [])
                d.setdefault("fallback_texts", list(DEFAULT_FALLBACK_TEXTS))
                d.setdefault("no_sticker_groups", [])
                d.setdefault("allowed_sticker_groups", [])
                d.setdefault("sticker_retry_groups", [])
                d.setdefault("sticker_req_msg", DEFAULT_STICKER_REQ_MSG)
                d.setdefault("auto_left_count", 0)
                d.setdefault("log_alerts_enabled", True)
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
            "sticker_tasks": {},
            "daily_stickers": [],
            "fallback_texts": list(DEFAULT_FALLBACK_TEXTS),
            "no_sticker_groups": [],
            "allowed_sticker_groups": [],
            "sticker_retry_groups": [],
            "sticker_req_msg": DEFAULT_STICKER_REQ_MSG,
            "auto_left_count": 0,
            "log_alerts_enabled": True
        }

    def save_data():
        with open(data_file, "w") as f:
            json.dump(data, f, separators=(",", ":"))

    def emit_alert(text):
        if data.get("log_alerts_enabled", True):
            queue_log_alert(text)

    def emit_status_alert(cid_int, event_type, text):
        if not data.get("log_alerts_enabled", True) or not is_log_configured():
            return
        now_ts = time.time()
        key = (int(cid_int), event_type)
        if (now_ts - status_alert_last_ts.get(key, 0)) < STATUS_ALERT_COOLDOWN_SECS:
            return
        status_alert_last_ts[key] = now_ts
        queue_log_alert(text)

    def cleanup_backend_data(force_gc=True):
        changed = False

        for list_key in (
            "active_groups",
            "joined_links",
            "no_sticker_groups",
            "allowed_sticker_groups",
            "sticker_retry_groups",
        ):
            unique_vals = list(dict.fromkeys(data[list_key]))
            if len(unique_vals) != len(data[list_key]):
                data[list_key] = unique_vals
                changed = True

        seen_ds = set()
        unique_ds = []
        for item in data["daily_stickers"]:
            if isinstance(item, list) and len(item) == 2 and item[0] not in seen_ds:
                seen_ds.add(item[0])
                unique_ds.append(item)
        if len(unique_ds) != len(data["daily_stickers"]):
            data["daily_stickers"] = unique_ds
            changed = True

        if len(data["replied_dms"]) > 2000:
            data["replied_dms"] = data["replied_dms"][-2000:]
            changed = True

        if len(data["joined_links"]) > 3000:
            data["joined_links"] = data["joined_links"][-3000:]
            changed = True

        for cap_key in ("no_sticker_groups", "allowed_sticker_groups", "sticker_retry_groups"):
            if len(data[cap_key]) > 2000:
                data[cap_key] = data[cap_key][-2000:]
                changed = True

        bad_tasks = [k for k in data["sticker_tasks"] if not str(k).lstrip("-").isdigit()]
        for k in bad_tasks:
            del data["sticker_tasks"][k]
            changed = True

        now_ts = time.time()
        for k in [k for k, v in pending_sticker_checks.items() if (now_ts - v["ts"]) > 180]:
            pending_sticker_checks.pop(k, None)
        for k in [k for k, ts in dm_alert_last_ts.items() if (now_ts - ts) > 3600]:
            dm_alert_last_ts.pop(k, None)
        for k in [k for k, ts in status_alert_last_ts.items() if (now_ts - ts) > 7200]:
            status_alert_last_ts.pop(k, None)
        for k in [k for k, ts in last_rotating_req_ts.items() if (now_ts - ts) > 7200]:
            last_rotating_req_ts.pop(k, None)

        if changed:
            save_data()
        if force_gc:
            gc.collect()
        return changed

    data = load_data()
    client = TelegramClient(StringSession(session_str), API_ID, API_HASH)
    my_id = None
    my_username = None

    async def get_group_title(target, cid_int):
        title = getattr(target, "title", None)
        if title:
            return title
        try:
            ent = await client.get_entity(cid_int)
            return getattr(ent, "title", str(cid_int))
        except Exception:
            return str(cid_int)

    async def mark_sticker_blocked(cid_int, target=None, source="daily"):
        is_new = cid_int not in data["no_sticker_groups"]
        if is_new:
            data["no_sticker_groups"].append(cid_int)
            save_data()
            title = await get_group_title(target, cid_int)
            action = "Fallback text used" if source == "daily" else "Rotating sticker task stopped"
            emit_status_alert(
                cid_int,
                "STICKER_BLOCKED",
                f"[STICKER BLOCKED] {key_name}\n"
                f"Group: {title}\n"
                f"Group ID: {cid_int}\n"
                f"Action: {action}"
            )

    # --- HANDLE STICKER ALLOWED / DELETED ---
    async def handle_sticker_allowed(cid_int, target):
        was_retry = cid_int in data["sticker_retry_groups"]
        changed = False

        if was_retry:
            data["sticker_retry_groups"].remove(cid_int)
            changed = True
        if cid_int in data["no_sticker_groups"]:
            data["no_sticker_groups"].remove(cid_int)
            changed = True
        if cid_int not in data["allowed_sticker_groups"]:
            data["allowed_sticker_groups"].append(cid_int)
            changed = True

        if changed:
            save_data()

        if was_retry:
            title = await get_group_title(target, cid_int)
            try:
                await client.send_message(
                    "me",
                    f"Stickers ALLOWED now!\n- Group: {title}\n- ID: {cid_int}\nSaved to allowed groups list."
                )
            except Exception:
                pass

    async def handle_sticker_deleted(entry):
        cid_int = entry["chat_id"]
        target = entry["target"]
        source = entry.get("source", "daily")
        changed = False

        if cid_int in data["allowed_sticker_groups"]:
            data["allowed_sticker_groups"].remove(cid_int)
            changed = True
        if cid_int not in data["sticker_retry_groups"]:
            data["sticker_retry_groups"].append(cid_int)
            changed = True
        if changed:
            save_data()

        now_ts = time.time()
        if source == "rotating" and (now_ts - last_rotating_req_ts.get(cid_int, 0)) < 1800:
            return
        last_rotating_req_ts[cid_int] = now_ts

        await asyncio.sleep(random.uniform(1.0, 2.5))
        req_text = data.get("sticker_req_msg", DEFAULT_STICKER_REQ_MSG).strip()
        if not req_text:
            return
        try:
            await client.send_message(target, req_text)
            print(f"[{key_name}] Sticker deleted in {cid_int}; sent allow request.")
        except LEAVE_ERRORS as e:
            await leave_muted_group(cid_int, type(e).__name__, target)
        except FloodWaitError as e:
            await asyncio.sleep(e.seconds + 5)
        except Exception as e:
            print(f"[{key_name}] Could not send sticker request in {cid_int}: {e}")

    def register_sticker_watch(cid_int, msg_id, target, source="daily"):
        key = (cid_int, msg_id)
        pending_sticker_checks[key] = {
            "chat_id": cid_int,
            "msg_id": msg_id,
            "target": target,
            "source": source,
            "handled": False,
            "ts": time.time()
        }
        asyncio.create_task(watch_sent_sticker(cid_int, msg_id, target))

    async def watch_sent_sticker(cid_int, msg_id, target):
        key = (cid_int, msg_id)
        await asyncio.sleep(STICKER_DELETE_WAIT_SECS)
        entry = pending_sticker_checks.get(key)
        if not entry or entry["handled"]:
            return
        try:
            check_msg = await client.get_messages(target, ids=msg_id)
        except LEAVE_ERRORS as e:
            if not entry["handled"]:
                entry["handled"] = True
                pending_sticker_checks.pop(key, None)
                await leave_muted_group(cid_int, type(e).__name__, target)
            return
        except Exception:
            pending_sticker_checks.pop(key, None)
            return

        entry = pending_sticker_checks.get(key)
        if not entry or entry["handled"]:
            return
        entry["handled"] = True
        pending_sticker_checks.pop(key, None)

        is_deleted = (check_msg is None) or (type(check_msg).__name__ == "MessageEmpty")
        if is_deleted:
            await handle_sticker_deleted(entry)
        else:
            await handle_sticker_allowed(cid_int, target)

    # --- REAL-TIME DELETE DETECTOR FOR SENT STICKERS ---
    @client.on(events.MessageDeleted)
    async def on_msg_deleted(event):
        if event.chat_id is not None and event.chat_id > 0:
            return
        if not pending_sticker_checks or not event.deleted_ids:
            return

        for did in event.deleted_ids:
            if event.chat_id is not None:
                key = (int(event.chat_id), did)
                entry = pending_sticker_checks.get(key)
                if entry and not entry["handled"]:
                    entry["handled"] = True
                    pending_sticker_checks.pop(key, None)
                    asyncio.create_task(handle_sticker_deleted(entry))
            else:
                matches = [
                    (k, e) for k, e in list(pending_sticker_checks.items())
                    if not e["handled"] and e["msg_id"] == did and not str(e["chat_id"]).startswith("-100")
                ]
                for k, e in matches:
                    try:
                        chk = await client.get_messages(e["target"], ids=did)
                        if chk is None or type(chk).__name__ == "MessageEmpty":
                            if not e["handled"]:
                                e["handled"] = True
                                pending_sticker_checks.pop(k, None)
                                asyncio.create_task(handle_sticker_deleted(e))
                    except Exception:
                        pass

    # --- REAL-TIME GROUP TAG / REPLY ALERT ---
    @client.on(events.NewMessage(incoming=True, func=lambda e: e.is_group and e.mentioned))
    async def group_tag_alert(event):
        if not data.get("log_alerts_enabled", True) or not is_log_configured():
            return
        if LOG_CHAT_ID is not None and event.chat_id == LOG_CHAT_ID:
            return
        if data.get("join_group_id") and event.chat_id == int(data["join_group_id"]):
            return

        sender = await event.get_sender()
        if sender and sender.id in OWNER_IDS:
            return

        chat = await event.get_chat()
        group_title = getattr(chat, "title", None) or str(event.chat_id)
        group_username = getattr(chat, "username", None)
        raw_txt = (getattr(event, "raw_text", None) or "").lower()

        if my_username and f"@{my_username.lower()}" in raw_txt:
            kind = "TAG"
        elif event.is_reply:
            kind = "REPLY"
        else:
            kind = "TAG"

        link = build_msg_link(event.chat_id, group_username, event.id)
        lines = [
            f"[{kind}] {key_name}",
            f"Group: {group_title}",
            f"From: {format_user_label(sender)}",
            f"Msg: {get_msg_preview(event)}"
        ]
        if link:
            lines.append(f"Link: {link}")
        emit_alert("\n".join(lines))

    # --- REAL-TIME KICK/BAN ALERT (BASIC GROUPS) ---
    @client.on(events.ChatAction)
    async def on_chat_action(event):
        if my_id is None or not event.is_group:
            return
        if not event.user_kicked:
            return
        affected_ids = event.user_ids or ([event.user_id] if event.user_id else [])
        if my_id not in affected_ids:
            return

        cid_int = int(event.chat_id)
        chat = await event.get_chat()
        title = getattr(chat, "title", None) or str(cid_int)
        emit_status_alert(
            cid_int,
            "BAN",
            f"[KICKED / BANNED] {key_name}\n"
            f"Group: {title}\n"
            f"Group ID: {cid_int}\n"
            f"Source: Live group update"
        )

    # --- REAL-TIME MUTE/BAN/KICK ALERT (SUPERGROUPS) ---
    @client.on(events.Raw(types.UpdateChannelParticipant))
    async def on_channel_participant(update):
        if my_id is None or getattr(update, "user_id", None) != my_id:
            return
        if not data.get("log_alerts_enabled", True) or not is_log_configured():
            return

        cid_int = int(f"-100{update.channel_id}")
        new_p = getattr(update, "new_participant", None)
        prev_p = getattr(update, "prev_participant", None)
        actor_id = getattr(update, "actor_id", None)

        event_type = None
        label = None
        detail = None

        if isinstance(new_p, types.ChannelParticipantBanned):
            nr = getattr(new_p, "banned_rights", None)
            if not nr:
                return
            pr = prev_p.banned_rights if isinstance(prev_p, types.ChannelParticipantBanned) else None
            until_dt = getattr(nr, "until_date", None)
            if until_dt and until_dt.year < 2037:
                utc_dt = until_dt if until_dt.tzinfo else pytz.utc.localize(until_dt)
                duration_txt = f"Until {utc_dt.astimezone(IST).strftime('%d %b %H:%M IST')}"
            else:
                duration_txt = "Permanent"

            if nr.view_messages and not (pr and pr.view_messages):
                event_type = "BAN"
                label = "BAN / KICK"
                detail = f"Banned/kicked from supergroup ({duration_txt})"
            elif nr.send_messages and not (pr and pr.send_messages):
                event_type = "MUTE"
                label = "MUTE"
                detail = f"Muted in supergroup ({duration_txt})"
            elif nr.send_stickers and not (pr and pr.send_stickers):
                event_type = "STICKER_BLOCKED"
                label = "STICKER MUTE"
                detail = f"Stickers restricted ({duration_txt})"
        elif isinstance(new_p, types.ChannelParticipantLeft) and actor_id and actor_id != my_id:
            event_type = "BAN"
            label = "KICKED"
            detail = "Removed from supergroup by admin"

        if not event_type:
            return

        title = await get_group_title(None, cid_int)
        emit_status_alert(
            cid_int,
            event_type,
            f"[{label}] {key_name}\n"
            f"Group: {title}\n"
            f"Group ID: {cid_int}\n"
            f"Detail: {detail}"
        )

    # --- STICKER CACHE HELPER (SAVES BANDWIDTH) ---
    async def get_cached_sticker_media(msg_id, force_refresh=False):
        if not force_refresh and msg_id in sticker_cache:
            return sticker_cache[msg_id]
        saved_msg = await client.get_messages("me", ids=msg_id)
        if saved_msg and saved_msg.media:
            sticker_cache[msg_id] = saved_msg.media
            return saved_msg.media
        sticker_cache.pop(msg_id, None)
        return None

    def make_daily_sticker_picker():
        pool = []
        last_id = None

        def next_item():
            nonlocal pool, last_id
            current = data["daily_stickers"]
            if not current:
                return None
            current_ids = {s[0] for s in current}
            pool = [s for s in pool if s[0] in current_ids]
            if not pool:
                pool = list(current)
                random.shuffle(pool)
                if len(pool) > 1 and pool[0][0] == last_id:
                    pool[0], pool[-1] = pool[-1], pool[0]
            item = pool.pop(0)
            last_id = item[0]
            return item

        return next_item

    async def send_daily_sticker_or_fallback(chat_id, picker, entity=None):
        cid_int = int(chat_id)
        target = entity if entity is not None else cid_int

        if cid_int in data["no_sticker_groups"]:
            if data["fallback_texts"]:
                await client.send_message(target, random.choice(data["fallback_texts"]))
                return True
            return False

        for _ in range(3):
            item = picker()
            if not item:
                if data["fallback_texts"]:
                    await client.send_message(target, random.choice(data["fallback_texts"]))
                    return True
                return False

            msg_id = item[0]
            media = await get_cached_sticker_media(msg_id)
            if media is None:
                data["daily_stickers"] = [s for s in data["daily_stickers"] if s[0] != msg_id]
                save_data()
                continue

            try:
                sent_msg = await client.send_file(target, media)
                if sent_msg and cid_int not in data["allowed_sticker_groups"]:
                    register_sticker_watch(cid_int, sent_msg.id, target, source="daily")
                return True
            except FileReferenceExpiredError:
                refreshed = await get_cached_sticker_media(msg_id, force_refresh=True)
                if refreshed is None:
                    data["daily_stickers"] = [s for s in data["daily_stickers"] if s[0] != msg_id]
                    save_data()
                    continue
                try:
                    sent_msg = await client.send_file(target, refreshed)
                    if sent_msg and cid_int not in data["allowed_sticker_groups"]:
                        register_sticker_watch(cid_int, sent_msg.id, target, source="daily")
                    return True
                except STICKER_BLOCKED_ERRORS:
                    await mark_sticker_blocked(cid_int, target, source="daily")
                    if data["fallback_texts"]:
                        await client.send_message(target, random.choice(data["fallback_texts"]))
                        return True
                    return False
            except STICKER_BLOCKED_ERRORS:
                await mark_sticker_blocked(cid_int, target, source="daily")
                if data["fallback_texts"]:
                    await client.send_message(target, random.choice(data["fallback_texts"]))
                    return True
                return False

        return False

    async def send_daily_stickers_to_all():
        picker = make_daily_sticker_picker()
        sent_count = 0
        left_count = 0
        async for dialog in client.iter_dialogs():
            if dialog.is_group:
                try:
                    if await send_daily_sticker_or_fallback(dialog.id, picker, entity=dialog.entity):
                        sent_count += 1
                    await asyncio.sleep(random.uniform(6.0, 12.0))
                except FloodWaitError as e:
                    await asyncio.sleep(e.seconds + 5)
                except LEAVE_ERRORS as e:
                    if await leave_muted_group(dialog.id, type(e).__name__, dialog.entity):
                        left_count += 1
                    await asyncio.sleep(2)
                except Exception:
                    await asyncio.sleep(4)
        print(f"[{key_name}] Daily sticker run finished: sent={sent_count}, left={left_count}")
        return sent_count, left_count

    async def send_daily_stickers_to_active():
        picker = make_daily_sticker_picker()
        sent_count = 0
        left_count = 0
        for chat_id in list(data["active_groups"]):
            try:
                if await send_daily_sticker_or_fallback(chat_id, picker):
                    sent_count += 1
                await asyncio.sleep(random.uniform(6.0, 12.0))
            except FloodWaitError as e:
                await asyncio.sleep(e.seconds + 5)
            except LEAVE_ERRORS as e:
                if await leave_muted_group(chat_id, type(e).__name__):
                    left_count += 1
                await asyncio.sleep(2)
            except Exception:
                await asyncio.sleep(4)
        print(f"[{key_name}] Active daily sticker run finished: sent={sent_count}, left={left_count}")
        return sent_count, left_count

    # --- AUTO-LEAVE MUTED/BANNED GROUPS & ALERT BOTFATHER ---
    async def leave_muted_group(chat_id, reason="muted", entity=None):
        cid_int = int(chat_id)
        title = await get_group_title(entity, cid_int)

        if reason == "UserBannedInChannelError":
            tag, ev_type, desc = "BAN", "BAN", "Banned in group (UserBannedInChannelError)"
        elif reason == "ChannelPrivateError":
            tag, ev_type, desc = "KICK / BAN", "BAN", "Removed or group private (ChannelPrivateError)"
        elif reason == "ChatWriteForbiddenError":
            tag, ev_type, desc = "MUTE", "MUTE", "Cannot send messages / muted (ChatWriteForbiddenError)"
        else:
            tag, ev_type, desc = "MUTE / BAN", "MUTE", reason

        # Never leave the common link-storage group (still send alert)
        if data.get("join_group_id") and cid_int == int(data["join_group_id"]):
            emit_status_alert(
                cid_int,
                ev_type,
                f"[{tag}] {key_name}\n"
                f"Group: {title}\n"
                f"Group ID: {cid_int}\n"
                f"Reason: {desc}\n"
                f"Action: Kept (common link group)"
            )
            return False

        left = False
        try:
            await client.delete_dialog(entity if entity is not None else cid_int)
            left = True
            data["auto_left_count"] = data.get("auto_left_count", 0) + 1
        except Exception as e:
            print(f"[{key_name}] Leave error in {cid_int}: {e}")

        emit_status_alert(
            cid_int,
            ev_type,
            f"[{tag}] {key_name}\n"
            f"Group: {title}\n"
            f"Group ID: {cid_int}\n"
            f"Reason: {desc}\n"
            f"Action: {'Auto-left group' if left else 'Leave failed (check manually)'}"
        )

        changed = left
        for list_key in (
            "active_groups",
            "no_sticker_groups",
            "allowed_sticker_groups",
            "sticker_retry_groups",
        ):
            if cid_int in data[list_key]:
                data[list_key].remove(cid_int)
                changed = True
        cid_str = str(cid_int)
        if cid_str in data["sticker_tasks"]:
            del data["sticker_tasks"][cid_str]
            changed = True
        if changed:
            save_data()
            gc.collect()

        print(f"[{key_name}] Auto-left {cid_int} ({reason}) | Left={left}")
        return left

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
        await event.edit(
            f"Bot is LIVE ({key_name}) - Daily Stickers + AutoJoin/AutoLeave + BotFather Alerts ready!"
        )

    # --- BOTFATHER ALERT COMMANDS ---
    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*logstatus\s*$"))
    async def log_status_cmd(event):
        configured = "YES" if is_log_configured() else "NO (set LOG_BOT_TOKEN & LOG_CHAT_ID in Render)"
        enabled = "ON" if data.get("log_alerts_enabled", True) else "OFF"
        await event.edit(
            f"BotFather Alert Status ({key_name}):\n"
            f"- Env Configured: {configured}\n"
            f"- Log Chat ID: {LOG_CHAT_ID}\n"
            f"- Alerts for this ID: {enabled}\n"
            f"- DM Cooldown: {DM_ALERT_COOLDOWN_SECS // 60} min/user\n"
            f"- Pending Queue: {LOG_QUEUE.qsize()}"
        )

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*logtest\s*$"))
    async def log_test_cmd(event):
        if not is_log_configured():
            await event.edit("Missing LOG_BOT_TOKEN or LOG_CHAT_ID in Render Environment.")
            return
        await event.edit("Sending test alert via BotFather bot...")
        ok, info = await send_bot_api_direct(
            f"[TEST] {key_name}\nBotFather notification system is working!"
        )
        if ok:
            await event.edit("Test alert sent! Check your private notification group.")
        else:
            await event.edit(f"Test failed: {info}")

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*logon\s*$"))
    async def log_on_cmd(event):
        data["log_alerts_enabled"] = True
        save_data()
        await event.edit(f"BotFather alerts turned ON for {key_name}.")

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*logoff\s*$"))
    async def log_off_cmd(event):
        data["log_alerts_enabled"] = False
        save_data()
        await event.edit(f"BotFather alerts turned OFF for {key_name}.")

    # --- BACKEND CLEANUP COMMAND ---
    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*cleanup\s*$"))
    async def cleanup_cmd(event):
        cleanup_backend_data(force_gc=True)
        file_kb = round(os.path.getsize(data_file) / 1024, 1) if os.path.exists(data_file) else 0
        alerts_state = "ON" if (is_log_configured() and data.get("log_alerts_enabled", True)) else "OFF"
        await event.edit(
            f"Backend Cleanup Done ({key_name}):\n"
            f"- Data file size: {file_kb} KB\n"
            f"- BotFather Alerts: {alerts_state}\n"
            f"- Allowed sticker groups: {len(data['allowed_sticker_groups'])}\n"
            f"- Retry (deleted-sticker) groups: {len(data['sticker_retry_groups'])}\n"
            f"- Muted groups auto-left: {data.get('auto_left_count', 0)}\n"
            f"- Cached no-sticker groups: {len(data['no_sticker_groups'])}\n"
            f"- Pending links kept: {len(data['pending_links'])}\n"
            f"- Schedules & stickers untouched."
        )

    # --- STICKER ALLOWED & REQUEST MESSAGE COMMANDS ---
    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*listallowed\s*$"))
    async def list_allowed_cmd(event):
        lines = [
            f"Sticker Status Lists ({key_name}):",
            f"Allowed (Saved): {len(data['allowed_sticker_groups'])}",
            f"Waiting Retry (Deleted): {len(data['sticker_retry_groups'])}",
            f"Blocked by Telegram: {len(data['no_sticker_groups'])}"
        ]
        if data["allowed_sticker_groups"]:
            lines.append("\nSaved Allowed Groups:")
            for cid in data["allowed_sticker_groups"][:40]:
                title = await get_group_title(None, cid)
                lines.append(f"- {title} ({cid})")
        if data["sticker_retry_groups"]:
            lines.append("\nPending Retry Groups:")
            for cid in data["sticker_retry_groups"][:25]:
                title = await get_group_title(None, cid)
                lines.append(f"- {title} ({cid})")
        await event.edit("\n".join(lines)[:4000])

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*setstickerreq\s+(.+)"))
    async def set_sticker_req_cmd(event):
        data["sticker_req_msg"] = event.pattern_match.group(1).strip()
        save_data()
        await event.edit(f"Sticker delete request message updated:\n{data['sticker_req_msg']}")

    # --- DAILY STICKER PACK COMMANDS ---
    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*adddailystickers?\s*$"))
    async def add_daily_sticker_cmd(event):
        reply = await event.get_reply_message()
        if not reply or not reply.sticker:
            await event.edit("Reply to a sticker with .adddailysticker")
            return

        if event.is_private and event.chat_id == my_id:
            saved_id = reply.id
        else:
            saved_msg = await client.send_file("me", reply.media)
            saved_id = saved_msg.id

        emoji = getattr(getattr(reply, "file", None), "emoji", None) or "Sticker"
        sticker_cache[saved_id] = reply.media

        if saved_id not in [s[0] for s in data["daily_stickers"]]:
            data["daily_stickers"].append([saved_id, emoji])
            save_data()
            await event.edit(f"Added {emoji} to Daily Sticker Pack! Total: {len(data['daily_stickers'])}")
        else:
            await event.edit(f"Already in Daily Sticker Pack. Total: {len(data['daily_stickers'])}")

        if event.is_group:
            await asyncio.sleep(3)
            await event.delete()

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*listdailystickers?\s*$"))
    async def list_daily_stickers_cmd(event):
        if not data["daily_stickers"]:
            await event.edit("Daily Sticker Pack is empty. Reply to stickers with .adddailysticker")
            return
        lines = [f"Daily Sticker Pack ({len(data['daily_stickers'])}):"]
        for i, (sid, emoji) in enumerate(data["daily_stickers"], 1):
            lines.append(f"{i}. {emoji} (ID {sid})")
        lines.append("\nRemove one using: .deldailysticker <number>")
        await event.edit("\n".join(lines)[:4000])

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*deldailystickers?\s+(\d+)\s*$"))
    async def del_daily_sticker_cmd(event):
        idx = int(event.pattern_match.group(1))
        if idx < 1 or idx > len(data["daily_stickers"]):
            await event.edit(f"Invalid number. Use 1 to {len(data['daily_stickers'])}.")
            return
        removed_id, removed_emoji = data["daily_stickers"].pop(idx - 1)
        sticker_cache.pop(removed_id, None)
        save_data()
        await event.edit(f"Removed #{idx} ({removed_emoji}). Remaining: {len(data['daily_stickers'])}")

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*cleardailystickers?\s*$"))
    async def clear_daily_stickers_cmd(event):
        for sid, _ in data["daily_stickers"]:
            sticker_cache.pop(sid, None)
        data["daily_stickers"] = []
        save_data()
        await event.edit("Daily Sticker Pack cleared.")

    # --- FALLBACK TEXT COMMANDS (FOR TELEGRAM-BLOCKED STICKER GROUPS) ---
    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*addfallback\s+(.+)"))
    async def add_fallback_cmd(event):
        txt = event.pattern_match.group(1).strip()
        if txt not in data["fallback_texts"]:
            data["fallback_texts"].append(txt)
            save_data()
        await event.edit(f"Fallback text added! Total: {len(data['fallback_texts'])}")

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*listfallback\s*$"))
    async def list_fallback_cmd(event):
        if not data["fallback_texts"]:
            await event.edit("No fallback texts set (no-sticker groups will be skipped).")
            return
        lines = [f"Fallback Texts ({len(data['fallback_texts'])}):"]
        for i, txt in enumerate(data["fallback_texts"], 1):
            lines.append(f"{i}. {txt}")
        lines.append("\nRemove one using: .delfallback <number>")
        await event.edit("\n".join(lines)[:4000])

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*delfallback\s+(\d+)\s*$"))
    async def del_fallback_cmd(event):
        idx = int(event.pattern_match.group(1))
        if idx < 1 or idx > len(data["fallback_texts"]):
            await event.edit(f"Invalid number. Use 1 to {len(data['fallback_texts'])}.")
            return
        removed = data["fallback_texts"].pop(idx - 1)
        save_data()
        await event.edit(f"Removed fallback #{idx}: {removed}")

    # --- ROTATING GROUP STICKER COMMANDS ---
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

        sticker_cache[saved_id] = reply.media
        if saved_id not in data["stickers"]:
            data["stickers"].append(saved_id)
            save_data()
        await event.edit(f"Sticker added to rotating list! Total saved: {len(data['stickers'])}")
        if event.is_group:
            await asyncio.sleep(3)
            await event.delete()

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*clearstickers\s*$"))
    async def clear_stickers_cmd(event):
        for sid in data["stickers"]:
            sticker_cache.pop(sid, None)
        data["stickers"] = []
        save_data()
        await event.edit("All rotating stickers cleared.")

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
            f"- Rotating Stickers: {len(data['stickers'])}",
            f"- Daily Sticker Pack: {len(data['daily_stickers'])}",
            f"- Allowed Groups Saved: {len(data['allowed_sticker_groups'])}",
            f"- Retry Groups (Deleted): {len(data['sticker_retry_groups'])}",
            f"- Active Rotating Groups: {len(data['sticker_tasks'])}"
        ]
        for cid, info in data["sticker_tasks"].items():
            title = await get_group_title(None, int(cid))
            lines.append(f"  • {title}: every {info['interval']}m")
        await event.edit("\n".join(lines)[:4000])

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
            f"Total Processed: {len(data['joined_links'])}\n"
            f"Muted Groups Auto-Left: {data.get('auto_left_count', 0)}"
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
            title = await get_group_title(None, cid)
            lines.append(f"- {title} ({cid})")
        await event.edit("\n".join(lines)[:4000])

    # --- 1. SET DM AUTO-REPLY ---
    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*setdm\s+(.+)"))
    async def set_dm_cmd(event):
        data["dm_reply"] = event.pattern_match.group(1).strip()
        save_data()
        await event.edit(f"DM auto-reply updated:\n{data['dm_reply']}")

    # --- 2. SCHEDULES (.daily HH:MM = random sticker | .daily HH:MM text = text) ---
    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*daily\s+(\d{2}:\d{2})(?:\s+(.+))?\s*$"))
    async def daily_cmd(event):
        time_str = event.pattern_match.group(1)
        hh, mm = map(int, time_str.split(":"))
        if hh > 23 or mm > 59:
            await event.edit("Invalid time! Use 24-hour format like 09:30 or 21:15.")
            return
        raw_msg = event.pattern_match.group(2)
        msg = raw_msg.strip() if raw_msg else ""
        sched_id = str(int(time.time() * 1000))[-5:]

        if msg:
            data["schedules"].append({
                "id": sched_id,
                "type": "daily",
                "target": "all",
                "mode": "text",
                "time": time_str,
                "msg": msg,
                "last_sent": ""
            })
            save_data()
            await event.edit(f"Daily TEXT schedule set for {time_str} IST (All Groups).\nID: {sched_id}")
        else:
            data["schedules"].append({
                "id": sched_id,
                "type": "daily",
                "target": "all",
                "mode": "sticker",
                "time": time_str,
                "msg": "",
                "last_sent": ""
            })
            save_data()
            note = ""
            if not data["daily_stickers"]:
                note = "\nNote: Daily Sticker Pack is empty right now. Reply to stickers with .adddailysticker first."
            await event.edit(
                f"Daily STICKER schedule set for {time_str} IST (All Groups).\n"
                f"Deleted stickers will trigger allow-request & retry next run.\nID: {sched_id}{note}"
            )

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*activedaily\s+(\d{2}:\d{2})(?:\s+(.+))?\s*$"))
    async def active_daily_cmd(event):
        time_str = event.pattern_match.group(1)
        hh, mm = map(int, time_str.split(":"))
        if hh > 23 or mm > 59:
            await event.edit("Invalid time! Use 24-hour format like 09:30 or 21:15.")
            return
        raw_msg = event.pattern_match.group(2)
        msg = raw_msg.strip() if raw_msg else ""
        sched_id = str(int(time.time() * 1000))[-5:]

        if msg:
            data["schedules"].append({
                "id": sched_id,
                "type": "daily",
                "target": "active",
                "mode": "text",
                "time": time_str,
                "msg": msg,
                "last_sent": ""
            })
            save_data()
            await event.edit(f"Daily TEXT schedule set for {time_str} IST (Active Groups only).\nID: {sched_id}")
        else:
            data["schedules"].append({
                "id": sched_id,
                "type": "daily",
                "target": "active",
                "mode": "sticker",
                "time": time_str,
                "msg": "",
                "last_sent": ""
            })
            save_data()
            note = ""
            if not data["daily_stickers"]:
                note = "\nNote: Daily Sticker Pack is empty right now. Reply to stickers with .adddailysticker first."
            await event.edit(
                f"Daily STICKER schedule set for {time_str} IST (Active Groups only).\n"
                f"Deleted stickers will trigger allow-request & retry next run.\nID: {sched_id}{note}"
            )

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
            "mode": "text",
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
            content = "[RANDOM STICKER]" if s.get("mode") == "sticker" else s.get("msg", "")
            if s.get("type") == "every":
                lines.append(f"ID {s['id']} | [{target_tag}] Every {s['interval']}m | {content}")
            else:
                lines.append(f"ID {s['id']} | [{target_tag}] {s['time']} IST | {content}")
        await event.edit("\n".join(lines)[:4000])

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
        count, left_count = await send_to_all_groups(client, msg, on_muted=leave_muted_group)
        await event.edit(f"Done! Sent to {count} groups. Auto-left {left_count} muted groups.")

    @client.on(events.NewMessage(outgoing=True, pattern=r"(?i)^\.\s*activeall\s+(.+)"))
    async def broadcast_active_cmd(event):
        if not data["active_groups"]:
            await event.edit("No active groups added yet. Use .addactive inside a group first.")
            return
        msg = event.pattern_match.group(1).strip()
        await event.edit("Sending message safely to Active Groups...")
        count, left_count = await send_to_active_groups(
            client, data["active_groups"], msg, on_muted=leave_muted_group
        )
        await event.edit(f"Done! Sent to {count} active groups. Auto-left {left_count} muted groups.")

    # --- FIXED 1-TIME DM AUTO-REPLY + BOTFATHER DM ALERT ---
    @client.on(events.NewMessage(incoming=True, func=lambda e: e.is_private))
    async def dm_auto_reply(event):
        sender = await event.get_sender()
        if not sender or sender.bot:
            return
        uid = sender.id
        # Skip Telegram official service account (OTPs/login codes) and own bot accounts
        if uid == 777000 or uid in OWNER_IDS:
            return

        if data.get("log_alerts_enabled", True) and is_log_configured():
            now_ts = time.time()
            if (now_ts - dm_alert_last_ts.get(uid, 0)) >= DM_ALERT_COOLDOWN_SECS:
                dm_alert_last_ts[uid] = now_ts
                emit_alert(
                    f"[DM] {key_name}\n"
                    f"From: {format_user_label(sender)}\n"
                    f"Msg: {get_msg_preview(event)}"
                )

        if uid not in data["replied_dms"]:
            data["replied_dms"].append(uid)
            if len(data["replied_dms"]) > 2000:
                data["replied_dms"] = data["replied_dms"][-2000:]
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
                    mode = s.get("mode", "text")

                    if stype == "daily" and s["time"] == curr_hm and s.get("last_sent") != curr_date:
                        s["last_sent"] = curr_date
                        changed = True
                        if target == "active":
                            if mode == "sticker":
                                asyncio.create_task(send_daily_stickers_to_active())
                            else:
                                asyncio.create_task(
                                    send_to_active_groups(
                                        client, data["active_groups"], s["msg"], on_muted=leave_muted_group
                                    )
                                )
                        else:
                            if mode == "sticker":
                                asyncio.create_task(send_daily_stickers_to_all())
                            else:
                                asyncio.create_task(
                                    send_to_all_groups(client, s["msg"], on_muted=leave_muted_group)
                                )

                    elif stype == "every" and now_ts >= s.get("next_run", 0):
                        s["next_run"] = now_ts + (s["interval"] * 60)
                        changed = True
                        if target == "active":
                            asyncio.create_task(
                                send_to_active_groups(
                                    client, data["active_groups"], s["msg"], on_muted=leave_muted_group
                                )
                            )
                except Exception:
                    pass

            if changed:
                save_data()
            await asyncio.sleep(15)

    # --- BACKGROUND STICKER ROTATION LOOP (WITH RAM CACHE & DELETE WATCH) ---
    async def sticker_loop():
        while True:
            now_ts = time.time()
            changed = False

            if data["stickers"] and data["sticker_tasks"]:
                for cid, task in list(data["sticker_tasks"].items()):
                    if now_ts >= task.get("next_run", 0):
                        total = len(data["stickers"])
                        if total == 0:
                            break
                        cid_int = int(cid)
                        try:
                            last_idx = task.get("last_idx", -1)
                            if total > 1:
                                choices = [i for i in range(total) if i != last_idx]
                                idx = random.choice(choices)
                            else:
                                idx = 0

                            msg_id = data["stickers"][idx]
                            media = await get_cached_sticker_media(msg_id)
                            if media is not None:
                                try:
                                    sent_msg = await client.send_file(cid_int, media)
                                except FileReferenceExpiredError:
                                    refreshed = await get_cached_sticker_media(msg_id, force_refresh=True)
                                    if refreshed is None:
                                        data["stickers"].pop(idx)
                                        changed = True
                                        continue
                                    sent_msg = await client.send_file(cid_int, refreshed)

                                if sent_msg and cid_int not in data["allowed_sticker_groups"]:
                                    register_sticker_watch(cid_int, sent_msg.id, cid_int, source="rotating")

                                task["last_idx"] = idx
                                task["next_run"] = time.time() + (task["interval"] * 60) + random.uniform(5, 15)
                                changed = True
                            else:
                                data["stickers"].pop(idx)
                                changed = True
                        except FloodWaitError as e:
                            task["next_run"] = time.time() + e.seconds + 10
                            changed = True
                        except STICKER_BLOCKED_ERRORS:
                            await mark_sticker_blocked(cid_int, None, source="rotating")
                            if cid in data["sticker_tasks"]:
                                del data["sticker_tasks"][cid]
                                changed = True
                            print(f"[{key_name}] Stickers blocked in {cid}; stopped sticker task.")
                        except LEAVE_ERRORS as e:
                            await leave_muted_group(cid_int, type(e).__name__)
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

    # --- BACKGROUND STORAGE & RAM CLEANUP LOOP ---
    async def auto_cleanup_loop():
        while True:
            await asyncio.sleep(43200)  # Every 12 hours
            try:
                cleanup_backend_data(force_gc=True)
            except Exception as e:
                print(f"[{key_name}] Cleanup error: {e}")

    try:
        await client.connect()
        if not await client.is_user_authorized():
            print(f"[{key_name}] Session expired/invalid! Skipping this ID.")
            await client.disconnect()
            return
        me = await client.get_me()
        my_id = me.id
        my_username = me.username
        OWNER_IDS.add(my_id)
        cleanup_backend_data(force_gc=True)
        print(f"[{key_name}] Successfully started!")
        asyncio.create_task(scheduler_loop())
        asyncio.create_task(sticker_loop())
        asyncio.create_task(auto_join_loop())
        asyncio.create_task(auto_cleanup_loop())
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
    asyncio.create_task(log_worker())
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
