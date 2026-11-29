import os
import json
import time
import random
import asyncio
from datetime import datetime
import pytz
import aiohttp
from aiohttp import web
from telethon import TelegramClient, events
from telethon.sessions import StringSession
from telethon.tl.types import ChannelParticipantsAdmins

# --- CONFIG ---
API_ID = int(os.environ.get("API_ID"))
API_HASH = os.environ.get("API_HASH")
SESSION_STRING = os.environ.get("SESSION_STRING")
GEMINI_KEY = os.environ.get("GEMINI_KEY", "").strip()
GROQ_KEY = os.environ.get("GROQ_KEY", "").strip()
OPENROUTER_KEY = os.environ.get("OPENROUTER_KEY", "").strip()
PORT = int(os.environ.get("PORT", 8080))

IST = pytz.timezone("Asia/Kolkata")
DATA_FILE = "bot_data.json"

def load_data():
    if os.path.exists(DATA_FILE):
        with open(DATA_FILE, "r") as f:
            return json.load(f)
    return {
        "ai_enabled": True,
        "dm_reply": "Hey abhi thoda busy hu baad me baat krta hu",
        "replied_dms": [],
        "schedules": []
    }

def save_data():
    with open(DATA_FILE, "w") as f:
        json.dump(data, f, indent=2)

data = load_data()
active_tags = {}
gemini_cooldown_until = 0
last_group_reply = {}
cached_gemini_model = None
cached_groq_model = None

SYSTEM_PROMPT = (
    "You are a real human chatting casually in a Telegram group. "
    "STRICT RULES: "
    "1. Only use 2 languages: if the user writes in English, reply in casual English. "
    "If the user writes in Hindi or Hinglish, reply in natural Hinglish (Roman script only, never Devanagari). "
    "2. NEVER use emojis. "
    "3. NEVER use punctuation marks like full stops, commas, exclamation marks, or question marks. "
    "4. Keep replies very short, natural, and plain text like a normal person texting fast."
)

# --- AUTO-FETCH WORKING MODEL LISTS ---
async def get_gemini_candidates(session):
    if cached_gemini_model:
        return [cached_gemini_model]
    candidates = []
    try:
        url = f"https://generativelanguage.googleapis.com/v1beta/models?key={GEMINI_KEY}"
        async with session.get(url, timeout=10) as resp:
            if resp.status == 200:
                res = await resp.json()
                for m in res.get("models", []):
                    name = m.get("name", "")
                    low = name.lower()
                    methods = m.get("supportedGenerationMethods", [])
                    if "generateContent" in methods and "flash" in low:
                        if not any(x in low for x in ["tts", "image", "audio", "live", "embedding", "2.0", "1.5"]):
                            candidates.append(name)
    except Exception:
        pass
    # Newer models ko pehle try karne ke liye reverse
    candidates.reverse()
    if "models/gemini-flash-latest" not in candidates:
        candidates.insert(0, "models/gemini-flash-latest")
    return candidates[:6]

async def get_groq_candidates(session):
    if cached_groq_model:
        return [cached_groq_model]
    candidates = []
    try:
        url = "https://api.groq.com/openai/v1/models"
        headers = {"Authorization": f"Bearer {GROQ_KEY}"}
        async with session.get(url, headers=headers, timeout=10) as resp:
            if resp.status == 200:
                res = await resp.json()
                for m in res.get("data", []):
                    mid = m.get("id", "")
                    low = mid.lower()
                    if not any(x in low for x in ["whisper", "tts", "guard", "prompt", "embed", "vision", "playai", "safeguard", "compound"]):
                        candidates.append(mid)
    except Exception:
        pass
    return candidates[:6]

# --- MULTI-AI ENGINE (Gemini -> Groq -> OpenRouter) ---
async def get_ai_reply(user_text, debug=False):
    global gemini_cooldown_until, cached_gemini_model, cached_groq_model
    now = time.time()
    errors = []

    async with aiohttp.ClientSession() as session:
        # 1st Priority: Gemini
        if GEMINI_KEY and (now >= gemini_cooldown_until or debug):
            for model_name in await get_gemini_candidates(session):
                try:
                    url = f"https://generativelanguage.googleapis.com/v1beta/{model_name}:generateContent?key={GEMINI_KEY}"
                    payload = {
                        "contents": [{"parts": [{"text": f"{SYSTEM_PROMPT}\n\nMessage: {user_text}\nReply:"}]}]
                    }
                    async with session.post(url, json=payload, timeout=15) as resp:
                        if resp.status == 200:
                            res = await resp.json()
                            parts = res.get("candidates", [{}])[0].get("content", {}).get("parts", [])
                            txt = "".join(p.get("text", "") for p in parts).strip()
                            if txt:
                                cached_gemini_model = model_name
                                return (f"Gemini ({model_name}) OK: {txt}", None) if debug else txt
                        elif resp.status == 429:
                            gemini_cooldown_until = now + 3600
                            errors.append(f"Gemini 429 (Limit Full)")
                            break
                        else:
                            cached_gemini_model = None
                            errors.append(f"Gemini {model_name} HTTP {resp.status}")
                except Exception as e:
                    errors.append(f"Gemini Err: {e}")

        # 2nd Priority: Groq
        if GROQ_KEY:
            for groq_model in await get_groq_candidates(session):
                try:
                    url = "https://api.groq.com/openai/v1/chat/completions"
                    headers = {"Authorization": f"Bearer {GROQ_KEY}", "Content-Type": "application/json"}
                    payload = {
                        "model": groq_model,
                        "messages": [
                            {"role": "system", "content": SYSTEM_PROMPT},
                            {"role": "user", "content": user_text}
                        ],
                        "max_tokens": 80
                    }
                    async with session.post(url, headers=headers, json=payload, timeout=15) as resp:
                        if resp.status == 200:
                            res = await resp.json()
                            msg_obj = res.get("choices", [{}])[0].get("message", {})
                            txt = (msg_obj.get("content") or "").strip()
                            if txt:
                                cached_groq_model = groq_model
                                return (f"Groq ({groq_model}) OK: {txt}", None) if debug else txt
                        else:
                            cached_groq_model = None
                            errors.append(f"Groq {groq_model} HTTP {resp.status}")
                except Exception as e:
                    errors.append(f"Groq Err: {e}")

        # 3rd Priority: OpenRouter
        if OPENROUTER_KEY:
            try:
                url = "https://openrouter.ai/api/v1/chat/completions"
                headers = {"Authorization": f"Bearer {OPENROUTER_KEY}", "Content-Type": "application/json"}
                payload = {
                    "model": "openrouter/free",
                    "messages": [
                        {"role": "system", "content": SYSTEM_PROMPT},
                        {"role": "user", "content": user_text}
                    ],
                    "max_tokens": 80
                }
                async with session.post(url, headers=headers, json=payload, timeout=15) as resp:
                    if resp.status == 200:
                        res = await resp.json()
                        msg_obj = res.get("choices", [{}])[0].get("message", {})
                        txt = (msg_obj.get("content") or "").strip()
                        if txt:
                            return (f"OpenRouter OK: {txt}", None) if debug else txt
                        else:
                            errors.append("OpenRouter empty reply")
                    else:
                        errors.append(f"OpenRouter HTTP {resp.status}")
            except Exception as e:
                errors.append(f"OpenRouter Err: {e}")

    if debug:
        return (None, "\n".join(errors[:6]) if errors else "Koi API key set nahi hai")
    return None

def clean_text(text):
    for ch in [".", ",", "!", "?", ";", ":", '"', "'"]:
        text = text.replace(ch, "")
    return text.strip()

client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)

# --- HELPER: SAARE GROUPS ME SAFE BROADCAST ---
async def send_to_all_groups(msg_text):
    sent_count = 0
    async for dialog in client.iter_dialogs():
        if dialog.is_group:
            try:
                await client.send_message(dialog.id, msg_text)
                sent_count += 1
                await asyncio.sleep(random.uniform(2.5, 4.5))
            except Exception:
                await asyncio.sleep(3)
    return sent_count

# --- SELF COMMANDS ---
@client.on(events.NewMessage(outgoing=True, pattern=r"^\.testai (.+)"))
async def test_ai_cmd(event):
    msg = event.pattern_match.group(1).strip()
    await event.edit("AI test kar raha hu...")
    ok, err = await get_ai_reply(msg, debug=True)
    if ok:
        await event.edit(ok)
    else:
        await event.edit(f"AI Fail hua:\n{err}")

@client.on(events.NewMessage(outgoing=True, pattern=r"^\.all (.+)"))
async def broadcast_all_cmd(event):
    msg = event.pattern_match.group(1).strip()
    await event.edit("Saare groups me message bhej raha hu...")
    count = await send_to_all_groups(msg)
    await event.edit(f"Done! {count} groups me message bhej diya gaya")

@client.on(events.NewMessage(outgoing=True, pattern=r"^\.setdm (.+)"))
async def set_dm_cmd(event):
    data["dm_reply"] = event.pattern_match.group(1).strip()
    data["replied_dms"] = []
    save_data()
    await event.edit(f"DM auto reply set ho gaya:\n{data['dm_reply']}")

@client.on(events.NewMessage(outgoing=True, pattern=r"^\.ai (on|off)"))
async def ai_toggle_cmd(event):
    status = event.pattern_match.group(1)
    data["ai_enabled"] = (status == "on")
    save_data()
    await event.edit(f"Group AI chatting ab {status.upper()} hai")

@client.on(events.NewMessage(outgoing=True, pattern=r"^\.timer (\d+)([smh]) (.+)"))
async def timer_cmd(event):
    amount = int(event.pattern_match.group(1))
    unit = event.pattern_match.group(2)
    msg = event.pattern_match.group(3).strip()
    mult = {"s": 1, "m": 60, "h": 3600}[unit]
    run_at = time.time() + (amount * mult)
    sched_id = str(int(time.time() * 1000))[-5:]
    data["schedules"].append({
        "id": sched_id, "type": "timer",
        "run_at": run_at, "msg": msg
    })
    save_data()
    await event.edit(f"Timer set ho gaya ({amount}{unit} baad saare GCs me jayega) ID: {sched_id}")

@client.on(events.NewMessage(outgoing=True, pattern=r"^\.(?:daily|dailyall) (\d{2}:\d{2}) (.+)"))
async def daily_cmd(event):
    time_str = event.pattern_match.group(1)
    msg = event.pattern_match.group(2).strip()
    sched_id = str(int(time.time() * 1000))[-5:]
    data["schedules"].append({
        "id": sched_id, "type": "daily",
        "time": time_str, "msg": msg, "last_sent": ""
    })
    save_data()
    await event.edit(f"Daily schedule set ho gaya roz {time_str} IST par saare GCs me jayega ID: {sched_id}")

@client.on(events.NewMessage(outgoing=True, pattern=r"^\.listschedule$"))
async def list_sched_cmd(event):
    if not data["schedules"]:
        await event.edit("Koi schedule set nahi hai")
        return
    lines = ["Active Schedules (All GCs):"]
    for s in data["schedules"]:
        if s["type"] in ("daily", "daily_all"):
            lines.append(f"ID {s['id']} | Daily {s['time']} IST | {s['msg']}")
        else:
            mins = max(0, int((s["run_at"] - time.time()) / 60))
            lines.append(f"ID {s['id']} | Timer {mins}m left | {s['msg']}")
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

# --- TAG ALL (Aap + Group Admins) ---
async def is_admin_or_self(event):
    if event.out:
        return True
    try:
        admins = await client.get_participants(event.chat_id, filter=ChannelParticipantsAdmins)
        return any(a.id == event.sender_id for a in admins)
    except Exception:
        return False

@client.on(events.NewMessage(pattern=r"^\.tagall (.+)"))
async def tagall_cmd(event):
    if not event.is_group:
        return
    if not await is_admin_or_self(event):
        return
    msg_text = event.pattern_match.group(1).strip()
    chat_id = event.chat_id
    active_tags[chat_id] = True

    participants = await client.get_participants(chat_id)
    for user in participants:
        if not active_tags.get(chat_id, False):
            break
        if user.bot or user.deleted:
            continue
        name = user.first_name or "Friend"
        mention = f"[{name}](tg://user?id={user.id})"
        try:
            await client.send_message(chat_id, f"{mention} {msg_text}")
            await asyncio.sleep(random.uniform(2.5, 4.0))
        except Exception:
            await asyncio.sleep(5)
    active_tags[chat_id] = False

@client.on(events.NewMessage(pattern=r"^\.stoptag$"))
async def stoptag_cmd(event):
    if event.is_group and await is_admin_or_self(event):
        active_tags[event.chat_id] = False
        await event.reply("Tagging rok di gayi hai")

# --- FIXED 1-TIME DM AUTO-REPLY ---
@client.on(events.NewMessage(incoming=True, func=lambda e: e.is_private))
async def dm_auto_reply(event):
    sender = await event.get_sender()
    if sender.bot:
        return
    uid = sender.id
    if uid not in data["replied_dms"]:
        data["replied_dms"].append(uid)
        save_data()
        await asyncio.sleep(random.uniform(5, 12))
        async with client.action(event.chat_id, "typing"):
            await asyncio.sleep(random.uniform(2, 4))
        await event.reply(data["dm_reply"])

# --- GROUP AI CHATTING (Tag/Mention Priority + Cooldown) ---
@client.on(events.NewMessage(incoming=True, func=lambda e: e.is_group))
async def group_ai_chat(event):
    if not data["ai_enabled"]:
        return
    text = event.raw_text
    if not text or text.startswith(".") or len(text) < 2:
        return
    sender = await event.get_sender()
    if not sender or sender.bot:
        return

    chat_id = event.chat_id
    now = time.time()
    is_tagged = bool(event.mentioned)

    if not is_tagged and (now - last_group_reply.get(chat_id, 0) < 20):
        return
    last_group_reply[chat_id] = now

    reply_text = await get_ai_reply(text)
    if not reply_text:
        return
    reply_text = clean_text(reply_text)
    if not reply_text:
        return

    await asyncio.sleep(random.uniform(8, 18))
    async with client.action(chat_id, "typing"):
        await asyncio.sleep(random.uniform(3, 5))
    await event.reply(reply_text)

# --- UNLIMITED SCHEDULER LOOP (ALL GCs) ---
async def scheduler_loop():
    while True:
        now_ts = time.time()
        now_ist = datetime.now(IST)
        curr_hm = now_ist.strftime("%H:%M")
        curr_date = now_ist.strftime("%Y-%m-%d")
        changed = False

        for s in list(data["schedules"]):
            try:
                if s["type"] == "timer" and now_ts >= s["run_at"]:
                    data["schedules"].remove(s)
                    changed = True
                    asyncio.create_task(send_to_all_groups(s["msg"]))
                elif s["type"] in ("daily", "daily_all") and s["time"] == curr_hm and s.get("last_sent") != curr_date:
                    s["last_sent"] = curr_date
                    changed = True
                    asyncio.create_task(send_to_all_groups(s["msg"]))
            except Exception:
                pass
        if changed:
            save_data()
        await asyncio.sleep(15)

# --- KEEP-ALIVE WEB SERVER ---
async def handle_ping(request):
    return web.Response(text="Bot is alive!")

async def start_web_server():
    app = web.Application()
    app.router.add_get("/", handle_ping)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()

async def main():
    await start_web_server()
    await client.start()
    print("Userbot successfully started!")
    asyncio.create_task(scheduler_loop())
    await client.run_until_disconnected()

if __name__ == "__main__":
    asyncio.run(main())
