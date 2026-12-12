import os
import asyncio
import random
from collections import deque
from datetime import datetime
import pytz
import aiohttp
from aiohttp import web
from telethon import TelegramClient, events
from telethon.sessions import StringSession
from telethon.tl.types import ChannelParticipantsAdmins

# ================= CONFIG =================
API_ID = int(os.environ.get("API_ID", 0))
API_HASH = os.environ.get("API_HASH", "")
SESSION_STRING = os.environ.get("SESSION_STRING", "")
GROQ_API_KEY = os.environ.get("GROQ_API_KEY", "")
PORT = int(os.environ.get("PORT", 10000))

IST = pytz.timezone("Asia/Kolkata")

client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)

# ================= STATE =================
AI_ENABLED = True  # By default ON
reply_queue = asyncio.Queue()
chat_memory = {}  # {(chat_id, sender_id): deque(maxlen=6)}
tagall_running = {}  # {chat_id: bool}

daily_schedules = []  # [{"id": 1, "chat_id": int, "time": "06:00", "text": str, "last_sent": ""}]
schedule_counter = 1
dm_auto_text = None

SYSTEM_PROMPT = (
    "You are a normal human chatting on Telegram. "
    "Reply in the EXACT same language and script the user used (Hinglish, Hindi, or English). "
    "Keep replies very short, natural, and to the point (maximum 1 to 2 short sentences). "
    "Never say you are an AI, bot, or assistant. No extra gyaan, no bullet points, no robotic greetings."
)


# ================= GROQ FREE AI =================
async def get_ai_reply(chat_id, sender_id, user_text):
    if not GROQ_API_KEY:
        return None

    key = (chat_id, sender_id)
    if key not in chat_memory:
        chat_memory[key] = deque(maxlen=6)

    chat_memory[key].append({"role": "user", "content": user_text})

    messages = [{"role": "system", "content": SYSTEM_PROMPT}] + list(chat_memory[key])

    url = "https://api.groq.com/openai/v1/chat/completions"
    headers = {
        "Authorization": f"Bearer {GROQ_API_KEY}",
        "Content-Type": "application/json",
    }
    payload = {
        "model": "llama-3.3-70b-versatile",
        "messages": messages,
        "temperature": 0.7,
        "max_tokens": 120,
    }

    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(url, headers=headers, json=payload, timeout=20) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    reply = data["choices"][0]["message"]["content"].strip()
                    chat_memory[key].append({"role": "assistant", "content": reply})
                    return reply
    except Exception as e:
        print(f"AI Error: {e}")
    return None


# ================= 1-BY-1 REPLY WORKER =================
async def reply_worker():
    while True:
        event = await reply_queue.get()
        try:
            if not AI_ENABLED:
                reply_queue.task_done()
                continue

            user_text = event.raw_text.strip()
            if not user_text:
                reply_queue.task_done()
                continue

            # Mark as read (seen)
            await client.send_read_acknowledge(event.chat_id, event.message)
            await asyncio.sleep(random.uniform(1.0, 2.5))

            # Generate AI reply
            reply = await get_ai_reply(event.chat_id, event.sender_id, user_text)
            if reply:
                # Show natural typing status
                typing_time = min(max(len(reply) * 0.05, 2.0), 5.5)
                async with client.action(event.chat_id, "typing"):
                    await asyncio.sleep(typing_time)
                await event.reply(reply)

            # Small gap before picking next person from queue
            await asyncio.sleep(random.uniform(1.5, 3.0))
        except Exception as e:
            print(f"Queue Worker Error: {e}")
        finally:
            reply_queue.task_done()


# ================= INCOMING MESSAGES (AUTO AI) =================
@client.on(events.NewMessage(incoming=True))
async def handle_incoming(event):
    if not AI_ENABLED:
        return

    sender = await event.get_sender()
    if not sender or getattr(sender, "bot", False):
        return

    # Private DM: reply if AI is ON (and optional .setdm)
    if event.is_private:
        if dm_auto_text:
            await event.reply(dm_auto_text)
        else:
            await reply_queue.put(event)
        return

    # Group: reply only when tagged or replied to
    if event.is_group and event.mentioned:
        await reply_queue.put(event)


# ================= MASTER ON / OFF COMMANDS =================
@client.on(events.NewMessage(outgoing=True, pattern=r"^\.aion$"))
async def cmd_aion(event):
    global AI_ENABLED
    AI_ENABLED = True
    await event.edit("AI auto-reply ON kar diya gaya hai.")


@client.on(events.NewMessage(outgoing=True, pattern=r"^\.aioff$"))
async def cmd_aioff(event):
    global AI_ENABLED
    AI_ENABLED = False
    await event.edit("AI auto-reply OFF kar diya gaya hai.")


# ================= ADMIN TAG-ALL COMMANDS =================
@client.on(events.NewMessage(outgoing=True, pattern=r"^\.tagall(?:\s+(.*))?$"))
async def cmd_tagall(event):
    if not event.is_group:
        await event.edit("Ye command sirf groups mein kaam karega.")
        return

    chat_id = event.chat_id
    if tagall_running.get(chat_id):
        await event.edit("Tag-all pehle se chal raha hai. Rokne ke liye .stoptag bhejo.")
        return

    msg_text = event.pattern_match.group(1) or "Sab log dhyan do!"
    await event.delete()

    tagall_running[chat_id] = True
    try:
        members = []
        async for user in client.iter_participants(chat_id):
            if not user.bot and not user.deleted:
                name = user.first_name or "Member"
                members.append(f"[{name}](tg://user?id={user.id})")

        # Safe batches of 5 members with 3.5 sec gap
        for i in range(0, len(members), 5):
            if not tagall_running.get(chat_id):
                break
            batch = " ".join(members[i : i + 5])
            await client.send_message(chat_id, f"{msg_text}\n\n{batch}")
            await asyncio.sleep(3.5)
    except Exception as e:
        print(f"TagAll Error: {e}")
    finally:
        tagall_running[chat_id] = False


@client.on(events.NewMessage(outgoing=True, pattern=r"^\.stoptag$"))
async def cmd_stoptag(event):
    tagall_running[event.chat_id] = False
    await event.edit("Tag-all rok diya gaya hai.")


# ================= OLD FEATURES (SCHEDULE, DM, ALL) =================
@client.on(events.NewMessage(outgoing=True, pattern=r"^\.setdm(?:\s+(.*))?$"))
async def cmd_setdm(event):
    global dm_auto_text
    text = event.pattern_match.group(1)
    if not text or text.lower() == "off":
        dm_auto_text = None
        await event.edit("Fixed DM reply OFF. Ab DM mein AI reply karega.")
    else:
        dm_auto_text = text
        await event.edit(f"Fixed DM reply set: {text}")


@client.on(events.NewMessage(outgoing=True, pattern=r"^\.daily\s+(\d{2}:\d{2})\s+(.+)$"))
async def cmd_daily(event):
    global schedule_counter
    time_str = event.pattern_match.group(1)
    text = event.pattern_match.group(2)
    daily_schedules.append({
        "id": schedule_counter,
        "chat_id": event.chat_id,
        "time": time_str,
        "text": text,
        "last_sent": "",
    })
    await event.edit(f"Schedule #{schedule_counter} set for {time_str} IST.")
    schedule_counter += 1


@client.on(events.NewMessage(outgoing=True, pattern=r"^\.listschedule$"))
async def cmd_listschedule(event):
    if not daily_schedules:
        await event.edit("Koi active schedule nahi hai.")
        return
    lines = [f"#{s['id']} | {s['time']} IST | {s['text']}" for s in daily_schedules]
    await event.edit("Active Schedules:\n" + "\n".join(lines))


@client.on(events.NewMessage(outgoing=True, pattern=r"^\.delschedule\s+(\d+)$"))
async def cmd_delschedule(event):
    sid = int(event.pattern_match.group(1))
    global daily_schedules
    before = len(daily_schedules)
    daily_schedules = [s for s in daily_schedules if s["id"] != sid]
    if len(daily_schedules) < before:
        await event.edit(f"Schedule #{sid} delete ho gaya.")
    else:
        await event.edit(f"Schedule #{sid} nahi mila.")


@client.on(events.NewMessage(outgoing=True, pattern=r"^\.all\s+(.+)$"))
async def cmd_all(event):
    text = event.pattern_match.group(1)
    await event.edit("Sabhi groups mein bhej raha hoon...")
    sent = 0
    async for dialog in client.iter_dialogs():
        if dialog.is_group:
            try:
                await client.send_message(dialog.id, text)
                sent += 1
                await asyncio.sleep(2.5)
            except Exception:
                pass
    await event.edit(f"Message {sent} groups mein bhej diya gaya.")


# ================= IST SCHEDULER LOOP =================
async def scheduler_loop():
    while True:
        now = datetime.now(IST)
        current_time = now.strftime("%H:%M")
        today_str = now.strftime("%Y-%m-%d")

        for s in daily_schedules:
            if s["time"] == current_time and s["last_sent"] != today_str:
                try:
                    await client.send_message(s["chat_id"], s["text"])
                    s["last_sent"] = today_str
                except Exception as e:
                    print(f"Schedule Error: {e}")

        await asyncio.sleep(20)


# ================= RENDER KEEP-ALIVE SERVER =================
async def health_check(request):
    return web.Response(text="Bot is alive!")


async def start_web_server():
    app = web.Application()
    app.router.add_get("/", health_check)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()


# ================= MAIN =================
async def main():
    await start_web_server()
    await client.start()
    print("New AI Profile Bot Started!")
    asyncio.create_task(reply_worker())
    asyncio.create_task(scheduler_loop())
    await client.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())
