import logging, json, asyncio
from uuid import uuid4
from pathlib import Path
from urllib.parse import parse_qs
from typing import Dict, Set

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

# === ЛОГИ ===
logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("chat")

app = FastAPI(title="Messenger+ (rooms, ttl, reactions, whisper, typing)")

# ---- статический фронтенд ----
BASE_DIR = Path(__file__).resolve().parents[2]
WEB_DIR = BASE_DIR / "web"
app.mount("/static", StaticFiles(directory=str(WEB_DIR)), name="static")

@app.get("/")
async def health():
    return {"status": "ok"}

@app.get("/chat")
async def chat_page():
    return FileResponse(str(WEB_DIR / "index.html"))

@app.on_event("startup")
async def _startup():
    log.info(f"WEB_DIR = {WEB_DIR}")
    log.info(f"ROUTES = {[r.path for r in app.routes]}")

# ---- Хаб комнат ----
class RoomHub:
    def __init__(self):
        self.rooms: Dict[str, Set[WebSocket]] = {}             # room -> set(ws)
        self.members: Dict[str, Dict[str, WebSocket]] = {}     # room -> {name: ws}
        self.messages: Dict[str, dict] = {}                    # msg_id -> {room, from, text}
        self.reactions: Dict[str, Dict[str, int]] = {}         # msg_id -> {emoji: count}

    async def join(self, room: str, ws: WebSocket, name: str):
        await ws.accept()
        self.rooms.setdefault(room, set()).add(ws)
        self.members.setdefault(room, {})[name] = ws

    def leave(self, room: str, ws: WebSocket, name: str):
        if room in self.rooms:
            self.rooms[room].discard(ws)
            if not self.rooms[room]:
                del self.rooms[room]
        if room in self.members and self.members[room].get(name) is ws:
            del self.members[room][name]
            if not self.members[room]:
                del self.members[room]

    async def send_room(self, room: str, payload: dict):
        msg = json.dumps(payload, ensure_ascii=False)
        for ws in list(self.rooms.get(room, set())):
            try:
                await ws.send_text(msg)
            except Exception:
                pass

    async def send_to(self, ws: WebSocket, payload: dict):
        await ws.send_text(json.dumps(payload, ensure_ascii=False))

hub = RoomHub()

# ---- WebSocket ----
@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    qs = parse_qs(ws.url.query)
    room = (qs.get("room", ["general"]))[0]
    name = (qs.get("name", ["anon"]))[0]

    log.info(f"[JOIN TRY] room={room} name={name} addr={ws.client.host}:{ws.client.port}")
    await hub.join(room, ws, name)
    log.info(f"[JOIN OK ] room={room} name={name} active={len(hub.rooms.get(room, set()))}")

    try:
        await hub.send_room(room, {"type": "system", "text": f"👋 {name} вошёл(ла) в {room}"})
        while True:
            raw = await ws.receive_text()
            log.info(f"[RECV    ] room={room} name={name} raw={raw!r}")

            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                data = {"type": "message", "text": raw}

            t = data.get("type")

            # обычное сообщение
            if t == "message":
                msg_id = str(uuid4())
                text = str(data.get("text", ""))
                ttl = int(data.get("ttl", 0))
                hub.messages[msg_id] = {"room": room, "from": name, "text": text}
                await hub.send_room(room, {"type": "message", "id": msg_id, "from": name, "text": text})
                if ttl > 0:
                    async def expire():
                        await asyncio.sleep(ttl)
                        await hub.send_room(room, {"type": "delete", "id": msg_id})
                    asyncio.create_task(expire())
                continue

            # реакция
            if t == "react":
                msg_id = data.get("id")
                emoji = str(data.get("emoji", ""))[:4]
                if msg_id in hub.messages and emoji:
                    hub.reactions.setdefault(msg_id, {})
                    hub.reactions[msg_id][emoji] = hub.reactions[msg_id].get(emoji, 0) + 1
                    await hub.send_room(room, {
                        "type": "reaction", "id": msg_id, "emoji": emoji,
                        "from": name, "count": hub.reactions[msg_id][emoji]
                    })
                continue

            # шёпот
            if t == "whisper":
                to = str(data.get("to", ""))
                text = str(data.get("text", ""))
                dst = hub.members.get(room, {}).get(to)
                payload = {"type": "whisper", "from": name, "to": to, "text": text}
                if dst:
                    await hub.send_to(dst, payload)
                await hub.send_to(ws, payload)
                continue

            # typing
            if t == "typing":
                state = bool(data.get("state", False))
                await hub.send_room(room, {"type": "typing", "from": name, "state": state})
                continue

    except WebSocketDisconnect:
        hub.leave(room, ws, name)
        await hub.send_room(room, {"type": "system", "text": f"👋 {name} вышел(ла) из {room}"})
        log.info(f"[LEAVE   ] room={room} name={name} active={len(hub.rooms.get(room, set()))}")
