import asyncio
import json
import random
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Dict, List, Set

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles

CARDS_DIR = Path(__file__).parent / "cards"
CARDS_DIR.mkdir(parents=True, exist_ok=True)
PICKS_PER_ROUND = 8
TOTAL_ROUNDS = 7
PREVIEW_SECONDS = 15
PICK_SECONDS = 60


class DraftRoom:
    def __init__(self, card_files: List[str]):
        self.all_cards = sorted(card_files)
        self.taken: Set[str] = set()
        self.picks: Dict[str, List[str]] = {"p1": [], "p2": []}
        self.round_picks: Dict[str, List[str]] = {"p1": [], "p2": []}
        self.last_round_picks: Dict[str, List[str]] = {"p1": [], "p2": []}
        self.ready: Dict[str, bool] = {"p1": False, "p2": False}
        self.round_num = 1
        self.phase = "waiting"  # "waiting" | "preview" | "picking" | "finished"
        self.phase_ends_at: float | None = None
        self.grid_order = self.all_cards[:]
        self.lock = asyncio.Lock()
        self.clients: Set[WebSocket] = set()
        self._shuffle_grid()

    def _shuffle_grid(self):
        order = self.all_cards[:]
        random.shuffle(order)
        self.grid_order = order

    def snapshot(self) -> dict:
        remaining = (
            0.0
            if self.phase_ends_at is None
            else max(0.0, self.phase_ends_at - time.time())
        )
        return {
            "round": self.round_num,
            "total_rounds": TOTAL_ROUNDS,
            "phase": self.phase,
            "seconds_left": round(remaining, 1),
            "grid_order": self.grid_order,
            "taken": sorted(self.taken),
            "picks": self.picks,
            "round_picks": self.round_picks,
            "last_round_picks": self.last_round_picks,
            "ready": self.ready,
            "picks_needed_this_round": PICKS_PER_ROUND,
        }

    async def broadcast(self):
        payload = json.dumps(self.snapshot())
        dead = []
        for ws in self.clients:
            try:
                await ws.send_text(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.clients.discard(ws)

    async def set_ready(self, player: str, is_ready: bool = True):
        async with self.lock:
            if self.phase != "waiting" or player not in ("p1", "p2"):
                return
            self.ready[player] = bool(is_ready)
            if self.ready["p1"] and self.ready["p2"]:
                # Both readied up: clear the previous round's tray display now that the new round is starting
                self.last_round_picks = {"p1": [], "p2": []}
                self.phase = "preview"
                self.phase_ends_at = time.time() + PREVIEW_SECONDS
        await self.broadcast()

    async def select_card(self, player: str, card: str) -> bool:
        async with self.lock:
            if self.phase != "picking" or player not in ("p1", "p2"):
                return False
            if card in self.taken or card not in self.all_cards:
                return False
            if len(self.round_picks[player]) >= PICKS_PER_ROUND:
                return False

            # First-arrival wins in free-for-all
            self.taken.add(card)
            self.picks[player].append(card)
            self.round_picks[player].append(card)

            both_done = (
                len(self.round_picks["p1"]) >= PICKS_PER_ROUND
                and len(self.round_picks["p2"]) >= PICKS_PER_ROUND
            )
        if both_done:
            await self.advance_round()
        else:
            await self.broadcast()
        return True

    async def autofill_remaining(self):
        avail = [c for c in self.grid_order if c not in self.taken]
        random.shuffle(avail)
        for player in ("p1", "p2"):
            while len(self.round_picks[player]) < PICKS_PER_ROUND and avail:
                card = avail.pop()
                self.taken.add(card)
                self.picks[player].append(card)
                self.round_picks[player].append(card)

    async def advance_round(self):
        async with self.lock:
            if self.phase == "finished":
                return
            if self.round_num >= TOTAL_ROUNDS:
                self.phase = "finished"
                self.phase_ends_at = None
            else:
                self.last_round_picks = {
                    "p1": self.round_picks["p1"][:],
                    "p2": self.round_picks["p2"][:],
                }
                self.round_num += 1
                self.round_picks = {"p1": [], "p2": []}
                self.ready = {"p1": False, "p2": False}
                self._shuffle_grid()
                self.phase = "waiting"
                self.phase_ends_at = None
        await self.broadcast()

    async def tick_loop(self):
        while True:
            await asyncio.sleep(0.5)
            changed = False
            async with self.lock:
                now = time.time()
                if (
                    self.phase == "preview"
                    and self.phase_ends_at is not None
                    and now >= self.phase_ends_at
                ):
                    self.phase = "picking"
                    self.phase_ends_at = now + PICK_SECONDS
                    changed = True
                elif (
                    self.phase == "picking"
                    and self.phase_ends_at is not None
                    and now >= self.phase_ends_at
                ):
                    await self.autofill_remaining()
                    changed = True
            if changed:
                if self.phase == "picking" and (
                    len(self.round_picks["p1"]) >= PICKS_PER_ROUND
                    and len(self.round_picks["p2"]) >= PICKS_PER_ROUND
                ):
                    await self.advance_round()
                else:
                    await self.broadcast()


room: DraftRoom | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global room
    exts = {".jpg", ".jpeg", ".png", ".webp"}
    CARDS_DIR.mkdir(parents=True, exist_ok=True)
    files = [
        p.name
        for p in CARDS_DIR.iterdir()
        if p.is_file() and p.suffix.lower() in exts
    ]
    print(f"Loaded {len(files)} cards from {CARDS_DIR}")
    room = DraftRoom(files)
    task = asyncio.create_task(room.tick_loop())
    try:
        yield
    finally:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


app = FastAPI(lifespan=lifespan)
app.mount("/cards", StaticFiles(directory=str(CARDS_DIR)), name="cards")


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    room.clients.add(ws)
    await ws.send_text(json.dumps(room.snapshot()))
    try:
        while True:
            msg = json.loads(await ws.receive_text())
            msg_type = msg.get("type")
            if msg_type == "pick":
                await room.select_card(msg.get("player"), msg.get("card"))
            elif msg_type == "ready":
                await room.set_ready(msg.get("player"), msg.get("ready", True))
    except WebSocketDisconnect:
        room.clients.discard(ws)


@app.get("/", response_class=HTMLResponse)
def index():
    return """
<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <title>Card Draft</title>
  <style>
    body { font-family: system-ui, sans-serif; background: #111; color: #eee; margin: 0; padding: 16px; }
    .top-bar { position: sticky; top: 0; background: #181818; padding: 12px; border-bottom: 1px solid #333; z-index: 10; }
    .status { display: flex; flex-wrap: wrap; gap: 16px; align-items: center; margin-bottom: 10px; font-weight: 600; }
    .conn { font-size: 12px; padding: 2px 8px; border-radius: 999px; background: #2b2b2b; }
    .conn.ok { background: #1b4332; color: #b7e4c7; }
    .conn.err { background: #5c1a1b; color: #ffb3b3; }
    button { background: #2b6cb0; color: #fff; border: none; border-radius: 6px; padding: 6px 12px; font-weight: 600; cursor: pointer; }
    button.is-ready { background: #2f855a; }
    .tray { display: flex; flex-wrap: wrap; gap: 6px; min-height: 76px; }
    .tray img { width: 54px; height: 72px; object-fit: cover; border-radius: 6px; border: 2px solid #4ea8de; }
    .grid { display: grid; grid-template-columns: repeat(auto-fill, 104px); gap: 8px; margin-top: 16px; justify-content: start; }
    .card { width: 104px; position: relative; display: flex; flex-direction: column; cursor: pointer; border-radius: 8px; overflow: hidden; border: 2px solid transparent; background: #1e1e1e; box-sizing: border-box; }
    .card .thumb { width: 100%; height: 138px; overflow: hidden; background: #141414; }
    .card .thumb img { width: 100%; height: 100%; object-fit: cover; display: block; }
    .card.taken { filter: grayscale(100%) brightness(0.45); cursor: not-allowed; }
    .card.locked { cursor: not-allowed; opacity: 0.85; }
    .label { font-size: 10px; text-align: center; padding: 2px; background: rgba(0,0,0,0.7); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
    .empty { color: #aaa; padding: 24px; border: 1px dashed #444; border-radius: 8px; grid-column: 1 / -1; text-align: center; }
  </style>
</head>
<body>
  <div class="top-bar">
    <div class="status">
      <span id="playerLabel"></span>
      <span id="connBadge" class="conn">Connecting...</span>
      <span id="roundLabel"></span>
      <span id="phaseLabel"></span>
      <span id="timerLabel"></span>
      <span id="countLabel"></span>
      <button id="readyBtn" type="button" style="display:none;">Ready for Round</button>
      <span id="readyStatus"></span>
    </div>
    <div class="tray" id="pickedTray"></div>
  </div>
  <div class="grid" id="grid"></div>

  <script>
    const params = new URLSearchParams(location.search);
    const player = (params.get("player") === "p2") ? "p2" : "p1";
    document.getElementById("playerLabel").textContent = `You: ${player.toUpperCase()}`;

    const connBadge = document.getElementById("connBadge");
    const readyBtn = document.getElementById("readyBtn");
    let latest = null;
    let syncedAt = performance.now();
    let lastGridKey = "";
    let lastTrayKey = "";
    let ws = null;
    let reconnectTimer = null;

    function setConn(text, state) {
      connBadge.textContent = text;
      connBadge.className = `conn ${state || ""}`.trim();
    }

    readyBtn.onclick = () => {
      if (ws && ws.readyState === WebSocket.OPEN) {
        const nextReady = !(latest && latest.ready && latest.ready[player]);
        ws.send(JSON.stringify({ type: "ready", player, ready: nextReady }));
      }
    };

    function connect() {
      clearTimeout(reconnectTimer);
      const wsProto = location.protocol === "https:" ? "wss" : "ws";
      ws = new WebSocket(`${wsProto}://${location.host}/ws`);

      ws.onopen = () => setConn("Live", "ok");

      ws.onmessage = (ev) => {
        latest = JSON.parse(ev.data);
        syncedAt = performance.now();
        render();
      };

      ws.onclose = () => {
        setConn("Reconnecting...", "err");
        reconnectTimer = setTimeout(connect, 1000);
      };

      ws.onerror = () => {
        setConn("WS Error", "err");
      };
    }

    function render() {
      if (!latest) return;

      const elapsed = (performance.now() - syncedAt) / 1000;
      const secsLeft = Math.max(0, (latest.seconds_left ?? 0) - elapsed).toFixed(1);

      const myTotalPicks = (latest.picks && latest.picks[player]) || [];
      const myRoundPicks = (latest.round_picks && latest.round_picks[player]) || [];
      const myLastRoundPicks = (latest.last_round_picks && latest.last_round_picks[player]) || [];
      const myRoundCount = myRoundPicks.length;
      const canPick = latest.phase === "picking" && myRoundCount < latest.picks_needed_this_round;

      const readyMap = latest.ready || { p1: false, p2: false };
      const myReady = !!readyMap[player];
      const opp = player === "p1" ? "p2" : "p1";
      const oppReady = !!readyMap[opp];

      document.getElementById("roundLabel").textContent = `Round ${latest.round}/${latest.total_rounds}`;
      document.getElementById("phaseLabel").textContent =
        latest.phase === "waiting" ? "Waiting for Both Players" :
        latest.phase === "preview" ? "Preview (No Picking)" :
        latest.phase === "picking" ? "Free-For-All Draft" : "Finished";
      document.getElementById("timerLabel").textContent =
        latest.phase === "waiting" ? "Time: Paused" :
        latest.phase === "finished" ? "Time: Done" : `Time: ${secsLeft}s`;
      document.getElementById("countLabel").textContent =
        `Round Picks: ${myRoundCount}/${latest.picks_needed_this_round} (Total: ${myTotalPicks.length})`;

      readyBtn.style.display = latest.phase === "waiting" ? "inline-block" : "none";
      readyBtn.textContent = myReady ? "Unready" : "Ready for Round";
      readyBtn.className = myReady ? "is-ready" : "";
      document.getElementById("readyStatus").textContent =
        latest.phase === "waiting"
          ? `Ready: You ${myReady ? "✓" : "…"} | ${opp.toUpperCase()} ${oppReady ? "✓" : "…"}`
          : "";

      const trayPicks = (latest.phase === "waiting" && myRoundCount === 0)
        ? myLastRoundPicks
        : myRoundPicks;
      const trayKey = JSON.stringify([latest.round, latest.phase, trayPicks]);
      if (trayKey !== lastTrayKey) {
        lastTrayKey = trayKey;
        const tray = document.getElementById("pickedTray");
        tray.innerHTML = "";
        for (const name of trayPicks) {
          const img = document.createElement("img");
          img.src = `/cards/${encodeURIComponent(name)}`;
          img.title = name;
          tray.appendChild(img);
        }
      }

      const taken = latest.taken || [];
      const gridOrder = latest.grid_order || [];
      const gridKey = JSON.stringify([latest.round, latest.phase, canPick, taken, gridOrder]);

      if (gridKey !== lastGridKey) {
        lastGridKey = gridKey;
        const takenSet = new Set(taken);
        const grid = document.getElementById("grid");
        grid.innerHTML = "";

        if (gridOrder.length === 0) {
          const empty = document.createElement("div");
          empty.className = "empty";
          empty.textContent = "No card images found in the cards/ folder on the server.";
          grid.appendChild(empty);
          return;
        }

        for (const name of gridOrder) {
          const isTaken = takenSet.has(name);
          const div = document.createElement("div");
          div.className = "card" + (isTaken ? " taken" : (!canPick ? " locked" : ""));

          const thumb = document.createElement("div");
          thumb.className = "thumb";

          const img = document.createElement("img");
          img.src = `/cards/${encodeURIComponent(name)}`;
          img.loading = "lazy";

          const lbl = document.createElement("div");
          lbl.className = "label";
          lbl.textContent = name.replace(/\.[^.]+$/, "");

          thumb.appendChild(img);
          div.appendChild(thumb);
          div.appendChild(lbl);

          if (!isTaken && canPick) {
            div.onclick = () => {
              if (ws && ws.readyState === WebSocket.OPEN) {
                ws.send(JSON.stringify({ type: "pick", player, card: name }));
              }
            };
          }
          grid.appendChild(div);
        }
      }
    }

    connect();
    setInterval(render, 200);
  </script>
</body>
</html>
"""

if __name__ == "__main__":
    uvicorn.run("web:app", host="0.0.0.0", port=8000, reload=False)
