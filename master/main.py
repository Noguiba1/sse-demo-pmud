r"""
MASTER - coordina les tasques, les reparteix entre workers (slaves)
i emet l'estat en temps real cap als navegadors amb Server-Sent Events.

Cicle de vida d'una tasca:
    PENDING -> ASSIGNED -> RUNNING -> VALIDATING -> COMPLETED
                                          \-> FAILED (es reintenta una vegada)
"""
import asyncio
import json
import os
import random
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import FileResponse
from fastapi.sse import EventSourceResponse, ServerSentEvent
from pydantic import BaseModel

AUTO_TASKS = os.getenv("AUTO_TASKS", "true").lower() == "true"
AUTO_INTERVAL = float(os.getenv("AUTO_INTERVAL", "4"))
WORKER_CAPACITY = int(os.getenv("WORKER_CAPACITY", "2"))
ONLINE_TTL = 10          # segons sense heartbeat => worker offline
MAX_ATTEMPTS = 2
HEARTBEAT_SSE = 15       # segons entre comentaris ": ping"
MAX_TASKS_KEPT = 60

ACTIVE_STATES = {"ASSIGNED", "RUNNING", "VALIDATING"}
NAMES = ["Generar informe", "Processar imatges", "Enviar notificacions",
         "Sincronitzar BD", "Backup nocturn", "Indexar documents",
         "Validar dades", "Exportar CSV", "Comprimir logs", "Actualitzar cache"]

# ---------------------------------------------------------------- estat
tasks: dict[str, dict] = {}
workers: dict[str, dict] = {}
event_log: deque = deque(maxlen=1000)   # per reenviar events amb Last-Event-ID
subscribers: set[asyncio.Queue] = set()
counter = {"id": 0, "seq": 0}


def publish(event: str, data: dict) -> None:
    """Afegeix un event al registre i l'envia a tots els subscriptors SSE."""
    counter["id"] += 1
    ev = {"id": counter["id"], "event": event, "data": data}
    event_log.append(ev)
    for q in list(subscribers):
        q.put_nowait(ev)


def load_of(name: str) -> int:
    return sum(1 for t in tasks.values() if t["worker"] == name and t["state"] in ACTIVE_STATES)


def worker_view(w: dict) -> dict:
    return {"name": w["name"], "status": w["status"], "active": load_of(w["name"]),
            "done": sum(1 for t in tasks.values()
                        if t["worker"] == w["name"] and t["state"] == "COMPLETED"),
            "capacity": WORKER_CAPACITY}


def refresh_worker(name: str | None) -> None:
    if name and name in workers:
        publish("worker", worker_view(workers[name]))


def set_task(task: dict, **changes) -> None:
    prev_worker = task["worker"]
    task.update(changes)
    task["updated_at"] = time.time()
    publish("task", task)
    refresh_worker(prev_worker)
    if task["worker"] != prev_worker:
        refresh_worker(task["worker"])


def new_task(name: str | None = None) -> dict:
    counter["seq"] += 1
    t = {"id": uuid.uuid4().hex[:8], "seq": counter["seq"],
         "name": name or random.choice(NAMES), "state": "PENDING", "progress": 0,
         "worker": None, "attempts": 0, "message": "", "updated_at": time.time()}
    tasks[t["id"]] = t
    publish("task", t)
    trim_tasks()
    return t


def trim_tasks() -> None:
    """Elimina les tasques finalitzades més antigues per no créixer indefinidament."""
    if len(tasks) <= MAX_TASKS_KEPT:
        return
    done = sorted((t for t in tasks.values() if t["state"] in ("COMPLETED", "FAILED")),
                  key=lambda t: t["updated_at"])
    for t in done[: len(tasks) - MAX_TASKS_KEPT]:
        del tasks[t["id"]]
        publish("removed", {"id": t["id"]})


# ------------------------------------------------------ bucles de fons
def pick_worker() -> dict | None:
    candidates = [w for w in workers.values()
                  if w["status"] == "online" and load_of(w["name"]) < WORKER_CAPACITY]
    return min(candidates, key=lambda w: load_of(w["name"])) if candidates else None


async def scheduler() -> None:
    async with httpx.AsyncClient(timeout=3) as client:
        while True:
            await asyncio.sleep(1)
            now = time.time()

            # 1) detectar workers caiguts i reassignar les seves tasques
            for w in workers.values():
                alive = now - w["last_seen"] < ONLINE_TTL
                if alive != (w["status"] == "online"):
                    w["status"] = "online" if alive else "offline"
                    publish("worker", worker_view(w))
                    if not alive:
                        for t in list(tasks.values()):
                            if t["worker"] == w["name"] and t["state"] in ACTIVE_STATES:
                                set_task(t, state="PENDING", progress=0, worker=None,
                                         message=f"{w['name']} ha caigut: es reassigna")

            # 2) repartir tasques pendents
            for t in [t for t in tasks.values() if t["state"] == "PENDING"]:
                w = pick_worker()
                if not w:
                    break
                set_task(t, state="ASSIGNED", worker=w["name"], progress=0,
                         attempts=t["attempts"] + 1, message="")
                try:
                    r = await client.post(f"{w['url']}/execute",
                                          json={"task_id": t["id"], "name": t["name"]})
                    r.raise_for_status()
                except httpx.HTTPError:
                    set_task(t, state="PENDING", worker=None, attempts=t["attempts"] - 1,
                             message=f"No s'ha pogut contactar amb {w['name']}")


async def auto_generator() -> None:
    while True:
        await asyncio.sleep(AUTO_INTERVAL)
        backlog = sum(1 for t in tasks.values()
                      if t["state"] == "PENDING" or t["state"] in ACTIVE_STATES)
        if backlog < 8 and any(w["status"] == "online" for w in workers.values()):
            new_task()


@asynccontextmanager
async def lifespan(app: FastAPI):
    bg = [asyncio.create_task(scheduler())]
    if AUTO_TASKS:
        bg.append(asyncio.create_task(auto_generator()))
    yield
    for b in bg:
        b.cancel()


app = FastAPI(title="SSE Master", lifespan=lifespan)


# ------------------------------------------------------------ API pública
@app.get("/")
async def index():
    return FileResponse("static/index.html")


@app.get("/api/state")
async def state():
    return {"tasks": list(tasks.values()), "workers": [worker_view(w) for w in workers.values()]}


class NewTask(BaseModel):
    name: str | None = None
    count: int = 1


@app.post("/api/tasks")
async def create_tasks(body: NewTask):
    created = [new_task(body.name) for _ in range(max(1, min(body.count, 20)))]
    return {"created": [t["id"] for t in created]}


@app.get("/events", response_class=EventSourceResponse)
async def events(last_event_id: str | None = Header(default=None),
                 last_id: str | None = None):
    """
    Endpoint SSE amb el suport natiu de FastAPI: és una funció generadora
    (yield) amb response_class=EventSourceResponse. FastAPI converteix cada
    ServerSentEvent al format text/event-stream.

    Si el client envia Last-Event-ID (reconnexió automàtica del navegador) o
    ?last_id=N (reconnexió manual), es reenvien els events perduts. En cas
    contrari s'envia una foto completa de l'estat (snapshot).
    """
    raw = last_event_id or last_id
    resume_from = int(raw) if raw and raw.isdigit() else None

    q: asyncio.Queue = asyncio.Queue()
    subscribers.add(q)              # ens subscrivim ABANS de reenviar: no es perd res
    try:
        # comentari + retry: el navegador esperarà 3 s abans de reconnectar
        yield ServerSentEvent(comment="connected", retry=3000)

        last_sent = 0
        oldest = event_log[0]["id"] if event_log else 0
        if resume_from is not None and (not event_log or resume_from >= oldest - 1):
            for ev in list(event_log):
                if ev["id"] > resume_from:
                    last_sent = ev["id"]
                    yield ServerSentEvent(event=ev["event"], data=ev["data"], id=str(ev["id"]))
            last_sent = max(last_sent, resume_from)
        else:
            snap = {"tasks": list(tasks.values()),
                    "workers": [worker_view(w) for w in workers.values()]}
            yield ServerSentEvent(event="snapshot", data=snap)   # sense id
            last_sent = counter["id"]

        while True:
            try:
                ev = await asyncio.wait_for(q.get(), timeout=HEARTBEAT_SSE)
            except asyncio.TimeoutError:
                yield ServerSentEvent(comment="ping")            # heartbeat
                continue
            if ev["id"] > last_sent:
                last_sent = ev["id"]
                yield ServerSentEvent(event=ev["event"], data=ev["data"], id=str(ev["id"]))
    finally:
        subscribers.discard(q)


# ------------------------------------------------- API interna (workers)
class Heartbeat(BaseModel):
    name: str
    url: str


@app.post("/internal/heartbeat")
async def heartbeat(hb: Heartbeat):
    w = workers.get(hb.name)
    if w is None:
        w = workers[hb.name] = {"name": hb.name, "url": hb.url, "status": "online",
                                "last_seen": time.time()}
        publish("worker", worker_view(w))
    else:
        w["last_seen"] = time.time()
        w["url"] = hb.url
        if w["status"] != "online":
            w["status"] = "online"
            publish("worker", worker_view(w))
    return {"ok": True}


class StateUpdate(BaseModel):
    worker: str
    state: str
    progress: int = 0
    message: str = ""


@app.post("/internal/tasks/{task_id}/state")
async def update_state(task_id: str, body: StateUpdate):
    t = tasks.get(task_id)
    if t is None or t["worker"] != body.worker or t["state"] not in ACTIVE_STATES:
        raise HTTPException(409, "La tasca ja no pertany a aquest worker")
    if body.state == "FAILED" and t["attempts"] < MAX_ATTEMPTS:
        set_task(t, state="PENDING", worker=None, progress=0,
                 message=f"Ha fallat a {body.worker}: es reintenta")
    else:
        set_task(t, state=body.state, progress=body.progress, message=body.message)
    return {"ok": True}
