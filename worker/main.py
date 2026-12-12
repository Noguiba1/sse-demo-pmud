"""
WORKER (slave) - rep tasques del master, les executa simulant feina amb
asyncio.sleep i va informant del progrés. Cada worker pot executar diverses
tasques alhora en un sol fil gràcies a la programació asíncrona.
"""
import asyncio
import os
import random
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI
from pydantic import BaseModel

NAME = os.getenv("WORKER_NAME", "worker")
MASTER_URL = os.getenv("MASTER_URL", "http://master:8000")
SELF_URL = os.getenv("WORKER_URL", f"http://{NAME}:8000")
FAIL_RATE = float(os.getenv("FAIL_RATE", "0.12"))

running: set[str] = set()
background: set[asyncio.Task] = set()


async def heartbeat_loop() -> None:
    async with httpx.AsyncClient(timeout=3) as c:
        while True:
            try:
                await c.post(f"{MASTER_URL}/internal/heartbeat",
                             json={"name": NAME, "url": SELF_URL})
            except httpx.HTTPError:
                pass  # el master encara no està llest: es torna a intentar
            await asyncio.sleep(3)


async def report(c: httpx.AsyncClient, task_id: str, state: str,
                 progress: int, message: str = "") -> bool:
    """Informa el master. Retorna False si el master ja no ens reconeix com a propietari."""
    try:
        r = await c.post(f"{MASTER_URL}/internal/tasks/{task_id}/state",
                         json={"worker": NAME, "state": state,
                               "progress": progress, "message": message})
        return r.status_code == 200
    except httpx.HTTPError:
        return False


async def run_task(task_id: str) -> None:
    running.add(task_id)
    try:
        async with httpx.AsyncClient(timeout=5) as c:
            await asyncio.sleep(1)
            if not await report(c, task_id, "RUNNING", 0):
                return
            steps = random.randint(4, 7)
            for i in range(1, steps + 1):                 # fase d'execució (0-80 %)
                await asyncio.sleep(random.uniform(1.0, 2.0))
                if not await report(c, task_id, "RUNNING", int(i / steps * 80)):
                    return
            if not await report(c, task_id, "VALIDATING", 80):
                return
            await asyncio.sleep(random.uniform(2, 4))     # fase de validació
            if random.random() < FAIL_RATE:
                await report(c, task_id, "FAILED", 80, "Validació incorrecta")
            else:
                await report(c, task_id, "COMPLETED", 100, "OK")
    finally:
        running.discard(task_id)


@asynccontextmanager
async def lifespan(app: FastAPI):
    hb = asyncio.create_task(heartbeat_loop())
    yield
    hb.cancel()


app = FastAPI(title=f"SSE Worker {NAME}", lifespan=lifespan)


class Job(BaseModel):
    task_id: str
    name: str


@app.post("/execute", status_code=202)
async def execute(job: Job):
    t = asyncio.create_task(run_task(job.task_id))
    background.add(t)
    t.add_done_callback(background.discard)
    return {"accepted": job.task_id, "worker": NAME}


@app.get("/health")
async def health():
    return {"worker": NAME, "running": len(running)}
