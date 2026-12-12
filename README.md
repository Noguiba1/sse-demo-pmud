# Demo SSE + FastAPI: cicle de vida de tasques (1 master + 2 workers)

Tres contenidors Docker:

| Servei  | Rol | Què fa |
|---------|-----|--------|
| master  | coordinador | Crea tasques, les reparteix entre workers, emet l'estat per **SSE** (`/events`) i serveix el dashboard |
| worker1 | slave | Executa tasques i informa del progrés al master |
| worker2 | slave | Igual que worker1 |

El master utilitza el suport **natiu de FastAPI per a SSE** (`fastapi.sse.EventSourceResponse` + `ServerSentEvent`), per això cal una versió recent de FastAPI (el `requirements.txt` instal·la l'última).

Cicle de vida: `PENDING → ASSIGNED → RUNNING → VALIDATING → COMPLETED` (o `FAILED`, amb un reintent).

## Executar

```bash
docker compose up --build
```
Obre http://localhost:8000

## Què mostrar a la demo

1. **Streaming SSE al terminal**: `curl -N -i http://localhost:8000/events` (amb `-i` es veuen les capçaleres de resposta)
   Es veuen els blocs `id:` / `event:` / `data:`, el `retry: 3000` inicial i els comentaris `: ping` (heartbeat, cada 15 s).
2. **Reconnexió amb Last-Event-ID**: al dashboard, "Tancar connexió SSE", espera uns segons i prem "Reconnectar". El client demana `?last_id=N` i el servidor reenvia només els events perduts.
   Amb curl: `curl -N -H "Last-Event-ID: 20" http://localhost:8000/events`
3. **Tolerància a fallades**: `docker stop sse-worker2`. Als 10 s passa a *fora de línia* i les seves tasques tornen a *Pendents* i les agafa worker1. `docker start sse-worker2` el recupera.
4. **Concurrència asíncrona**: cada worker executa 2 tasques alhora en un sol fil (`asyncio`); el master atén tots els subscriptors SSE amb un sol procés.
5. **Limitacions**: obre més de 6 pestanyes a HTTP/1.1 (límit de connexions per domini del navegador); posa un Nginx davant sense `proxy_buffering off` i comprova que els events arriben a ràfegues.

## Variables útils (docker-compose.yml)

- `AUTO_TASKS`, `AUTO_INTERVAL`: generació automàtica de tasques.
- `WORKER_CAPACITY`: tasques simultànies per worker.
- `FAIL_RATE` (worker): probabilitat de fallada a la validació (per defecte 0.12).

## API

- `GET /events` SSE · `GET /api/state` · `POST /api/tasks {"count": 5}`
- Intern: `POST /internal/heartbeat`, `POST /internal/tasks/{id}/state`
