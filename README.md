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



## Variables útils (docker-compose.yml)

- `AUTO_TASKS`, `AUTO_INTERVAL`: generació automàtica de tasques.
- `WORKER_CAPACITY`: tasques simultànies per worker.
- `FAIL_RATE` (worker): probabilitat de fallada a la validació (per defecte 0.12).

## API

- `GET /events` SSE · `GET /api/state` · `POST /api/tasks {"count": 5}`
- Intern: `POST /internal/heartbeat`, `POST /internal/tasks/{id}/state`
