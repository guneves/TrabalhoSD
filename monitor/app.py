"""Monitor: observador passivo que consolida os eventos de todos os processos.

* Recebe de cada processo, via HTTP, o registro de cada evento (POST /api/events).
* Serve o painel web (/) com diagrama espaço-tempo, tabela de eventos e análise
  de causalidade.
* Encaminha comandos do painel para os processos (disparar evento interno, envio,
  pausar/retomar o modo automático, velocidade, reinício da execução).
* Conduz o cenário guiado da demonstração (casos a → b e a ∥ c) e serve o
  código-fonte dos processos para a página /codigo.

O monitor não participa do algoritmo: os processos nunca leem nada dele, e os
relógios só existem na memória de cada processo.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
from pathlib import Path
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, PlainTextResponse
from pydantic import BaseModel

from causality import validate


def _parse_peers(spec: str) -> dict[int, str]:
    peers: dict[int, str] = {}
    for item in filter(None, (s.strip() for s in spec.split(","))):
        pid, url = item.split("=", 1)
        peers[int(pid)] = url.rstrip("/")
    return peers


PROCESSES = _parse_peers(os.environ.get("PROCESSES", ""))
STATIC = Path(__file__).parent / "static"
# código dos processos copiado para a imagem (ou lido do repositório, em desenvolvimento)
SOURCE_DIRS = [Path(__file__).parent / "source", Path(__file__).parent.parent / "process"]
SOURCE_FILES = ("clocks.py", "app.py")

SPEED_PRESETS = {
    "lenta": {"interval_min": 3.0, "interval_max": 6.0, "net_delay_min": 1.5, "net_delay_max": 4.0,
              "proc_delay_min": 0.2, "proc_delay_max": 1.0},
    "normal": {"interval_min": 1.0, "interval_max": 3.0, "net_delay_min": 0.2, "net_delay_max": 2.5,
               "proc_delay_min": 0.0, "proc_delay_max": 0.8},
    "rapida": {"interval_min": 0.4, "interval_max": 1.2, "net_delay_min": 0.1, "net_delay_max": 1.0,
               "proc_delay_min": 0.0, "proc_delay_max": 0.3},
}

events: list[dict[str, Any]] = []  # na ordem de chegada ao monitor
seen: set[str] = set()
runs: dict[int, str] = {}  # run_id atual de cada processo
epoch = 1  # muda quando algum processo reinicia (relógios voltam a zero)
# geração vigente após um "Reiniciar execução" (None até o primeiro reinício pelo painel)
current_generation: int | None = None
stale_runs: set[str] = set()  # execuções anteriores a um reinício: eventos atrasados são ignorados
speed_preset = "normal"
lock = asyncio.Lock()
reset_lock = asyncio.Lock()
client: httpx.AsyncClient

annotations: dict[str, Any] = {"status": "idle", "step": "", "labels": {}}
scenario_task: asyncio.Task | None = None


@contextlib.asynccontextmanager
async def lifespan(_: FastAPI):
    global client
    client = httpx.AsyncClient(timeout=5)
    # se o monitor (re)iniciar com o sistema já em execução, recupera o histórico
    startup = [asyncio.create_task(backfill(pid, retries=20)) for pid in PROCESSES]
    yield
    for t in startup:
        t.cancel()
    if scenario_task:
        scenario_task.cancel()
    await client.aclose()


app = FastAPI(title="Monitor de relógios lógicos", lifespan=lifespan)


@app.get("/")
async def index():
    return FileResponse(STATIC / "index.html")


def _store(event: dict[str, Any]) -> bool:
    """Armazena um evento (chamado com o lock). Retorna False se já existia."""
    global epoch, current_generation
    pid, run = event.get("process"), event.get("run_id")
    if run in stale_runs:
        return False  # evento atrasado de uma execução já reiniciada
    gen = event.get("generation")
    if current_generation is not None and gen is not None and gen != current_generation:
        if not (gen == 0 and event.get("seq") == 1 and run not in runs.values()):
            return False  # evento de outra geração (anterior a um reinício)
        # contêiner reiniciado do zero depois de um "Reiniciar execução": volta ao modo inicial
        current_generation = None
    if pid in runs and runs[pid] != run:
        # o processo reiniciou: os relógios recomeçaram do zero, então os
        # eventos anteriores não são comparáveis com os novos
        print(f"[monitor] P{pid} reiniciou (execução {run}); iniciando época {epoch + 1}", flush=True)
        stale_runs.add(runs[pid])
        events.clear()
        seen.clear()
        runs.clear()
        epoch += 1
        _clear_annotations()
    runs[pid] = run
    if event.get("id") in seen:
        return False
    seen.add(event["id"])
    events.append(event)
    return True


async def backfill(pid: int, retries: int = 1) -> None:
    """Copia o histórico completo de eventos mantido pelo próprio processo."""
    for attempt in range(retries):
        try:
            r = await client.get(f"{PROCESSES[pid]}/events")
            r.raise_for_status()
            history = r.json()
            break
        except httpx.HTTPError:
            await asyncio.sleep(1.5)
    else:
        return
    async with lock:
        if history and runs.get(pid) not in (None, history[0].get("run_id")):
            return  # histórico de uma execução já superada
        added = sum(_store(e) for e in history)
    if added:
        print(f"[monitor] {added} evento(s) de P{pid} recuperados do histórico do processo", flush=True)


@app.post("/api/events")
async def add_event(event: dict[str, Any]):
    async with lock:
        first_sight = event.get("process") not in runs
        stored = _store(event)
    if first_sight and event.get("seq", 1) > 1 and event.get("process") in PROCESSES:
        # chegou no meio da execução: busca os eventos anteriores deste processo
        asyncio.create_task(backfill(event["process"]))
    return {"stored": stored}


@app.get("/api/events")
async def list_events(since: int = 0):
    """Eventos a partir do índice `since` (ordem de chegada ao monitor)."""
    return {"epoch": epoch, "total": len(events), "events": events[since:]}


@app.get("/api/processes")
async def processes():
    """Estado atual de cada processo, consultado diretamente nele."""

    async def one(pid: int, url: str):
        try:
            r = await client.get(f"{url}/state")
            r.raise_for_status()
            return {**r.json(), "online": True}
        except httpx.HTTPError:
            return {"process": pid, "name": f"P{pid}", "online": False}

    return await asyncio.gather(*(one(p, u) for p, u in sorted(PROCESSES.items())))


@app.get("/api/validate")
async def run_validation():
    snapshot = list(events)
    return await asyncio.to_thread(validate, snapshot)


@app.post("/api/control/{pid}/{action}")
async def control(pid: int, action: str, request: Request):
    """Encaminha um comando do painel para o processo `pid`."""
    if pid not in PROCESSES or action not in ("internal", "send", "auto", "config"):
        raise HTTPException(404, "processo ou ação desconhecidos")
    body = await request.body()
    try:
        r = await client.post(f"{PROCESSES[pid]}/{action}", content=body or b"{}",
                              headers={"content-type": "application/json"})
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"P{pid} indisponível: {exc!r}")
    if r.status_code >= 400:
        raise HTTPException(r.status_code, r.text)
    return r.json()


# --------------------------------------------------------------------------- comandos globais


async def _post(pid: int, path: str, body: dict[str, Any]) -> dict[str, Any]:
    r = await client.post(f"{PROCESSES[pid]}{path}", json=body)
    r.raise_for_status()
    return r.json()


async def _post_all(path: str, body: dict[str, Any]) -> list[Any]:
    return await asyncio.gather(*(_post(p, path, body) for p in sorted(PROCESSES)),
                                return_exceptions=True)


def _clear_annotations() -> None:
    annotations.update(status="idle", step="", labels={})


async def do_reset() -> int:
    """Pausa todos, inicia nova geração e zera relógios e histórico de todos os processos."""
    global epoch, current_generation
    async with reset_lock:
        await _post_all("/auto", {"enabled": False})
        await asyncio.sleep(0.3)
        # a nova geração precisa ser maior que qualquer uma já usada pelos processos
        # (o monitor pode ter reiniciado sem que os processos reiniciassem)
        gens = []
        for st in await asyncio.gather(*(client.get(f"{u}/state") for u in PROCESSES.values()),
                                       return_exceptions=True):
            if isinstance(st, httpx.Response) and st.is_success:
                gens.append(st.json().get("generation", 0))
        async with lock:
            new_gen = max([epoch, *gens]) + 1
            stale_runs.update(runs.values())
            events.clear()
            seen.clear()
            runs.clear()
            epoch = new_gen
            current_generation = new_gen
            _clear_annotations()
        results = await _post_all("/reset", {"generation": new_gen})
        for pid, res in zip(sorted(PROCESSES), results):
            if isinstance(res, Exception):
                print(f"[monitor] falha ao reiniciar P{pid}: {res!r}", flush=True)
        await _post_all("/config", SPEED_PRESETS[speed_preset])
        print(f"[monitor] execução reiniciada: geração/época {new_gen}", flush=True)
        return new_gen


@app.post("/api/reset")
async def api_reset():
    if scenario_task and not scenario_task.done():
        scenario_task.cancel()
    return {"epoch": await do_reset()}


class SpeedRequest(BaseModel):
    preset: str


@app.get("/api/speed")
async def get_speed():
    return {"preset": speed_preset, "presets": SPEED_PRESETS}


@app.post("/api/speed")
async def set_speed(req: SpeedRequest):
    global speed_preset
    if req.preset not in SPEED_PRESETS:
        raise HTTPException(400, f"preset deve ser um de {list(SPEED_PRESETS)}")
    speed_preset = req.preset
    await _post_all("/config", SPEED_PRESETS[speed_preset])
    return {"preset": speed_preset}


# --------------------------------------------------------------------------- cenário guiado

SCENARIO_PAUSE = 1.2   # pausa entre passos, para a plateia acompanhar
SCENARIO_DELAY = 4.0   # atraso de rede fixo das mensagens do cenário
SCENARIO_TIMEOUT = 30.0


def _step(text: str) -> None:
    annotations["step"] = text
    print(f"[monitor] cenário: {text}", flush=True)


async def _wait_receive(pid: int, msg_id: str) -> dict[str, Any]:
    deadline = asyncio.get_running_loop().time() + SCENARIO_TIMEOUT
    while asyncio.get_running_loop().time() < deadline:
        for e in reversed(events):
            if e["type"] == "receive" and e["process"] == pid and e["msg_id"] == msg_id:
                return e
        await asyncio.sleep(0.2)
    raise TimeoutError(f"P{pid} não recebeu {msg_id} em {SCENARIO_TIMEOUT:.0f}s")


async def run_scenario() -> None:
    try:
        await do_reset()
        annotations.update(status="running", labels={})
        labels = annotations["labels"]
        _step("execução reiniciada: relógios zerados e modo automático pausado")
        await asyncio.sleep(SCENARIO_PAUSE)

        _step("1. P1 executa um evento interno")
        await _post(1, "/internal", {"description": "evento interno inicial"})
        await asyncio.sleep(SCENARIO_PAUSE)

        _step("2. P1 envia m1 para P2 (evento a) — a mensagem leva L e V de P1")
        a = await _post(1, "/send", {"to": [2], "content": "m1: P1 → P2", "delay": SCENARIO_DELAY})
        labels["a"] = a["id"]
        await asyncio.sleep(SCENARIO_PAUSE)

        _step("3. P3 executa um evento interno (c) sem saber de m1")
        c = await _post(3, "/internal", {"description": "processamento local em P3"})
        labels["c"] = c["id"]

        _step(f"4. m1 em trânsito… aguardando P2 receber {a['msg_id']} (evento b)")
        b = await _wait_receive(2, a["msg_id"])
        labels["b"] = b["id"]
        await asyncio.sleep(SCENARIO_PAUSE)

        _step("5. P2 envia m2 para P3 — leva adiante o conhecimento de a")
        m2 = await _post(2, "/send", {"to": [3], "content": "m2: P2 → P3", "delay": SCENARIO_DELAY})

        _step(f"6. m2 em trânsito… aguardando P3 receber {m2['msg_id']} (evento d)")
        d = await _wait_receive(3, m2["msg_id"])
        labels["d"] = d["id"]

        _step("concluído: compare a → b, a → d (transitivo) e a ∥ c")
        annotations["status"] = "done"
    except asyncio.CancelledError:
        annotations.update(status="idle", step="cenário interrompido")
        raise
    except Exception as exc:  # noqa: BLE001 - qualquer falha vira status de erro no painel
        annotations["status"] = "error"
        _step(f"erro: {exc}")


@app.post("/api/scenario/{name}")
async def start_scenario(name: str):
    global scenario_task
    if name != "demo":
        raise HTTPException(404, "cenário desconhecido (disponível: demo)")
    if scenario_task and not scenario_task.done():
        raise HTTPException(409, "cenário já em execução")
    annotations.update(status="running", step="iniciando…", labels={})
    scenario_task = asyncio.create_task(run_scenario())
    return {"started": True}


def _fmt(v: list[int]) -> str:
    return "[" + ",".join(map(str, v)) + "]"


def _explain(kind: str, x: dict[str, Any], y: dict[str, Any], nx: str, ny: str) -> str:
    vx, vy = x["vector_after"], y["vector_after"]
    lx, ly = x["lamport_after"], y["lamport_after"]
    head = f"V({nx})={_fmt(vx)}, V({ny})={_fmt(vy)}"
    if kind == "causal":
        strict = [f"P{k + 1}" for k in range(len(vx)) if vx[k] < vy[k]]
        return (f"{head}: V({nx}) ≤ V({ny}) em todas as posições e < em {', '.join(strict)} "
                f"→ V({nx}) < V({ny}), logo {nx} → {ny}. Lamport confirma: L({nx})={lx} < L({ny})={ly}.")
    gt = next(k for k in range(len(vx)) if vx[k] > vy[k])
    lt = next(k for k in range(len(vx)) if vx[k] < vy[k])
    lam = (f"Lamport dá L({ny})={ly} < L({nx})={lx}, mas isso NÃO indica causalidade."
           if ly < lx else f"Lamport: L({nx})={lx}, L({ny})={ly} — não indica causalidade.")
    return (f"{head}: V({nx})[{gt + 1}]={vx[gt]} > V({ny})[{gt + 1}]={vy[gt]} e "
            f"V({nx})[{lt + 1}]={vx[lt]} < V({ny})[{lt + 1}]={vy[lt]} → vetores incomparáveis, "
            f"logo {nx} ∥ {ny}. {lam}")


@app.get("/api/annotations")
async def get_annotations():
    labels = dict(annotations["labels"])
    by_id = {e["id"]: e for e in events}
    pairs = []
    for kind, x, y, label in (("causal", "a", "b", "a → b"), ("causal", "a", "d", "a → d"),
                              ("concorrente", "a", "c", "a ∥ c")):
        ex, ey = by_id.get(labels.get(x)), by_id.get(labels.get(y))
        if ex and ey:
            pairs.append({"kind": kind, "a": ex["id"], "b": ey["id"], "label": label,
                          "text": _explain(kind, ex, ey, x, y)})
    return {"epoch": epoch, "status": annotations["status"], "step": annotations["step"],
            "labels": labels, "pairs": pairs}


# --------------------------------------------------------------------------- código-fonte


@app.get("/api/source/{name}", response_class=PlainTextResponse)
async def source(name: str):
    if name not in SOURCE_FILES:
        raise HTTPException(404, f"arquivo deve ser um de {SOURCE_FILES}")
    for d in SOURCE_DIRS:
        if (d / name).is_file():
            return PlainTextResponse((d / name).read_text(encoding="utf-8"))
    raise HTTPException(404, "código-fonte não encontrado na imagem")


@app.get("/codigo")
async def codigo():
    page = STATIC / "codigo.html"
    if not page.is_file():
        raise HTTPException(404, "página de código ainda não disponível")
    return FileResponse(page)
