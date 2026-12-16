"""Microsserviço de um processo Pi do sistema distribuído.

Cada instância roda em seu próprio contêiner, mantém em memória um relógio de Lamport
e um relógio vetorial e se comunica com os demais processos apenas por HTTP
(não há memória compartilhada). Os eventos são:

  * internal  – processamento local, sem comunicação;
  * send      – envio de mensagem (unicast ou multicast; um único evento de envio
                para todos os destinatários do multicast);
  * receive   – processamento de uma mensagem recebida de outro processo.

Atrasos aleatórios de rede (antes da entrega) e de processamento (antes do
recebimento ser processado) tornam visíveis eventos concorrentes e mensagens que
chegam fora de ordem.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import random
import sys
import time
import uuid
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from clocks import LamportClock, VectorClock

# --------------------------------------------------------------------------- config


def _env_float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _parse_peers(spec: str) -> dict[int, str]:
    """'1=http://p1:8000,2=http://p2:8000' -> {1: 'http://p1:8000', 2: ...}"""
    peers: dict[int, str] = {}
    for item in filter(None, (s.strip() for s in spec.split(","))):
        pid, url = item.split("=", 1)
        peers[int(pid)] = url.rstrip("/")
    return peers


PID = int(os.environ.get("PROCESS_ID", "1"))  # 1..n
N = int(os.environ.get("N_PROCESSES", "3"))
PEERS = {p: u for p, u in _parse_peers(os.environ.get("PEERS", "")).items() if p != PID}
MONITOR_URL = os.environ.get("MONITOR_URL", "").rstrip("/")
AUTO = os.environ.get("AUTO", "true").lower() in ("1", "true", "yes", "on")
LOG_FORMAT = os.environ.get("LOG_FORMAT", "text")  # text | json

# Tempos (s), ajustáveis em execução por POST /config:
#   interval_*   intervalo entre ações automáticas
#   net_delay_*  atraso de rede simulado antes de entregar cada mensagem
#   proc_delay_* atraso de processamento antes de tratar uma mensagem recebida
DEFAULT_CONFIG = {
    "interval_min": _env_float("EVENT_INTERVAL_MIN", 1.0),
    "interval_max": _env_float("EVENT_INTERVAL_MAX", 3.0),
    "net_delay_min": _env_float("NET_DELAY_MIN", 0.2),
    "net_delay_max": _env_float("NET_DELAY_MAX", 2.5),
    "proc_delay_min": _env_float("PROC_DELAY_MIN", 0.0),
    "proc_delay_max": _env_float("PROC_DELAY_MAX", 0.8),
}
# probabilidades das ações automáticas
P_INTERNAL = _env_float("P_INTERNAL", 0.30)
P_MULTICAST = _env_float("P_MULTICAST", 0.20)  # o restante é unicast

if not 1 <= PID <= N:
    sys.exit(f"PROCESS_ID={PID} inválido para N_PROCESSES={N}")

NAME = f"P{PID}"
RUN_ID = uuid.uuid4().hex[:8]  # identifica esta execução (muda a cada /reset)
TYPE_LABEL = {"internal": "INTERNO", "send": "ENVIO", "receive": "RECEBIMENTO"}

# --------------------------------------------------------------------------- estado


class Node:
    def __init__(self) -> None:
        self.lock = asyncio.Lock()  # torna cada atualização de relógio atômica
        self.lamport = LamportClock()
        self.vector = VectorClock(N, PID - 1)
        self.events: list[dict[str, Any]] = []
        self.msg_seq = 0
        self.auto = AUTO
        # geração da execução: mensagens de outra geração (anteriores a um /reset) são descartadas
        self.generation = 0
        self.config = dict(DEFAULT_CONFIG)
        self.report_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.client: httpx.AsyncClient | None = None
        self.tasks: set[asyncio.Task] = set()

    # -- utilidades -----------------------------------------------------------

    def _uniform(self, key: str) -> float:
        lo, hi = self.config[f"{key}_min"], self.config[f"{key}_max"]
        return random.uniform(min(lo, hi), max(lo, hi))

    def spawn(self, coro) -> None:
        task = asyncio.create_task(coro)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    def _record(self, etype: str, l_before: int, l_after: int,
                v_before: list[int], v_after: list[int], **extra: Any) -> dict[str, Any]:
        """Registra um evento (chamado sempre com o lock adquirido)."""
        seq = len(self.events) + 1
        event = {
            "id": f"{NAME}.e{seq}",
            "process": PID,
            "seq": seq,
            "type": etype,
            "msg_id": extra.pop("msg_id", None),
            "content": extra.pop("content", ""),
            "lamport_before": l_before,
            "lamport_after": l_after,
            "vector_before": v_before,
            "vector_after": v_after,
            "wall_time": time.time(),
            "run_id": RUN_ID,
            "generation": self.generation,
            **extra,
        }
        self.events.append(event)
        self.report_queue.put_nowait(event)
        log_event(event)
        return event

    # -- os três tipos de evento ----------------------------------------------

    async def internal(self, description: str | None = None) -> dict[str, Any]:
        async with self.lock:
            lb, la = self.lamport.tick()
            vb, va = self.vector.tick()
            event = self._record("internal", lb, la, vb, va,
                                 content=description or f"processamento local #{len(self.events) + 1}")
        # simula o trabalho local fora da seção crítica
        await asyncio.sleep(random.uniform(0.05, 0.3))
        return event

    async def send(self, targets: list[int], content: str | None = None,
                   delay: float | None = None) -> dict[str, Any]:
        targets = sorted(set(targets))
        unknown = [t for t in targets if t not in PEERS]
        if not targets or unknown:
            raise ValueError(f"destinatários inválidos: {unknown or targets}")
        async with self.lock:
            lb, la = self.lamport.tick()
            vb, va = self.vector.tick()
            self.msg_seq += 1
            msg_id = f"{NAME}-m{self.msg_seq}"
            content = content or f"mensagem {self.msg_seq} de {NAME}"
            event = self._record("send", lb, la, vb, va, msg_id=msg_id, content=content,
                                 to=targets, multicast=len(targets) > 1)
            # o timestamp viaja acoplado à mensagem: L_m = L_i e V_m = V_i após o incremento
            message = {"msg_id": msg_id, "sender": PID, "to": targets, "content": content,
                       "lamport": la, "vector": va, "generation": self.generation}
        # cada destinatário recebe a mesma mensagem, com atraso de rede independente
        # (ou fixo, quando `delay` é informado — usado no cenário guiado)
        for t in targets:
            self.spawn(self._deliver(t, message, delay))
        return event

    async def receive(self, message: dict[str, Any]) -> dict[str, Any] | None:
        # atraso de processamento: mensagens podem ser tratadas fora da ordem de envio
        await asyncio.sleep(self._uniform("proc_delay"))
        async with self.lock:
            if message.get("generation", 0) != self.generation:
                log_info(f"mensagem {message['msg_id']} descartada (geração antiga)")
                return None
            lb, la = self.lamport.receive(message["lamport"])
            vb, va = self.vector.receive(message["vector"])
            return self._record("receive", lb, la, vb, va,
                                msg_id=message["msg_id"], content=message["content"],
                                sender=message["sender"],
                                msg_lamport=message["lamport"], msg_vector=message["vector"])

    # -- rede -------------------------------------------------------------------

    async def _deliver(self, target: int, message: dict[str, Any],
                       delay: float | None = None) -> None:
        await asyncio.sleep(delay if delay is not None else self._uniform("net_delay"))
        url = f"{PEERS[target]}/message"
        for attempt in range(1, 11):
            if self.generation != message["generation"]:
                log_info(f"entrega de {message['msg_id']} a P{target} cancelada (execução reiniciada)")
                return
            try:
                r = await self.client.post(url, json=message, timeout=5)
                r.raise_for_status()
                return
            except httpx.HTTPError as exc:
                log_info(f"falha ao entregar {message['msg_id']} a P{target} "
                         f"(tentativa {attempt}): {exc!r}")
                await asyncio.sleep(min(2 ** attempt * 0.25, 5))
        log_info(f"mensagem {message['msg_id']} para P{target} PERDIDA após 10 tentativas")

    async def reporter(self) -> None:
        """Envia os eventos ao monitor em ordem (uma única fila por processo).

        O monitor é apenas um observador: os processos nunca leem estado dele.
        """
        while True:
            event = await self.report_queue.get()
            if not MONITOR_URL:
                continue
            delay = 0.5
            while True:
                try:
                    r = await self.client.post(f"{MONITOR_URL}/api/events", json=event, timeout=5)
                    r.raise_for_status()
                    break
                except httpx.HTTPError:
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, 5)

    async def auto_loop(self) -> None:
        await asyncio.sleep(2.0)  # dá tempo para os demais contêineres subirem
        while True:
            await asyncio.sleep(self._uniform("interval"))
            if not self.auto or not PEERS:
                continue
            r = random.random()
            try:
                if r < P_INTERNAL:
                    await self.internal()
                elif r < P_INTERNAL + P_MULTICAST:
                    await self.send(list(PEERS))
                else:
                    await self.send([random.choice(list(PEERS))])
            except Exception as exc:  # nunca derruba o laço automático
                log_info(f"erro na ação automática: {exc!r}")

    async def reset(self, generation: int) -> None:
        """Recomeça a execução: relógios e histórico voltam a zero em nova geração."""
        global RUN_ID
        async with self.lock:
            self.auto = False
            self.lamport = LamportClock()
            self.vector = VectorClock(N, PID - 1)
            self.events = []
            self.msg_seq = 0
            self.generation = generation
            RUN_ID = uuid.uuid4().hex[:8]
            # eventos da geração anterior ainda não reportados não interessam mais
            while not self.report_queue.empty():
                self.report_queue.get_nowait()
        log_info(f"REINICIADO (geração {generation})")


# --------------------------------------------------------------------------- logs


def fmt_vec(v: list[int] | None) -> str:
    return "[" + ",".join(str(x) for x in v) + "]" if v is not None else "-"


def log_event(e: dict[str, Any]) -> None:
    if LOG_FORMAT == "json":
        print(json.dumps(e, ensure_ascii=False), flush=True)
        return
    if e["type"] == "send":
        peer = "→ " + ",".join(f"P{t}" for t in e["to"])
    elif e["type"] == "receive":
        peer = f"← P{e['sender']}"
    else:
        peer = ""
    msg = f"msg={e['msg_id']} {peer}" if e["msg_id"] else ""
    print(f"[{NAME}] #{e['seq']:<4} {TYPE_LABEL[e['type']]:<11} {msg:<22} "
          f"L: {e['lamport_before']:>3} → {e['lamport_after']:<3}  "
          f"V: {fmt_vec(e['vector_before'])} → {fmt_vec(e['vector_after'])}  "
          f"\"{e['content']}\"", flush=True)


def log_info(text: str) -> None:
    if LOG_FORMAT == "json":
        print(json.dumps({"process": PID, "info": text}, ensure_ascii=False), flush=True)
    else:
        print(f"[{NAME}] {text}", flush=True)


# --------------------------------------------------------------------------- API

node = Node()


@contextlib.asynccontextmanager
async def lifespan(_: FastAPI):
    node.client = httpx.AsyncClient()
    node.spawn(node.reporter())
    node.spawn(node.auto_loop())
    log_info(f"iniciado: n={N}, pares={sorted(PEERS)}, auto={node.auto}")
    yield
    for t in list(node.tasks):
        t.cancel()
    await node.client.aclose()


app = FastAPI(title=f"Processo {NAME}", lifespan=lifespan)


class Message(BaseModel):
    msg_id: str
    sender: int
    to: list[int] = []
    content: str = ""
    lamport: int
    vector: list[int]
    generation: int = 0


class SendRequest(BaseModel):
    to: list[int] = Field(default_factory=list, description="vazio = multicast para todos")
    content: str | None = None
    delay: float | None = Field(default=None, ge=0, le=60,
                                description="atraso de rede fixo (s) para todos os destinatários")


class ResetRequest(BaseModel):
    generation: int


class ConfigRequest(BaseModel):
    interval_min: float | None = Field(default=None, ge=0)
    interval_max: float | None = Field(default=None, ge=0)
    net_delay_min: float | None = Field(default=None, ge=0)
    net_delay_max: float | None = Field(default=None, ge=0)
    proc_delay_min: float | None = Field(default=None, ge=0)
    proc_delay_max: float | None = Field(default=None, ge=0)


class InternalRequest(BaseModel):
    description: str | None = None


class AutoRequest(BaseModel):
    enabled: bool


@app.get("/health")
async def health():
    return {"ok": True, "process": PID}


@app.get("/state")
async def state():
    return {"process": PID, "name": NAME, "run_id": RUN_ID, "generation": node.generation,
            "n": N, "peers": sorted(PEERS), "auto": node.auto,
            "lamport": node.lamport.value, "vector": list(node.vector.v),
            "events": len(node.events), "config": node.config}


@app.get("/events")
async def events():
    return node.events


@app.post("/message", status_code=202)
async def message(msg: Message):
    """Ponto de entrada de mensagens vindas de outros processos (assíncrono)."""
    if msg.sender == PID or not 1 <= msg.sender <= N:
        raise HTTPException(400, "remetente inválido")
    if len(msg.vector) != N:
        raise HTTPException(400, f"vetor deve ter {N} posições")
    if msg.generation != node.generation:
        log_info(f"mensagem {msg.msg_id} descartada (geração antiga)")
        return {"discarded": True}
    node.spawn(node.receive(msg.model_dump()))
    return {"accepted": msg.msg_id}


@app.post("/internal")
async def trigger_internal(req: InternalRequest | None = None):
    return await node.internal(req.description if req else None)


@app.post("/send")
async def trigger_send(req: SendRequest):
    try:
        return await node.send(req.to or list(PEERS), req.content, req.delay)
    except ValueError as exc:
        raise HTTPException(400, str(exc))


@app.post("/auto")
async def set_auto(req: AutoRequest):
    node.auto = req.enabled
    log_info(f"modo automático {'ATIVADO' if node.auto else 'PAUSADO'}")
    return {"process": PID, "auto": node.auto}


@app.post("/reset")
async def reset(req: ResetRequest):
    await node.reset(req.generation)
    return await state()


@app.post("/config")
async def set_config(req: ConfigRequest):
    changes = req.model_dump(exclude_none=True)
    node.config.update(changes)
    if changes:
        log_info("configuração de tempos: " + ", ".join(f"{k}={v:g}" for k, v in node.config.items()))
    return node.config
