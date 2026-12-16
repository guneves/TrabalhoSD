"""Deixa o sistema pronto para a apresentação, em um comando.

    python scripts/preparar_demo.py            # sobe, ensaia o cenário, zera e deixa em velocidade lenta
    python scripts/preparar_demo.py --abrir    # idem, e abre o painel e a página de código no navegador
    python scripts/preparar_demo.py --sem-build

Passos:
  1. `docker compose up -d --build`;
  2. espera os três processos responderem pelo monitor;
  3. ensaia o cenário guiado e confere os vetores esperados de a, b, c, d e a validação;
  4. reinicia a execução, ajusta a velocidade para "lenta" e liga o modo automático,
     para o painel já mostrar tráfego quando for aberto.

Só usa a biblioteca padrão.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
import webbrowser
from pathlib import Path

MONITOR = "http://localhost:8080"
ROOT = Path(__file__).resolve().parent.parent

# Valores esperados do cenário guiado (ver monitor/app.py::run_scenario).
EXPECTED = {
    "a": (2, [2, 0, 0]),
    "b": (3, [2, 1, 0]),
    "c": (1, [0, 0, 1]),
    "d": (5, [2, 2, 2]),
}


def call(method: str, path: str, body: dict | None = None, timeout: float = 10.0):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(MONITOR + path, data=data, method=method,
                                 headers={"content-type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read() or b"null")


def step(msg: str) -> None:
    print(f"• {msg}", flush=True)


def fail(msg: str) -> None:
    print(f"✗ {msg}", file=sys.stderr, flush=True)
    sys.exit(1)


def wait_online(timeout: float = 120.0) -> list[dict]:
    deadline = time.time() + timeout
    last = "monitor sem resposta"
    while time.time() < deadline:
        try:
            procs = call("GET", "/api/processes")
            off = [p["name"] for p in procs if not p.get("online")]
            if procs and not off:
                return procs
            last = "fora do ar: " + ", ".join(off)
        except (urllib.error.URLError, OSError, ValueError) as exc:
            last = f"monitor sem resposta ({exc})"
        time.sleep(1.5)
    fail(f"os processos não ficaram prontos em {timeout:.0f}s — {last}")
    return []


def rehearse() -> None:
    call("POST", "/api/scenario/demo")
    deadline = time.time() + 60
    ann = {}
    while time.time() < deadline:
        ann = call("GET", "/api/annotations")
        if ann["status"] in ("done", "error"):
            break
        time.sleep(0.5)
    if ann.get("status") != "done":
        fail(f"cenário guiado não concluiu: {ann.get('step')}")

    events = {e["id"]: e for e in call("GET", "/api/events")["events"]}
    for label, (lam, vec) in EXPECTED.items():
        e = events.get(ann["labels"].get(label))
        if not e:
            fail(f"evento {label} não encontrado")
        got = (e["lamport_after"], e["vector_after"])
        if got != (lam, vec):
            fail(f"{label}: esperado L={lam} V={vec}, obtido L={got[0]} V={got[1]}")
        print(f"    {label} = {e['id']:<7} L={lam}  V={vec}")

    v = call("GET", "/api/validate", timeout=30)
    if not v.get("ok"):
        fail(f"validação falhou: {json.dumps(v)[:300]}")


def main() -> None:
    for stream in (sys.stdout, sys.stderr):  # acentos e símbolos também em consoles cp1252
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, ValueError):
            pass
    ap =argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--sem-build", action="store_true", help="não roda docker compose up")
    ap.add_argument("--abrir", action="store_true", help="abre o painel e o código no navegador")
    ap.add_argument("--velocidade", default="lenta", choices=["lenta", "normal", "rapida"])
    args = ap.parse_args()

    if not args.sem_build:
        step("subindo os contêineres (docker compose up -d --build)…")
        r = subprocess.run(["docker", "compose", "up", "-d", "--build"], cwd=ROOT)
        if r.returncode:
            fail("docker compose falhou — o Docker Desktop está aberto?")

    step("aguardando P1, P2 e P3…")
    procs = wait_online()
    print("    " + "  ".join(f"{p['name']} online" for p in procs))

    step("ensaiando o cenário guiado…")
    rehearse()
    print("    vetores conferem e a validação deu ok")

    step(f"reiniciando a execução e ajustando a velocidade para '{args.velocidade}'…")
    call("POST", "/api/reset")
    call("POST", "/api/speed", {"preset": args.velocidade})
    for p in procs:
        call("POST", f"/api/control/{p['process']}/auto", {"enabled": True})

    print("\n✓ pronto para apresentar")
    print(f"  painel:  {MONITOR}            (tecla P = modo apresentação)")
    print(f"  código:  {MONITOR}/codigo?tab=1   (← → trocam a aba)")
    print("  logs:    docker compose logs -f --tail 5 p1 p2 p3")
    print("  atalhos no painel: G cenário guiado · 1 a→b · 2 a→d · 3 a∥c · R reiniciar · Esc limpar")
    if args.abrir:
        webbrowser.open(f"{MONITOR}/codigo?tab=1")
        webbrowser.open(MONITOR)


if __name__ == "__main__":
    main()
