"""Gera o docker-compose.yml para N processos (padrão: 3).

Uso:  python scripts/gerar_compose.py 5   # P1..P5 + monitor
"""

import sys
from pathlib import Path

n = int(sys.argv[1]) if len(sys.argv) > 1 else 3
if n < 3:
    sys.exit("a especificação exige no mínimo 3 processos")

peers = ",".join(f"{i}=http://p{i}:8000" for i in range(1, n + 1))

out = [
    "# Gerado por scripts/gerar_compose.py — cada processo é um contêiner isolado.",
    "# A comunicação entre eles é exclusivamente HTTP pela rede 'sdnet'.",
    "",
    "x-process: &process",
    "  build: ./process",
    "  image: logical-clocks-process",
    "  networks: [sdnet]",
    "  restart: unless-stopped",
    "",
    "services:",
]
for i in range(1, n + 1):
    out += [
        f"  p{i}:",
        "    <<: *process",
        f"    container_name: p{i}",
        f"    hostname: p{i}",
        "    environment:",
        f"      PROCESS_ID: {i}",
        f"      N_PROCESSES: {n}",
        f'      PEERS: "{peers}"',
        "      MONITOR_URL: http://monitor:8080",
        '      AUTO: "true"',
        '      EVENT_INTERVAL_MIN: "1.0"',
        '      EVENT_INTERVAL_MAX: "3.0"',
        '      NET_DELAY_MIN: "0.2"',
        '      NET_DELAY_MAX: "2.5"',
        '      PROC_DELAY_MIN: "0.0"',
        '      PROC_DELAY_MAX: "0.8"',
        '      LOG_FORMAT: "${LOG_FORMAT:-text}"',
        "    ports:",
        f'      - "{9000 + i}:8000"',
        "",
    ]
out += [
    "  monitor:",
    "    build:",
    "      context: .  # raiz: a imagem inclui o código dos processos para a página /codigo",
    "      dockerfile: monitor/Dockerfile",
    "    image: logical-clocks-monitor",
    "    container_name: monitor",
    "    hostname: monitor",
    "    networks: [sdnet]",
    "    restart: unless-stopped",
    "    environment:",
    f'      PROCESSES: "{peers}"',
    "    ports:",
    '      - "8080:8080"',
    "",
    "networks:",
    "  sdnet:",
    "",
]

target = Path(__file__).resolve().parent.parent / "docker-compose.yml"
target.write_text("\n".join(out), encoding="utf-8")
print(f"{target} gerado com {n} processos")
