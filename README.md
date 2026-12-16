# Relógios Lógicos de Lamport e Vetoriais em Microsserviços

Sistema distribuído com **N ≥ 3 processos independentes** (P1, P2, P3, …), cada um em
seu próprio contêiner Docker, trocando mensagens **assíncronas por HTTP/REST**. Cada processo
mantém em memória um **relógio escalar de Lamport** (`Li`) e um **relógio vetorial** (`Vi[1..n]`),
registra os três tipos de evento (interno, envio, recebimento) e publica cada evento
para um **monitor** com painel web, que exibe a evolução dos relógios em tempo real e
**valida automaticamente** a causalidade capturada.

## Como executar

Pré-requisito: Docker com Docker Compose.

```bash
docker compose up -d --build      # sobe p1, p2, p3 e o monitor
```

| Serviço | Endereço no host |
|---|---|
| Painel web (monitor) | http://localhost:8080 |
| P1 / P2 / P3 (API) | http://localhost:9001 · 9002 · 9003 |

```bash
docker compose logs -f p1 p2 p3   # logs estruturados dos processos
docker compose restart p1 p2 p3   # recomeça a execução (relógios voltam a zero)
docker compose down               # encerra tudo
```

> As portas dos processos no host são 9001+ porque, no Windows, a porta 8002 costuma estar
> reservada pelo Hyper-V. Dentro da rede Docker todos escutam em 8000.

**Mais processos:** `python scripts/gerar_compose.py 5` regenera o `docker-compose.yml`
com P1..P5 (o código é genérico em `n`); depois `docker compose up -d --build`.

**Logs em JSON:** `LOG_FORMAT=json docker compose up -d` (uma linha JSON por evento).

**Antes de apresentar:** `python scripts/preparar_demo.py` sobe tudo, ensaia o cenário guiado
conferindo os vetores de a, b, c, d e a validação, e deixa a execução zerada em velocidade lenta
(`--abrir` também abre o painel e a página de código no navegador).

## Arquitetura

```
             ┌──────────── rede Docker "sdnet" (HTTP) ────────────┐
             │                                                     │
   ┌────────┐   POST /message   ┌────────┐   POST /message   ┌────────┐
   │   P1   │ ◀───────────────▶ │   P2   │ ◀───────────────▶ │   P3   │
   │ L1, V1 │ ◀───────────────────────────────────────────────▶ L3, V3 │
   └───┬────┘                   └───┬────┘                   └───┬────┘
       │ POST /api/events (apenas observação, em ordem)          │
       └──────────────────────────┬───────────────────────────────┘
                            ┌─────▼─────┐
                            │  monitor  │──▶ painel web :8080
                            └───────────┘
```

- **Sem memória compartilhada:** cada processo é um contêiner separado; os relógios existem
  apenas na memória do respectivo processo e só viajam dentro das mensagens.
- **O monitor é passivo:** os processos nunca leem nada dele. Ele só recebe cópias dos eventos
  e encaminha os comandos do painel para a API dos processos.
- **Assincronia:** `POST /message` responde `202 Accepted` imediatamente; o recebimento é
  processado depois, em outra tarefa.

### Estrutura

```
process/   clocks.py   regras de Lamport e vetorial (puro, testado)
           app.py      microsserviço do processo (FastAPI + httpx)
monitor/   app.py      coleta de eventos, API do painel, proxy de comandos
           causality.py validação independente da causalidade
           static/index.html  painel web
           static/codigo.html página com o código-fonte e as regras destacadas
tests/     test_clocks.py     testes unitários (regras e validador)
           test_backend.py    testes de API (geração, reset, cenário guiado)
scripts/   gerar_compose.py   gera o compose para N processos
           preparar_demo.py   prepara e ensaia a demo em um comando
apresentacao/  arquitetura.html, terminal.html e midia/ (capturas e vídeos dos slides)
ROTEIRO.md     roteiro da apresentação, com falas, tempos e plano B
```

## Eventos e relógios

| Evento | Lamport | Vetorial |
|---|---|---|
| Interno | `Li = Li + 1` | `Vi[i] = Vi[i] + 1` |
| Envio (unicast ou multicast) | `Li = Li + 1`; mensagem leva `Lm = Li` | `Vi[i] = Vi[i] + 1`; mensagem leva `Vm = Vi` |
| Recebimento | `Li = max(Li, Lm) + 1` | `Vi[k] = max(Vi[k], Vm[k])` ∀k; depois `Vi[i] = Vi[i] + 1` |

As regras estão em `process/clocks.py`. Cada atualização é feita sob um `asyncio.Lock`, então
o par (antes, depois) registrado é atômico mesmo com várias mensagens chegando ao mesmo tempo.
Um **multicast é um único evento de envio** com um único timestamp, entregue a cada
destinatário com atraso de rede independente.

### Geração de eventos e atrasos

Em modo automático, cada processo, a cada 1–3 s, escolhe aleatoriamente: evento interno (30%),
multicast para todos (20%) ou unicast para um par aleatório (50%). Para evidenciar concorrência:

- **atraso de rede** aleatório de 0,2–2,5 s antes de cada entrega (mensagens se cruzam e chegam fora de ordem);
- **atraso de processamento** de 0–0,8 s antes de tratar uma mensagem recebida.

Tudo é configurável por variáveis de ambiente no compose (`EVENT_INTERVAL_*`, `NET_DELAY_*`,
`PROC_DELAY_*`, `P_INTERNAL`, `P_MULTICAST`, `AUTO`).

### API de cada processo

| Método | Rota | Descrição |
|---|---|---|
| `GET` | `/state` | relógios atuais (`lamport`, `vector`), pares, modo automático |
| `GET` | `/events` | histórico completo de eventos do processo |
| `POST` | `/internal` | dispara evento interno — corpo opcional `{"description": "..."}` |
| `POST` | `/send` | envia mensagem — `{"to": [2,3], "content": "..."}`; `to` vazio = multicast |
| `POST` | `/auto` | liga/desliga o modo automático — `{"enabled": false}` |
| `POST` | `/config` | ajusta intervalos e atrasos em tempo de execução (parcial) |
| `POST` | `/reset` | zera relógios e histórico — `{"generation": n}` |
| `POST` | `/message` | (uso interno) recebe mensagem de outro processo; responde `202` |

`/send` aceita também `"delay"` (segundos) para fixar o atraso de rede, usado pelo cenário guiado.
Cada mensagem carrega a `generation` (geração) do remetente: após um reset, mensagens de uma
geração antiga ainda em trânsito são descartadas, então a nova execução começa limpa.

Exemplo de cenário manual (com o modo automático pausado no painel):

```bash
curl -X POST localhost:9001/send -H "content-type: application/json" -d '{"to":[2]}'
curl -X POST localhost:9003/internal
curl -X POST localhost:9002/send -H "content-type: application/json" -d '{"to":[]}'
```

## Observabilidade

### Logs no terminal

Cada evento gera uma linha com processo, nº do evento, tipo, mensagem, Lamport antes→depois e
vetor antes→depois:

```
[P1] #12   RECEBIMENTO msg=P3-m5 ← P3         L:  11 → 13   V: [11,4,3] → [12,8,11]  "mensagem 5 de P3"
[P1] #13   ENVIO       msg=P1-m7 → P2         L:  13 → 14   V: [12,8,11] → [13,8,11]  "mensagem 7 de P1"
[P1] #15   INTERNO                            L:  15 → 16   V: [14,8,11] → [15,8,11]  "processamento local #15"
```

### Painel web (http://localhost:8080)

- **Cartões dos processos:** `Li` e `Vi` atuais e botões para disparar evento interno,
  envio para cada par, multicast, e pausar/retomar.
- **Diagrama espaço-tempo:** uma linha por processo; o eixo horizontal é o valor de Lamport,
  então toda seta de mensagem aponta para a direita. Envio = círculo cheio, recebimento =
  círculo vazado, interno = cinza; setas tracejadas são mensagens ainda em trânsito; o vetor
  aparece junto de cada evento e o passar do mouse mostra todos os detalhes.
- **Análise de causalidade:** ao clicar num evento **A**, o diagrama destaca seu passado causal
  (`V < V(A)`, verde), seu futuro causal (`V(A) < V`, vermelho) e os eventos concorrentes
  (tracejado). Ao clicar num segundo evento **B**, o painel informa `A → B`, `B → A` ou `A ∥ B`
  com a comparação componente a componente dos vetores e o valor de Lamport.
- **Barra de demonstração:** **▶ Cenário guiado** (reinicia tudo e roda um cenário determinístico
  com os eventos rotulados **a, b, c, d**), botões **Mostrar a → b / a → d / a ∥ c**, seletor
  de velocidade (lenta, normal, rápida), **Reiniciar execução** e pausar/retomar todos.
- **Cálculo do evento:** ao selecionar um evento, mostra a regra aplicada com os números, por
  exemplo `L = max(0, 2) + 1 = 3` e `V = max([0,0,0],[2,0,0]) → V[2]+1 → [2,1,0]`.
- **Saída dos processos:** painel no estilo terminal, no mesmo formato dos logs.
- **Modo apresentação** (tecla **P**): fontes maiores e diagrama ampliado para projetor.
- **Atalhos de teclado:** **G** cenário guiado · **1** / **2** / **3** mostrar a → b / a → d / a ∥ c ·
  **R** reiniciar execução · **Esc** limpar seleção.
- **Código ↗** (`/codigo`, abas `?tab=1..4`): `clocks.py` e `app.py` reais, com os trechos das
  regras e do acoplamento às mensagens destacados e comentados.
- **Registro de eventos:** tabela filtrável com ID do evento, processo, tipo, mensagem
  (ID, origem/destinos), conteúdo, Lamport antes→depois e vetor antes→depois (componentes
  alterados em vermelho).

### API do monitor

| Método | Rota | Descrição |
|---|---|---|
| `GET` | `/api/events?since=n` | eventos coletados (com a época atual) |
| `GET` | `/api/validate` | validação completa da causalidade |
| `POST` | `/api/reset` | reinicia todos os processos numa nova geração |
| `POST` | `/api/speed` | `{"preset": "lenta" \| "normal" \| "rapida"}` |
| `POST` | `/api/scenario/demo` | roda o cenário guiado (a, b, c, d) |
| `GET` | `/api/annotations` | rótulos e pares do cenário guiado |
| `GET` | `/api/source/{clocks.py\|app.py}` | código-fonte exibido em `/codigo` |

O cenário guiado faz: P1 interno; **a** = P1 envia m1 → P2 (4 s na rede); **c** = P3 interno
enquanto m1 viaja; **b** = P2 recebe m1; P2 envia m2 → P3; **d** = P3 recebe m2. Resultado:
`a → b` (V [2,0,0] < [2,1,0]), `a → d` (transitivo, [2,2,2]) e `a ∥ c` (V [2,0,0] × [0,0,1]
incomparáveis, embora L(c) = 1 < L(a) = 2).

## Validação

`GET /api/validate` (exibido no painel a cada 5 s) reconstrói a relação *aconteceu-antes*
**sem usar os relógios**, só pela ordem local de cada processo e pelos pares envio/recebimento
(com fecho transitivo), e verifica sobre **todos os pares de eventos**:

1. **Regras de atualização:** refaz cada evento a partir do estado "antes" e do timestamp da
   mensagem e confere o estado "depois"; confere também que o "antes" de um evento é o
   "depois" do anterior.
2. **Condição forte do relógio vetorial:** `a → b ⇔ V(a) < V(b)`.
3. **Condição de relógio de Lamport:** `a → b ⇒ L(a) < L(b)`.
4. **Recíproca falsa para Lamport:** conta os pares concorrentes com `L(a) < L(b)` e lista
   exemplos clicáveis — mostra que Lamport não captura concorrência, enquanto o vetor captura.

Os conjuntos são representados como bitsets, então a verificação de dezenas de milhares de
pares leva milissegundos.

Testes unitários (sem dependências externas):

```bash
python -m unittest discover -s tests -v
```

Cobrem as regras dos dois relógios, a comparação de vetores, o validador numa execução
aleatória simulada (inclusive com eventos chegando embaralhados), o exemplo clássico de
livro-texto e a **detecção de implementações erradas** (Lamport sem `max`, vetor sem a
mesclagem componente a componente).

## Robustez

- Envios que falham são repetidos com *backoff* (até 10 tentativas).
- Cada processo envia seus eventos ao monitor por uma fila única, preservando a ordem local.
- Se o **monitor** reiniciar, ele recupera o histórico de cada processo (`GET /events`).
- Se um **processo** reiniciar (relógios voltam a zero), o monitor detecta o novo `run_id` e
  inicia uma nova época. O jeito recomendado de recomeçar é o botão **Reiniciar execução**
  (`POST /api/reset`), que zera todos juntos numa nova geração e descarta mensagens antigas.

## Apresentação

O roteiro com falas e tempos está em `ROTEIRO.md`. Os slides estão no Canva e as mídias de
reserva (capturas e vídeos) ficam em `apresentacao/midia/`.
