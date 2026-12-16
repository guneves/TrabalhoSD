"""Validação da causalidade capturada pelos relógios.

A relação "aconteceu-antes" (->) é reconstruída de forma INDEPENDENTE dos relógios,
diretamente da definição de Lamport:
  1. a e b no mesmo processo e a ocorre antes de b  =>  a -> b
  2. a é o envio de m e b é o recebimento de m      =>  a -> b
  3. fecho transitivo.

Em seguida verificamos, para todos os pares de eventos:
  * Condição forte dos relógios vetoriais:  a -> b  <=>  V(a) < V(b)
  * Condição de relógio de Lamport:         a -> b   =>  L(a) < L(b)
  * Que a recíproca de Lamport NÃO vale: contamos pares concorrentes com L(a) < L(b).
E, para cada evento, refazemos as regras de atualização a partir do estado "antes"
e do timestamp da mensagem, conferindo o estado "depois".

Os conjuntos de eventos são representados como bitsets (inteiros Python), o que
mantém a verificação de todos os pares em O(n·N) operações sobre inteiros grandes.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Any

Event = dict[str, Any]

MAX_VIOLATIONS = 25
MAX_EXAMPLES = 8


def _vec_lt(a: list[int], b: list[int]) -> bool:
    return all(x <= y for x, y in zip(a, b)) and a != b


def check_rules(events: list[Event], sends: dict[str, Event]) -> list[str]:
    """Refaz as regras de atualização de cada evento e confere continuidade."""
    problems: list[str] = []
    by_proc: dict[int, list[Event]] = defaultdict(list)
    for e in events:
        by_proc[e["process"]].append(e)

    for pid, evs in by_proc.items():
        i = pid - 1
        prev: Event | None = None
        for e in sorted(evs, key=lambda x: x["seq"]):
            lb, la = e["lamport_before"], e["lamport_after"]
            vb, va = e["vector_before"], e["vector_after"]

            # continuidade: o "antes" de um evento é o "depois" do anterior
            if prev is None:
                if e["seq"] == 1 and (lb != 0 or any(vb)):
                    problems.append(f"{e['id']}: primeiro evento não parte do estado zero")
            elif prev["seq"] == e["seq"] - 1:
                if lb != prev["lamport_after"] or vb != prev["vector_after"]:
                    problems.append(f"{e['id']}: estado anterior difere do evento {prev['id']}")
            prev = e

            if e["type"] in ("internal", "send"):
                exp_l = lb + 1
                exp_v = list(vb)
                exp_v[i] += 1
            elif e["type"] == "receive":
                lm, vm = e.get("msg_lamport"), e.get("msg_vector")
                send = sends.get(e["msg_id"])
                if send is not None and (lm != send["lamport_after"] or vm != send["vector_after"]):
                    problems.append(f"{e['id']}: timestamp da mensagem {e['msg_id']} difere do envio")
                exp_l = max(lb, lm) + 1
                exp_v = [max(x, y) for x, y in zip(vb, vm)]
                exp_v[i] += 1
            else:
                problems.append(f"{e['id']}: tipo desconhecido {e['type']!r}")
                continue

            if la != exp_l:
                problems.append(f"{e['id']} ({e['type']}): Lamport {la}, esperado {exp_l}")
            if va != exp_v:
                problems.append(f"{e['id']} ({e['type']}): vetor {va}, esperado {exp_v}")
    return problems


def validate(all_events: list[Event]) -> dict[str, Any]:
    sends = {e["msg_id"]: e for e in all_events if e["type"] == "send"}

    # ---------------------------------------------------------------- ordenação
    # Ordem topológica (Kahn): um evento entra quando seu antecessor local já entrou
    # e, se for recebimento, quando o envio correspondente já entrou. Eventos cujo
    # antecessor ainda não chegou ao monitor ficam de fora ("pendentes").
    by_proc: dict[int, list[Event]] = defaultdict(list)
    for e in all_events:
        by_proc[e["process"]].append(e)
    for evs in by_proc.values():
        evs.sort(key=lambda x: x["seq"])

    order: list[Event] = []
    index: dict[str, int] = {}
    ptr = {p: 0 for p in by_proc}
    progress = True
    while progress:
        progress = False
        for p, evs in by_proc.items():
            while ptr[p] < len(evs):
                e = evs[ptr[p]]
                if e["seq"] != ptr[p] + 1:  # lacuna na sequência local
                    break
                if e["type"] == "receive":
                    send = sends.get(e["msg_id"])
                    if send is None or send["id"] not in index:
                        break
                index[e["id"]] = len(order)
                order.append(e)
                ptr[p] += 1
                progress = True

    n = len(order)
    pending = len(all_events) - n

    # ------------------------------------------------- aconteceu-antes (bitsets)
    # anc[b] = conjunto de eventos a tais que a -> b
    anc = [0] * n
    last_of_proc: dict[int, int] = {}
    for j, e in enumerate(order):
        mask = 0
        p = e["process"]
        if p in last_of_proc:
            k = last_of_proc[p]
            mask |= anc[k] | (1 << k)
        if e["type"] == "receive":
            k = index[sends[e["msg_id"]]["id"]]
            mask |= anc[k] | (1 << k)
        anc[j] = mask
        last_of_proc[p] = j

    # --------------------------------------- V(a) < V(b), comparação por componente
    # le_mask[k][t] = eventos com V[k] <= t ; então {a : V(a) <= V(b)} = AND_k le_mask[k][V(b)[k]]
    nproc = len(order[0]["vector_after"]) if order else 0
    le_mask: list[dict[int, int]] = []
    for k in range(nproc):
        by_val: dict[int, int] = defaultdict(int)
        for j, e in enumerate(order):
            by_val[e["vector_after"][k]] |= 1 << j
        acc, table = 0, {}
        for val in sorted(by_val):
            acc |= by_val[val]
            table[val] = acc
        le_mask.append(table)
    same_vec: dict[tuple, int] = defaultdict(int)
    for j, e in enumerate(order):
        same_vec[tuple(e["vector_after"])] |= 1 << j

    # máscaras de Lamport: eventos com L < t e com L >= t
    lam_vals = sorted({e["lamport_after"] for e in order})
    by_lam: dict[int, int] = defaultdict(int)
    for j, e in enumerate(order):
        by_lam[e["lamport_after"]] |= 1 << j
    lt_lam, acc = {}, 0
    for val in lam_vals:
        lt_lam[val] = acc  # estritamente menores
        acc |= by_lam[val]
    all_mask = (1 << n) - 1

    vector_violations: list[str] = []
    lamport_violations: list[str] = []
    hb_pairs = 0
    lamport_misleading = 0  # pares concorrentes com L(a) < L(b)
    examples: list[dict[str, Any]] = []
    duplicate_vectors = sum(1 for m in same_vec.values() if m & (m - 1))

    for j, e in enumerate(order):
        le = all_mask
        for k in range(nproc):
            le &= le_mask[k][e["vector_after"][k]]
        vec_lt = le & ~same_vec[tuple(e["vector_after"])]

        if vec_lt != anc[j] and len(vector_violations) < MAX_VIOLATIONS:
            only_hb = anc[j] & ~vec_lt
            only_vc = vec_lt & ~anc[j]
            for m, why in ((only_hb, "a -> b mas não V(a) < V(b)"),
                           (only_vc, "V(a) < V(b) mas não a -> b")):
                if m:
                    a = order[(m & -m).bit_length() - 1]
                    vector_violations.append(f"a={a['id']}, b={e['id']}: {why}")

        ge_lam = all_mask & ~lt_lam[e["lamport_after"]]
        bad = anc[j] & ge_lam
        if bad and len(lamport_violations) < MAX_VIOLATIONS:
            a = order[(bad & -bad).bit_length() - 1]
            lamport_violations.append(
                f"a={a['id']} (L={a['lamport_after']}) -> b={e['id']} (L={e['lamport_after']})")

        hb_pairs += anc[j].bit_count()
        conc_lower = lt_lam[e["lamport_after"]] & ~anc[j]
        lamport_misleading += conc_lower.bit_count()
        if conc_lower and len(examples) < MAX_EXAMPLES and (n <= 60 or j % 7 == 0):
            # exemplo: o evento concorrente de menor Lamport em outro processo
            m = conc_lower
            while m:
                a = order[(m & -m).bit_length() - 1]
                if a["process"] != e["process"] and not _vec_lt(a["vector_after"], e["vector_after"]):
                    examples.append({
                        "a": a["id"], "b": e["id"],
                        "L_a": a["lamport_after"], "L_b": e["lamport_after"],
                        "V_a": a["vector_after"], "V_b": e["vector_after"],
                    })
                    break
                m &= m - 1

    total_pairs = n * (n - 1) // 2
    rule_problems = check_rules(order, sends)
    ok = not (vector_violations or lamport_violations or rule_problems or duplicate_vectors)
    return {
        "ok": ok,
        "events_total": len(all_events),
        "events_checked": n,
        "events_pending": pending,
        "messages": len(sends),
        "pairs_total": total_pairs,
        "pairs_causal": hb_pairs,
        "pairs_concurrent": total_pairs - hb_pairs,
        "pairs_concurrent_with_lamport_lt": lamport_misleading,
        "duplicate_vectors": duplicate_vectors,
        "rule_violations": rule_problems[:MAX_VIOLATIONS],
        "rule_violations_count": len(rule_problems),
        "vector_violations": vector_violations,
        "lamport_violations": lamport_violations,
        "concurrent_examples": examples,
    }
