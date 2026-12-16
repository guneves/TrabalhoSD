"""Testes das regras de atualização e do validador de causalidade.

Executar (sem dependências externas):  python -m unittest discover -s tests -v
"""

import random
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "process"), str(ROOT / "monitor")]

from clocks import LamportClock, VectorClock, compare  # noqa: E402
from causality import validate  # noqa: E402


class LamportTests(unittest.TestCase):
    def test_tick_increments_by_one(self):
        c = LamportClock()
        self.assertEqual(c.tick(), (0, 1))
        self.assertEqual(c.tick(), (1, 2))

    def test_receive_takes_max_plus_one(self):
        c = LamportClock()
        c.tick()                                  # L = 1
        self.assertEqual(c.receive(7), (1, 8))    # max(1, 7) + 1
        self.assertEqual(c.receive(3), (8, 9))    # max(8, 3) + 1


class VectorTests(unittest.TestCase):
    def test_tick_increments_own_position(self):
        v = VectorClock(3, 1)
        self.assertEqual(v.tick(), ([0, 0, 0], [0, 1, 0]))

    def test_receive_merges_then_increments(self):
        v = VectorClock(3, 2)
        v.tick()                                                  # [0,0,1]
        before, after = v.receive([2, 4, 0])
        self.assertEqual(before, [0, 0, 1])
        self.assertEqual(after, [2, 4, 2])

    def test_returned_lists_are_copies(self):
        v = VectorClock(3, 0)
        _, after = v.tick()
        after[0] = 99
        self.assertEqual(v.v, [1, 0, 0])

    def test_compare(self):
        self.assertEqual(compare([1, 0, 0], [2, 1, 0]), "before")
        self.assertEqual(compare([2, 1, 0], [1, 0, 0]), "after")
        self.assertEqual(compare([1, 0, 0], [0, 1, 0]), "concurrent")
        self.assertEqual(compare([1, 2, 3], [1, 2, 3]), "equal")


def simulate(n=3, steps=300, seed=1):
    """Execução aleatória em memória, com mensagens entregues fora de ordem."""
    rng = random.Random(seed)
    lam = [LamportClock() for _ in range(n)]
    vec = [VectorClock(n, i) for i in range(n)]
    seq = [0] * n
    in_flight = []  # (destino, mensagem)
    events = []
    msg_counter = 0

    def record(i, etype, lb, la, vb, va, **extra):
        seq[i] += 1
        events.append({"id": f"P{i + 1}.e{seq[i]}", "process": i + 1, "seq": seq[i], "type": etype,
                       "lamport_before": lb, "lamport_after": la,
                       "vector_before": vb, "vector_after": va, "msg_id": None, **extra})

    for _ in range(steps):
        i = rng.randrange(n)
        r = rng.random()
        if in_flight and r < 0.4:
            dest, m = in_flight.pop(rng.randrange(len(in_flight)))
            lb, la = lam[dest].receive(m["lamport"])
            vb, va = vec[dest].receive(m["vector"])
            record(dest, "receive", lb, la, vb, va, msg_id=m["msg_id"], sender=m["from"],
                   msg_lamport=m["lamport"], msg_vector=m["vector"])
        elif r < 0.6:
            record(i, "internal", *lam[i].tick(), *vec[i].tick())
        else:
            msg_counter += 1
            targets = [t for t in range(n) if t != i and rng.random() < 0.6] or [(i + 1) % n]
            lb, la = lam[i].tick()
            vb, va = vec[i].tick()
            mid = f"m{msg_counter}"
            record(i, "send", lb, la, vb, va, msg_id=mid, to=[t + 1 for t in targets])
            for t in targets:
                in_flight.append((t, {"msg_id": mid, "from": i + 1, "lamport": la, "vector": va}))
    return events


class ValidatorTests(unittest.TestCase):
    def test_correct_execution_passes(self):
        for seed in range(5):
            r = validate(simulate(seed=seed))
            self.assertTrue(r["ok"], r)
            self.assertEqual(r["events_pending"], 0)
            self.assertGreater(r["pairs_concurrent"], 0)
            # Lamport ordena muitos pares concorrentes: a recíproca não vale
            self.assertGreater(r["pairs_concurrent_with_lamport_lt"], 0)

    def test_order_of_arrival_does_not_matter(self):
        evs = simulate(seed=42)
        random.Random(0).shuffle(evs)
        self.assertTrue(validate(evs)["ok"])

    def test_classic_example(self):
        # P1: a(envio m1 -> P2)  b(interno)
        # P2: c(interno)  d(recebe m1)
        # a -> d ; b || c ; b || d ; c -> d
        evs = [
            {"id": "P1.e1", "process": 1, "seq": 1, "type": "send", "msg_id": "m1", "to": [2],
             "lamport_before": 0, "lamport_after": 1, "vector_before": [0, 0, 0], "vector_after": [1, 0, 0]},
            {"id": "P1.e2", "process": 1, "seq": 2, "type": "internal", "msg_id": None,
             "lamport_before": 1, "lamport_after": 2, "vector_before": [1, 0, 0], "vector_after": [2, 0, 0]},
            {"id": "P2.e1", "process": 2, "seq": 1, "type": "internal", "msg_id": None,
             "lamport_before": 0, "lamport_after": 1, "vector_before": [0, 0, 0], "vector_after": [0, 1, 0]},
            {"id": "P2.e2", "process": 2, "seq": 2, "type": "receive", "msg_id": "m1", "sender": 1,
             "msg_lamport": 1, "msg_vector": [1, 0, 0],
             "lamport_before": 1, "lamport_after": 2, "vector_before": [0, 1, 0], "vector_after": [1, 2, 0]},
        ]
        r = validate(evs)
        self.assertTrue(r["ok"], r)
        self.assertEqual(r["pairs_total"], 6)
        # causais: a->b, a->d, c->d  |  concorrentes: a||c, b||c, b||d
        self.assertEqual(r["pairs_causal"], 3)
        self.assertEqual(r["pairs_concurrent"], 3)

    def test_detects_wrong_lamport_rule(self):
        evs = simulate(seed=3)
        recv = next(e for e in evs if e["type"] == "receive" and e["msg_lamport"] > e["lamport_before"])
        recv["lamport_after"] = recv["lamport_before"] + 1  # esqueceu o max()
        r = validate(evs)
        self.assertFalse(r["ok"])
        self.assertGreater(r["rule_violations_count"], 0)

    def test_detects_vector_without_merge(self):
        evs = simulate(seed=4)
        # um recebimento que só incrementa a própria posição, sem o max componente a componente
        recv = next(e for e in evs if e["type"] == "receive"
                    and any(m > b for m, b in zip(e["msg_vector"], e["vector_before"])))
        recv["vector_after"] = list(recv["vector_before"])
        recv["vector_after"][recv["process"] - 1] += 1
        r = validate(evs)
        self.assertFalse(r["ok"])
        self.assertGreater(r["rule_violations_count"], 0)
        self.assertTrue(r["vector_violations"])  # a -> b sem V(a) < V(b)


if __name__ == "__main__":
    unittest.main()
