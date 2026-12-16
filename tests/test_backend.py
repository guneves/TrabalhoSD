"""Testes do backend: cenário guiado, geração/reinício, configuração e monitor.

Os testes puros rodam em qualquer Python 3.10+. Os testes de API precisam de
fastapi/httpx (são pulados se ausentes); para rodá-los sem instalar nada:

  docker run --rm -v "$PWD:/w" -w /w logical-clocks-process python -m unittest discover -s tests -v
"""

import importlib.util
import os
import sys
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "process"), str(ROOT / "monitor")]

from clocks import LamportClock, VectorClock, compare  # noqa: E402
from causality import validate  # noqa: E402

HAS_FASTAPI = all(importlib.util.find_spec(m) for m in ("fastapi", "httpx"))


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def simulate_demo_scenario():
    """Reproduz, só com as regras de clocks.py, a sequência do cenário guiado."""
    n = 3
    lam = [LamportClock() for _ in range(n)]
    vec = [VectorClock(n, i) for i in range(n)]
    seq = [0] * n
    events = {}

    def rec(label, i, etype, lb, la, vb, va, **extra):
        seq[i] += 1
        e = {"id": f"P{i + 1}.e{seq[i]}", "process": i + 1, "seq": seq[i], "type": etype,
             "lamport_before": lb, "lamport_after": la, "vector_before": vb, "vector_after": va,
             "msg_id": None, **extra}
        events[label] = e
        return e

    def send(label, i, to, mid):
        lb, la = lam[i].tick()
        vb, va = vec[i].tick()
        rec(label, i, "send", lb, la, vb, va, msg_id=mid, to=[to + 1])
        return {"msg_id": mid, "sender": i + 1, "lamport": la, "vector": va}

    def recv(label, i, m):
        lb, la = lam[i].receive(m["lamport"])
        vb, va = vec[i].receive(m["vector"])
        rec(label, i, "receive", lb, la, vb, va, msg_id=m["msg_id"], sender=m["sender"],
            msg_lamport=m["lamport"], msg_vector=m["vector"])

    rec("p1_internal", 0, "internal", *lam[0].tick(), *vec[0].tick())   # 1. P1 interno
    m1 = send("a", 0, 1, "P1-m1")                                       # 2. a: P1 envia m1 → P2
    rec("c", 2, "internal", *lam[2].tick(), *vec[2].tick())             # 3. c: P3 interno
    recv("b", 1, m1)                                                    # 4. b: P2 recebe m1
    m2 = send("p2_send", 1, 2, "P2-m1")                                 # 5. P2 envia m2 → P3
    recv("d", 2, m2)                                                    # 6. d: P3 recebe m2
    return events


class ScenarioTests(unittest.TestCase):
    def setUp(self):
        self.ev = simulate_demo_scenario()

    def test_scenario_is_valid(self):
        r = validate(list(self.ev.values()))
        self.assertTrue(r["ok"], r)
        self.assertEqual(r["events_checked"], 6)

    def test_expected_relations(self):
        V = {k: e["vector_after"] for k, e in self.ev.items()}
        L = {k: e["lamport_after"] for k, e in self.ev.items()}
        self.assertEqual(V["a"], [2, 0, 0])
        self.assertEqual(V["c"], [0, 0, 1])
        self.assertEqual(V["b"], [2, 1, 0])
        self.assertEqual(V["d"], [2, 2, 2])
        self.assertEqual(compare(V["a"], V["b"]), "before")       # a → b (mensagem direta)
        self.assertEqual(compare(V["a"], V["d"]), "before")       # a → d (transitivo)
        self.assertEqual(compare(V["a"], V["c"]), "concurrent")   # a ∥ c
        self.assertLess(L["c"], L["a"])  # Lamport "ordena" c antes de a, sem causalidade


@unittest.skipUnless(HAS_FASTAPI, "fastapi/httpx não instalados")
class ProcessApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.update(PROCESS_ID="2", N_PROCESSES="3", AUTO="false", MONITOR_URL="",
                          PEERS="1=http://127.0.0.1:9,2=http://127.0.0.1:9,3=http://127.0.0.1:9")
        from fastapi.testclient import TestClient
        cls.mod = _load("process_app_under_test", ROOT / "process" / "app.py")
        cls.client_cm = TestClient(cls.mod.app)
        cls.c = cls.client_cm.__enter__()

    @classmethod
    def tearDownClass(cls):
        cls.client_cm.__exit__(None, None, None)

    def msg(self, gen, mid="P1-m1"):
        return {"msg_id": mid, "sender": 1, "to": [2], "content": "x",
                "lamport": 5, "vector": [5, 0, 0], "generation": gen}

    def wait_events(self, n, timeout=3.0):
        end = time.time() + timeout
        while time.time() < end:
            st = self.c.get("/state").json()
            if st["events"] >= n:
                return st
            time.sleep(0.05)
        return self.c.get("/state").json()

    def test_reset_config_and_generation_filter(self):
        st = self.c.post("/reset", json={"generation": 5}).json()
        self.assertEqual((st["generation"], st["lamport"], st["vector"], st["events"], st["auto"]),
                         (5, 0, [0, 0, 0], 0, False))
        cfg = self.c.post("/config", json={"proc_delay_min": 0, "proc_delay_max": 0}).json()
        self.assertEqual(cfg["proc_delay_max"], 0)
        self.assertIn("config", self.c.get("/state").json())

        # mensagem de geração antiga: descartada na chegada
        r = self.c.post("/message", json=self.msg(4))
        self.assertEqual(r.status_code, 202)
        self.assertTrue(r.json().get("discarded"))

        # mensagem da geração vigente: L = max(0, 5) + 1 ; V = max([0,0,0],[5,0,0]) e V[2]+1
        self.assertEqual(self.c.post("/message", json=self.msg(5)).json(), {"accepted": "P1-m1"})
        st = self.wait_events(1)
        self.assertEqual((st["lamport"], st["vector"]), (6, [5, 1, 0]))
        ev = self.c.get("/events").json()[0]
        self.assertEqual((ev["generation"], ev["type"]), (5, "receive"))

    def test_message_in_processing_is_dropped_by_reset(self):
        self.c.post("/reset", json={"generation": 10})
        self.c.post("/config", json={"proc_delay_min": 0.6, "proc_delay_max": 0.6})
        self.c.post("/message", json=self.msg(10, "P1-m9"))    # aceito, ainda em processamento
        self.c.post("/reset", json={"generation": 11})          # reinício no meio
        time.sleep(1.0)
        st = self.c.get("/state").json()
        self.assertEqual((st["generation"], st["events"], st["lamport"]), (11, 0, 0))
        self.c.post("/config", json={"proc_delay_min": 0, "proc_delay_max": 0.8})

    def test_send_accepts_fixed_delay(self):
        self.c.post("/reset", json={"generation": 20})
        e = self.c.post("/send", json={"to": [3], "content": "m", "delay": 30}).json()
        self.assertEqual((e["type"], e["to"], e["lamport_after"], e["generation"]), ("send", [3], 1, 20))
        self.assertEqual(self.c.post("/send", json={"to": [3], "delay": -1}).status_code, 422)
        self.c.post("/reset", json={"generation": 21})  # cancela a entrega pendente


@unittest.skipUnless(HAS_FASTAPI, "fastapi/httpx não instalados")
class MonitorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ["PROCESSES"] = ""
        cls.m = _load("monitor_app_under_test", ROOT / "monitor" / "app.py")

    def setUp(self):
        m = self.m
        m.events.clear(); m.seen.clear(); m.runs.clear(); m.stale_runs.clear()
        m.current_generation = None
        m.epoch = 1

    def ev(self, pid, seq, run, gen):
        return {"id": f"P{pid}.e{seq}", "process": pid, "seq": seq, "run_id": run, "generation": gen}

    def test_store_filters_old_generation_and_stale_runs(self):
        m = self.m
        m.current_generation = 3
        m.stale_runs.add("old")
        self.assertFalse(m._store(self.ev(1, 7, "old", 3)))   # execução superada
        self.assertFalse(m._store(self.ev(1, 7, "r1", 2)))    # geração antiga
        self.assertTrue(m._store(self.ev(1, 1, "r1", 3)))
        self.assertFalse(m._store(self.ev(1, 1, "r1", 3)))    # duplicado
        self.assertEqual(m.epoch, 1)

    def test_container_restart_starts_new_epoch(self):
        m = self.m
        self.assertTrue(m._store(self.ev(1, 1, "r1", 0)))
        self.assertTrue(m._store(self.ev(1, 1, "r2", 0)))     # mesmo processo, nova execução
        self.assertEqual(m.epoch, 2)
        self.assertEqual(len(m.events), 1)
        self.assertFalse(m._store(self.ev(1, 2, "r1", 0)))    # evento atrasado da execução antiga

    def test_explanations_use_real_vectors(self):
        ev = simulate_demo_scenario()
        t = self.m._explain("causal", ev["a"], ev["b"], "a", "b")
        self.assertIn("V(a)=[2,0,0]", t)
        self.assertIn("a → b", t)
        t = self.m._explain("concorrente", ev["a"], ev["c"], "a", "c")
        self.assertIn("a ∥ c", t)
        self.assertIn("L(c)=1 < L(a)=2", t)


if __name__ == "__main__":
    unittest.main()
