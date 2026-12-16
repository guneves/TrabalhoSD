"""Relógios lógicos: escalar de Lamport e vetorial.

As regras de atualização seguem exatamente a especificação:

Lamport
  * evento local ou envio:   L_i = L_i + 1
  * recebimento (com L_m):   L_i = max(L_i, L_m) + 1

Vetorial (processo i, n processos)
  * evento local ou envio:   V_i[i] = V_i[i] + 1
  * recebimento (com V_m):   V_i[k] = max(V_i[k], V_m[k]) para todo k; depois V_i[i] = V_i[i] + 1

Cada operação devolve o par (antes, depois) para que o evento possa ser registrado
com o estado anterior e o estado atualizado.
"""

from __future__ import annotations


class LamportClock:
    def __init__(self) -> None:
        self.value = 0

    def tick(self) -> tuple[int, int]:
        """Evento interno ou envio."""
        before = self.value
        self.value = self.value + 1
        return before, self.value

    def receive(self, lm: int) -> tuple[int, int]:
        """Recebimento de mensagem com timestamp L_m."""
        before = self.value
        self.value = max(self.value, lm) + 1
        return before, self.value


class VectorClock:
    def __init__(self, n: int, i: int) -> None:
        if not 0 <= i < n:
            raise ValueError(f"índice {i} fora do intervalo [0, {n})")
        self.n = n
        self.i = i  # posição deste processo no vetor (0-based)
        self.v = [0] * n

    def tick(self) -> tuple[list[int], list[int]]:
        """Evento interno ou envio."""
        before = list(self.v)
        self.v[self.i] += 1
        return before, list(self.v)

    def receive(self, vm: list[int]) -> tuple[list[int], list[int]]:
        """Recebimento de mensagem com vetor V_m."""
        if len(vm) != self.n:
            raise ValueError(f"vetor recebido tem tamanho {len(vm)}, esperado {self.n}")
        before = list(self.v)
        for k in range(self.n):
            self.v[k] = max(self.v[k], vm[k])
        self.v[self.i] += 1
        return before, list(self.v)


def compare(a: list[int], b: list[int]) -> str:
    """Relação causal entre dois vetores.

    Retorna 'equal', 'before' (a -> b), 'after' (b -> a) ou 'concurrent' (a || b).
    """
    if len(a) != len(b):
        raise ValueError("vetores de tamanhos diferentes")
    le = all(x <= y for x, y in zip(a, b))
    ge = all(x >= y for x, y in zip(a, b))
    if le and ge:
        return "equal"
    if le:
        return "before"
    if ge:
        return "after"
    return "concurrent"
