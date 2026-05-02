"""Exécution effective des tâches une fois le verrou acquis."""

from __future__ import annotations

import math
import time
from typing import Iterable


def execute(op: str, args: Iterable[int], payload: str) -> str:
    op = (op or "").upper()
    if op == "ECHO":
        return payload
    if op == "SUM":
        return str(sum(args))
    if op == "FACT":
        a = list(args)
        if not a:
            return "0"
        n = int(a[0])
        if n < 0 or n > 50:
            raise ValueError("FACT attend 0 <= n <= 50")
        return str(math.factorial(n))
    if op == "SLEEP":
        a = list(args)
        n = int(a[0]) if a else 1
        time.sleep(min(n, 5))
        return f"slept {n}s"
    raise ValueError(f"opération inconnue : {op}")
