"""Small in-process counter registry rendered as Prometheus text."""

from __future__ import annotations

from collections import defaultdict

PREFIX = "arr_sync_"


class Metrics:
    """Counters keyed by metric name and sorted label pairs."""

    def __init__(self) -> None:
        self._counters: dict[str, dict[tuple[tuple[str, str], ...], float]] = defaultdict(dict)

    def increment(self, name: str, amount: float = 1.0, **labels: str) -> None:
        key = tuple(sorted(labels.items()))
        values = self._counters[name]
        values[key] = values.get(key, 0.0) + amount

    def get(self, name: str, **labels: str) -> float:
        return self._counters.get(name, {}).get(tuple(sorted(labels.items())), 0.0)

    def render(self) -> str:
        lines: list[str] = []
        for name in sorted(self._counters):
            metric = f"{PREFIX}{name}"
            lines.append(f"# TYPE {metric} counter")
            for label_key, value in sorted(self._counters[name].items()):
                suffix = ""
                if label_key:
                    rendered = ",".join(f'{key}="{_escape(val)}"' for key, val in label_key)
                    suffix = f"{{{rendered}}}"
                lines.append(f"{metric}{suffix} {_format(value)}")
        return "\n".join(lines) + ("\n" if lines else "")


def _format(value: float) -> str:
    return str(int(value)) if value.is_integer() else repr(value)


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
