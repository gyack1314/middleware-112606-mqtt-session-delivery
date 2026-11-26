"""代理状态存储。

演练和测试可以用 :class:`MemoryStateStore` 做快照/重启，也可以用
:class:`JsonFileStateStore` 真正把状态落到磁盘后重新加载。扇出幂等台账因此能
跨进程式 restart 保留。
"""

from __future__ import annotations

import json
import os
import tempfile
from copy import deepcopy
from pathlib import Path
from typing import Any, Optional, Protocol


class StateStore(Protocol):
    def load(self) -> Optional[dict[str, Any]]: ...

    def save(self, state: dict[str, Any]) -> None: ...


class MemoryStateStore:
    def __init__(self, initial: Optional[dict[str, Any]] = None) -> None:
        self._state = deepcopy(initial) if initial is not None else None

    def load(self) -> Optional[dict[str, Any]]:
        return deepcopy(self._state) if self._state is not None else None

    def save(self, state: dict[str, Any]) -> None:
        self._state = deepcopy(state)


class JsonFileStateStore:
    def __init__(self, path: str | os.PathLike[str]) -> None:
        self.path = Path(path)

    def load(self) -> Optional[dict[str, Any]]:
        if not self.path.exists():
            return None
        with self.path.open("r", encoding="utf-8") as source:
            return json.load(source)

    def save(self, state: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, temporary_name = tempfile.mkstemp(
            prefix=f".{self.path.name}.", suffix=".tmp", dir=self.path.parent
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as target:
                json.dump(state, target, ensure_ascii=False, sort_keys=True, indent=2)
                target.write("\n")
                target.flush()
                os.fsync(target.fileno())
            os.replace(temporary_name, self.path)
        except BaseException:
            try:
                os.unlink(temporary_name)
            except FileNotFoundError:
                pass
            raise
