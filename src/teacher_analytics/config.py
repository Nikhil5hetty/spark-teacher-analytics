from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Paths:
    repo_root: Path
    raw_dir: Path
    output_dir: Path

    @classmethod
    def from_repo_root(cls, repo_root: Path) -> "Paths":
        return cls(repo_root=repo_root, raw_dir=repo_root / "data" / "raw", output_dir=repo_root / "output")

    def ensure(self) -> None:
        (self.output_dir / "silver").mkdir(parents=True, exist_ok=True)
        (self.output_dir / "gold").mkdir(parents=True, exist_ok=True)


@dataclass(frozen=True)
class Config:
    paths: Paths
    app_name: str = "spark-teacher-analytics"


def load_config(repo_root: Path | None = None) -> Config:
    if repo_root is None:
        start = Path(__file__).resolve()
        for candidate in [start.parent, *start.parents]:
            if (candidate / "pyproject.toml").exists():
                repo_root = candidate
                break
        else:
            raise FileNotFoundError("pyproject.toml not found")
    resolved_root = repo_root
    return Config(paths=Paths.from_repo_root(resolved_root))
