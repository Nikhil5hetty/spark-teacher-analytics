from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

from teacher_analytics.config import load_config
from teacher_analytics.pipeline import run_pipeline


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="teacher-analytics")
    subparsers = parser.add_subparsers(dest="command", required=True)
    run_parser = subparsers.add_parser("run", help="Run the analytics pipeline.")
    run_parser.add_argument("--repo-root", type=Path, default=None)
    subparsers.add_parser("install-kernel", help="Install a Jupyter kernel for this repo.")
    return parser


def install_kernel(display_name: str = "Spark Teacher Analytics") -> None:
    subprocess.run(
        [
            sys.executable,
            "-m",
            "ipykernel",
            "install",
            "--user",
            "--name",
            "spark-teacher-analytics",
            "--display-name",
            display_name,
        ],
        check=True,
    )


def main() -> None:
    args = build_parser().parse_args()
    if args.command == "run":
        run_pipeline(load_config(args.repo_root))
    if args.command == "install-kernel":
        install_kernel()


if __name__ == "__main__":
    main()
