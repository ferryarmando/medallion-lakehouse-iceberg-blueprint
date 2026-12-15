"""Static privacy and secret scan for repository files."""

from __future__ import annotations

import re
import sys
from pathlib import Path

PATTERNS = {
    "private_ipv4": re.compile(
        r"\b(?:10\.\d{1,3}|172\.(?:1[6-9]|2\d|3[01])|192\.168)\.\d{1,3}\.\d{1,3}\b"
    ),
    "aws_access_key": re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    "private_key_header": re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"),
    "jdbc_password": re.compile(r"(?i)password\s*=\s*['\"][^'\"]{4,}['\"]"),
}

SKIP_DIRS = {
    ".git",
    ".venv",
    "venv",
    "__pycache__",
    ".pytest_cache",
    ".ruff_cache",
    "spark-warehouse",
}
SELF_PATH = Path(__file__).resolve()


def main() -> int:
    root = Path(__file__).resolve().parent.parent
    findings: list[str] = []

    for path in root.rglob("*"):
        if not path.is_file() or path.resolve() == SELF_PATH:
            continue
        if any(part in SKIP_DIRS for part in path.parts):
            continue
        if path.suffix.lower() in {".png", ".jpg", ".xlsx", ".parquet", ".pyc"}:
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue

        rel = path.relative_to(root)
        for name, pattern in PATTERNS.items():
            for match in pattern.finditer(text):
                findings.append(f"{rel}: matched {name} ({match.group(0)[:24]}...)")

    if findings:
        for item in findings:
            print(f"SECURITY FINDING: {item}", file=sys.stderr)
        return 1

    print("Security scan passed: 0 findings.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
