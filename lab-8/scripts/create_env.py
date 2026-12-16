"""Создаёт локальные секреты ЛР8 при первом запуске."""
import os
from pathlib import Path
from secrets import token_hex


env_path = Path(__file__).resolve().parents[1] / ".env"
example = env_path.with_name(".env.example")
try:
    with os.fdopen(os.open(env_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as env:
        for line in example.read_text().splitlines():
            if line.endswith("="):
                env.write(f"{line}{token_hex(24)}\n")
    print("Создан lab-8/.env")
except FileExistsError:
    print("Используем существующий lab-8/.env")
