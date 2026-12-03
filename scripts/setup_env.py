"""Create the local Compose configuration without overwriting existing secrets."""

import base64
import os
import secrets
from pathlib import Path


def main() -> None:
    path = Path(__file__).resolve().parents[1] / ".env"
    contents = "\n".join(
        [
            "AIRFLOW_PORT=8080",
            f"POSTGRES_PASSWORD={secrets.token_hex(24)}",
            f"AIRFLOW_FERNET_KEY={base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()}",
            f"AIRFLOW_API_SECRET={secrets.token_hex(32)}",
            f"AIRFLOW_JWT_SECRET={secrets.token_hex(32)}",
            "",
        ]
    )
    try:
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        print(".env sudah tersedia.")
        return
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        handle.write(contents)
    print(".env dibuat.")


if __name__ == "__main__":
    main()
