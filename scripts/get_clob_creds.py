"""Get Polymarket CLOB API credentials and save them to .env.

Run from the project folder:
    uv run --with py-clob-client python scripts/get_clob_creds.py

Uses POLYMARKET_PRIVATE_KEY from .env, or creates a new key with no funds if it
is empty. Secrets are written to .env and never printed.
"""

from pathlib import Path

from eth_account import Account
from py_clob_client.client import ClobClient

ENV = Path(".env")
HOST = "https://clob.polymarket.com"
POLYGON = 137


def read_env(path: Path) -> dict[str, str]:
    values = {}
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                key, _, value = line.partition("=")
                values[key.strip()] = value.strip()
    return values


def write_env(path: Path, updates: dict[str, str]) -> None:
    lines = path.read_text(encoding="utf-8").splitlines() if path.exists() else []
    remaining = dict(updates)
    for i, line in enumerate(lines):
        key = line.partition("=")[0].strip()
        if "=" in line and not line.lstrip().startswith("#") and key in remaining:
            lines[i] = f"{key}={remaining.pop(key)}"
    lines += [f"{key}={value}" for key, value in remaining.items()]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> None:
    private_key = read_env(ENV).get("POLYMARKET_PRIVATE_KEY", "")
    generated = not private_key
    if generated:
        private_key = Account.create().key.hex()
        write_env(ENV, {"POLYMARKET_PRIVATE_KEY": private_key})

    creds = ClobClient(HOST, chain_id=POLYGON, key=private_key).create_or_derive_api_creds()
    write_env(ENV, {
        "POLYMARKET_API_KEY": creds.api_key,
        "POLYMARKET_API_SECRET": creds.api_secret,
        "POLYMARKET_API_PASSPHRASE": creds.api_passphrase,
    })

    print(f"Saved CLOB credentials to {ENV.resolve()} for {Account.from_key(private_key).address}")
    if generated:
        print("Used a new key with no funds; it is saved in .env so the credentials can be re-derived.")
    else:
        print("You used your account key: delete the POLYMARKET_PRIVATE_KEY value from .env now.")


if __name__ == "__main__":
    main()
