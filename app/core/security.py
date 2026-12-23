"""Утилиты безопасности: API-ключи и секреты подписи.

API-ключ — случайный токен с 192 битами энтропии, поэтому для его хэширования
достаточно HMAC-SHA256 с перцем (argon2/bcrypt нужны для паролей с низкой энтропией).
В БД хранится только хэш; сам ключ показывается один раз при создании тенанта.

Секрет подписи endpoint'а хранится как есть: он нужен воркеру для расчёта HMAC
на каждый вебхук (в проде — шифрование на диске / KMS).
"""

import hashlib
import hmac
import secrets

from app.core.config import settings

API_KEY_PREFIX = "hp_"
ENDPOINT_SECRET_PREFIX = "whsec_"


def generate_api_key() -> str:
    return f"{API_KEY_PREFIX}{secrets.token_hex(24)}"


def hash_api_key(api_key: str) -> str:
    return hmac.new(
        settings.api_key_pepper.encode(),
        api_key.encode(),
        hashlib.sha256,
    ).hexdigest()


def generate_endpoint_secret() -> str:
    return f"{ENDPOINT_SECRET_PREFIX}{secrets.token_hex(24)}"
