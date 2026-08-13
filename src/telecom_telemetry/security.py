"""Hashed API-key authentication, role checks, and bounded local rate limits."""

from __future__ import annotations

import hashlib
import json
import os
import secrets
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum
from threading import RLock
from time import monotonic


class Role(str, Enum):
    VIEWER = "viewer"
    OPERATOR = "operator"
    ADMIN = "admin"


_ROLE_RANK = {Role.VIEWER: 0, Role.OPERATOR: 1, Role.ADMIN: 2}


@dataclass(frozen=True)
class Principal:
    name: str
    role: Role


class AuthenticationError(PermissionError):
    pass


class AuthorizationError(PermissionError):
    pass


class RateLimitError(RuntimeError):
    def __init__(self, retry_after_s: float) -> None:
        super().__init__("rate limit exceeded")
        self.retry_after_s = max(0.0, retry_after_s)


class TokenBucket:
    def __init__(
        self,
        capacity: int,
        refill_per_second: float,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        if capacity <= 0 or refill_per_second <= 0.0:
            raise ValueError("token bucket capacity and refill rate must be positive")
        self.capacity = capacity
        self.refill_per_second = refill_per_second
        self.clock = clock
        self._state: dict[str, tuple[float, float]] = {}
        self._lock = RLock()

    def consume(self, subject: str) -> tuple[bool, float]:
        now = self.clock()
        with self._lock:
            tokens, previous = self._state.get(subject, (float(self.capacity), now))
            tokens = min(
                float(self.capacity), tokens + max(0.0, now - previous) * self.refill_per_second
            )
            if tokens >= 1.0:
                self._state[subject] = (tokens - 1.0, now)
                return True, 0.0
            self._state[subject] = (tokens, now)
            return False, (1.0 - tokens) / self.refill_per_second


@dataclass(frozen=True)
class _Credential:
    principal: Principal
    digest: bytes


class SecurityManager:
    def __init__(
        self,
        credentials: list[_Credential],
        *,
        requests_per_minute: int = 120,
        invalid_attempts_per_minute: int = 20,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        self._credentials = credentials
        self._principal_limits = TokenBucket(
            requests_per_minute, requests_per_minute / 60.0, clock
        )
        self._invalid_limits = TokenBucket(
            invalid_attempts_per_minute, invalid_attempts_per_minute / 60.0, clock
        )

    @staticmethod
    def _digest(api_key: str) -> bytes:
        return hashlib.sha256(api_key.encode("utf-8")).digest()

    @classmethod
    def from_plaintext_keys(
        cls,
        keys: dict[str, tuple[str, Role]],
        *,
        requests_per_minute: int = 120,
        invalid_attempts_per_minute: int = 20,
        clock: Callable[[], float] = monotonic,
    ) -> SecurityManager:
        credentials: list[_Credential] = []
        seen_digests: set[bytes] = set()
        for name, (api_key, role) in keys.items():
            if not name or len(api_key) < 16:
                raise ValueError("principal names are required and API keys need at least 16 characters")
            digest = cls._digest(api_key)
            if digest in seen_digests:
                raise ValueError("API keys must be unique")
            seen_digests.add(digest)
            credentials.append(_Credential(Principal(name, role), digest))
        return cls(
            credentials,
            requests_per_minute=requests_per_minute,
            invalid_attempts_per_minute=invalid_attempts_per_minute,
            clock=clock,
        )

    @classmethod
    def deny_all(cls) -> SecurityManager:
        return cls([])

    @classmethod
    def from_environment(cls) -> SecurityManager:
        raw = os.getenv("TELEMETRY_API_KEYS")
        if not raw:
            raise RuntimeError("TELEMETRY_API_KEYS must configure at least one API key")
        try:
            entries = json.loads(raw)
            keys = {
                entry["name"]: (entry["key"], Role(entry["role"])) for entry in entries
            }
        except (json.JSONDecodeError, KeyError, TypeError, ValueError) as error:
            raise RuntimeError("TELEMETRY_API_KEYS is not valid credential JSON") from error
        if not keys or len(keys) != len(entries):
            raise RuntimeError("credential names must be unique and non-empty")
        requests = int(os.getenv("TELEMETRY_REQUESTS_PER_MINUTE", "120"))
        invalid = int(os.getenv("TELEMETRY_INVALID_ATTEMPTS_PER_MINUTE", "20"))
        return cls.from_plaintext_keys(
            keys,
            requests_per_minute=requests,
            invalid_attempts_per_minute=invalid,
        )

    def authenticate(self, api_key: str | None, client_id: str) -> Principal:
        candidate = self._digest("" if api_key is None else api_key)
        matched: Principal | None = None
        for credential in self._credentials:
            if secrets.compare_digest(candidate, credential.digest):
                matched = credential.principal
        if matched is None:
            allowed, retry = self._invalid_limits.consume(client_id)
            if not allowed:
                raise RateLimitError(retry)
            raise AuthenticationError("invalid API key")
        allowed, retry = self._principal_limits.consume(matched.name)
        if not allowed:
            raise RateLimitError(retry)
        return matched

    @staticmethod
    def authorize(principal: Principal, required: Role) -> None:
        if _ROLE_RANK[principal.role] < _ROLE_RANK[required]:
            raise AuthorizationError(f"{required.value} role required")
