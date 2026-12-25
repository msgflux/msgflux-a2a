"""Bearer authentication policy for A2A harness identities."""

from __future__ import annotations

import hmac
from collections.abc import Mapping

from msgflux.runtime.service.http import AuthIdentity

from msgflux_a2a.protocols.a2a.principals import RESERVED_PRINCIPALS


class HarnessTokenAuth:
    """Authenticate opaque harness bearer tokens to stable identities."""

    def __init__(self, tokens: Mapping[str, str]) -> None:
        if not isinstance(tokens, Mapping) or not tokens:
            raise ValueError("`tokens` must map at least one harness id to a token")
        entries: list[tuple[str, bytes]] = []
        seen_tokens: set[bytes] = set()
        for harness_id, token in tokens.items():
            if not isinstance(harness_id, str) or not harness_id.strip():
                raise ValueError("Harness ids must be non-empty strings")
            if harness_id in RESERVED_PRINCIPALS:
                raise ValueError(
                    f"Harness id {harness_id!r} is reserved for the "
                    "administrative service route"
                )
            if (
                not isinstance(token, str)
                or not token
                or any(character.isspace() for character in token)
            ):
                raise ValueError(
                    "Harness tokens must be non-empty strings without whitespace"
                )
            encoded = token.encode("utf-8")
            if encoded in seen_tokens:
                raise ValueError("Harness tokens must be unique")
            seen_tokens.add(encoded)
            entries.append((harness_id, encoded))
        self._entries = tuple(entries)

    def authenticate(self, headers: Mapping[bytes, bytes]) -> AuthIdentity | None:
        authorization = headers.get(b"authorization")
        if not isinstance(authorization, bytes):
            return None
        parts = authorization.split(b" ")
        if len(parts) != 2 or parts[0].lower() != b"bearer" or not parts[1]:
            return None
        token = parts[1]
        for harness_id, expected in self._entries:
            if hmac.compare_digest(token, expected):
                return AuthIdentity(id=harness_id, scheme="bearer")
        return None


__all__ = ["HarnessTokenAuth"]
