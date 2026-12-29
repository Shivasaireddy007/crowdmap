"""Vehicle and operator authentication.

Production: mutual TLS with per-vehicle X.509 certs (keys in a TPM/HSM) at the
gateway, plus short-lived JWTs bound to the vehicle identity. The prototype keeps
the important property -- a credential is *bound to one vehicle_id* and a vehicle
cannot upload observations on behalf of another -- using HMAC tokens.
"""
from __future__ import annotations

import hashlib
import hmac
from dataclasses import dataclass
from typing import Optional

ADMIN_PRINCIPAL = "admin"


@dataclass(frozen=True)
class Principal:
    subject: str
    is_admin: bool = False


class TokenAuthority:
    def __init__(self, secret: bytes) -> None:
        self._secret = secret

    def _sign(self, subject: str) -> str:
        return hmac.new(self._secret, subject.encode(), hashlib.sha256).hexdigest()

    def issue(self, vehicle_id: str) -> str:
        return f"{vehicle_id}.{self._sign(vehicle_id)}"

    def issue_admin(self) -> str:
        return f"{ADMIN_PRINCIPAL}.{self._sign('admin-role:' + ADMIN_PRINCIPAL)}"

    def verify(self, token: Optional[str]) -> Optional[Principal]:
        if not token or "." not in token:
            return None
        subject, sig = token.rsplit(".", 1)
        if subject == ADMIN_PRINCIPAL and hmac.compare_digest(
                sig, self._sign("admin-role:" + ADMIN_PRINCIPAL)):
            return Principal(subject, is_admin=True)
        if hmac.compare_digest(sig, self._sign(subject)):
            return Principal(subject)
        return None
