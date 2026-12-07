"""Broker API errors."""

from __future__ import annotations

from typing import Any


class BrokerError(Exception):
    def __init__(
        self,
        message: str,
        *,
        status: int = 400,
        code: str = "bad_request",
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status = status
        self.code = code
        self.details = details or {}

    def to_payload(self) -> dict[str, Any]:
        return {"error": {"code": self.code, "message": self.message, "details": self.details}}


class NotFoundError(BrokerError):
    def __init__(self, message: str, *, code: str = "not_found", details: dict[str, Any] | None = None):
        super().__init__(message, status=404, code=code, details=details)


class ConflictError(BrokerError):
    def __init__(self, message: str, *, code: str = "conflict", details: dict[str, Any] | None = None):
        super().__init__(message, status=409, code=code, details=details)
