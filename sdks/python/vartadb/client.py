"""TLS-first Python SDK for VartaDB /v1 HTTP JSON API."""

from __future__ import annotations

import json
import socket
import ssl
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any, Dict, Optional


@dataclass
class VartaError(Exception):
    code: str
    message: str
    request_id: str = ""
    status: int = 0
    sqlstate: str = ""

    def __str__(self) -> str:
        return f"VartaError({self.code}): {self.message}"


class VartaClient:
    """Synchronous TLS-first client for VartaDB `/v1`."""

    def __init__(
        self,
        base_url: str,
        ca_cert_path: Optional[str] = None,
        timeout_seconds: float = 30.0,
        database: Optional[str] = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.token: Optional[str] = None
        self.database: Optional[str] = database

        ctx = ssl.create_default_context(cafile=ca_cert_path)
        try:
            ctx.minimum_version = ssl.TLSVersion.TLSv1_3
        except ValueError:
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        self._ssl_context = ctx

    def _request(
        self,
        method: str,
        path: str,
        body: Optional[Dict[str, Any]] = None,
        auth: bool = True,
    ) -> Any:
        headers: Dict[str, str] = {"Accept": "application/json"}
        data: Optional[bytes] = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(body).encode("utf-8")
        if self.database:
            headers["X-VartaDB-Database"] = self.database
        if auth:
            if not self.token:
                raise VartaError("UNAUTHENTICATED", "client is not logged in")
            headers["Authorization"] = f"Bearer {self.token}"

        req = urllib.request.Request(
            f"{self.base_url}{path}",
            data=data,
            headers=headers,
            method=method,
        )
        try:
            with urllib.request.urlopen(
                req, timeout=self.timeout_seconds, context=self._ssl_context
            ) as resp:
                raw = resp.read()
                if not raw:
                    return None
                ctype = resp.headers.get("Content-Type", "")
                if "application/json" in ctype:
                    return json.loads(raw.decode("utf-8"))
                return raw.decode("utf-8")
        except urllib.error.HTTPError as exc:
            raw_err = exc.read().decode("utf-8", errors="replace")
            try:
                parsed = json.loads(raw_err)
                raise VartaError(
                    code=parsed.get("code", "INTERNAL"),
                    message=parsed.get("message", raw_err),
                    request_id=parsed.get("request_id", ""),
                    status=exc.code,
                    sqlstate=parsed.get("sqlstate", ""),
                ) from exc
            except json.JSONDecodeError:
                raise VartaError("INTERNAL", raw_err, status=exc.code) from exc
        except (TimeoutError, socket.timeout) as exc:
            raise VartaError("DEADLINE_EXCEEDED", f"request timed out: {exc}") from exc
        except urllib.error.URLError as exc:
            if isinstance(exc.reason, (TimeoutError, socket.timeout)):
                raise VartaError(
                    "DEADLINE_EXCEEDED", f"request timed out: {exc.reason}"
                ) from exc
            raise VartaError("STORAGE_ERROR", f"transport error: {exc.reason}") from exc

    def health(self) -> Dict[str, Any]:
        return self._request("GET", "/v1/health", auth=False)

    def ready(self) -> Dict[str, Any]:
        return self._request("GET", "/v1/ready", auth=False)

    def capabilities(self) -> Dict[str, Any]:
        return self._request("GET", "/v1/capabilities", auth=False)

    def set_database(self, database: Optional[str]) -> None:
        self.database = database

    def metrics(self) -> str:
        return self._request("GET", "/v1/metrics", auth=False)

    def login(self, username: str, password: str) -> Dict[str, Any]:
        resp = self._request(
            "POST",
            "/v1/auth/login",
            body={"username": username, "password": password},
            auth=False,
        )
        self.token = resp["token"]
        return resp

    def logout(self) -> None:
        self._request("POST", "/v1/auth/logout")
        self.token = None

    def query(
        self,
        vql: str,
        params: Optional[Dict[str, Any]] = None,
        language: str = "vartaql",
        language_version: Optional[str] = None,
    ) -> Dict[str, Any]:
        if language not in ("vartaql", "sql"):
            raise VartaError("INVALID_QUERY", f"unsupported language '{language}'")
        body: Dict[str, Any] = {"vql": vql, "params": params or {}, "language": language}
        if language_version is not None:
            body["language_version"] = language_version
        return self._request("POST", "/v1/query", body=body)

    def supports_serializable_isolation(self) -> bool:
        return bool(self.capabilities().get("serializable_isolation", False))

    def begin_transaction(self, isolation_level: Optional[str] = None) -> str:
        body = {"isolation_level": isolation_level} if isolation_level is not None else None
        resp = self._request("POST", "/v1/transactions", body=body)
        return resp["transaction_id"]

    @staticmethod
    def is_serialization_failure(err: Exception) -> bool:
        return isinstance(err, VartaError) and (
            err.sqlstate == "40001" or err.code == "CONFLICT"
        )

    def run_serializable(self, fn, max_attempts: int = 4, isolation_level: str = "serializable"):
        last_err: Optional[Exception] = None
        for _ in range(max(1, max_attempts)):
            txn_id = self.begin_transaction(isolation_level=isolation_level)
            try:
                result = fn(txn_id)
                self.commit_transaction(txn_id)
                return result
            except Exception as exc:
                try:
                    self.rollback_transaction(txn_id)
                except Exception:
                    pass
                last_err = exc
                if not self.is_serialization_failure(exc):
                    raise
        assert last_err is not None
        raise last_err

    def txn_query(
        self,
        txn_id: str,
        vql: str,
        params: Optional[Dict[str, Any]] = None,
        language: str = "vartaql",
        language_version: Optional[str] = None,
    ) -> Dict[str, Any]:
        if language not in ("vartaql", "sql"):
            raise VartaError("INVALID_QUERY", f"unsupported language '{language}'")
        body: Dict[str, Any] = {"vql": vql, "params": params or {}, "language": language}
        if language_version is not None:
            body["language_version"] = language_version
        return self._request("POST", f"/v1/transactions/{txn_id}/query", body=body)

    def commit_transaction(
        self, txn_id: str, request_id: Optional[str] = None
    ) -> int:
        body = {"request_id": request_id} if request_id is not None else {}
        resp = self._request(
            "POST", f"/v1/transactions/{txn_id}/commit", body=body
        )
        return int(resp["commit_seq"])

    def rollback_transaction(self, txn_id: str) -> None:
        self._request("POST", f"/v1/transactions/{txn_id}/rollback")

    def lookup_request_id(self, request_id: str) -> Optional[int]:
        encoded = urllib.parse.quote(request_id, safe="")
        resp = self._request("GET", f"/v1/idempotency/{encoded}")
        return resp.get("commit_seq")

    def cdc_since(self, after_seq: int = 0, limit: int = 100) -> Dict[str, Any]:
        return self._request(
            "GET", f"/v1/cdc?after_seq={after_seq}&limit={limit}"
        )
