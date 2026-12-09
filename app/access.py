import os
from secrets import compare_digest
from urllib.parse import urlsplit

from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPBasic

admin_login = HTTPBasic(auto_error=False, realm="Uley")


def authorized(token: str | None, expected: str) -> bool:
    return bool(expected and token and compare_digest(token.encode(), expected.encode()))


def require_operator(request: Request, credentials=Depends(admin_login)) -> None:
    expected = os.getenv("SWARM_ADMIN_TOKEN", "")
    if not expected:
        raise HTTPException(503, "Доступ оператора не настроен")
    bearer = request.headers.get("authorization", "")
    if authorized(bearer[7:] if bearer.lower().startswith("bearer ") else None, expected):
        return
    if credentials and authorized(credentials.password, expected) and credentials.username == "admin":
        origin = request.headers.get("origin")
        if origin and request.method not in {"GET", "HEAD", "OPTIONS"} and origin != os.getenv("SWARM_PUBLIC_ORIGIN"):
            try:
                allowed = urlsplit(origin).netloc.casefold() == request.url.netloc.casefold()
            except ValueError:
                allowed = False
            if not allowed:
                raise HTTPException(403, "Источник запроса не совпадает с адресом приложения")
        return
    raise HTTPException(401, "Требуется доступ оператора", headers={"WWW-Authenticate": 'Basic realm="Uley"'})


def require_ingest(request: Request) -> None:
    expected = os.getenv("SWARM_HERMES_TOKEN", "")
    if not expected:
        raise HTTPException(503, "Доступ Гермеса на запись не настроен")
    authorization = request.headers.get("authorization", "")
    if not authorized(authorization[7:] if authorization.lower().startswith("bearer ") else None, expected):
        raise HTTPException(401, "Требуется токен Гермеса", headers={"WWW-Authenticate": "Bearer"})
