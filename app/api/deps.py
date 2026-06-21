import jwt
from dataclasses import dataclass
from typing import Optional
from fastapi import Header, HTTPException
from app.config import JWT_SECRET_KEY, JWT_ALGORITHM, ANALYTICS_API_KEY


@dataclass
class AuthenticatedUser:
    user_id: Optional[int]
    auth_method: str  # "jwt" or "api_key"


def verify_auth(
    authorization: str = Header(None),
    x_api_key: str = Header(None),
) -> AuthenticatedUser:
    # Priority 1: JWT Bearer token
    if authorization and authorization.startswith("Bearer "):
        token = authorization[7:]
        try:
            payload = jwt.decode(token, JWT_SECRET_KEY, algorithms=[JWT_ALGORITHM])
        except jwt.ExpiredSignatureError:
            raise HTTPException(status_code=401, detail="Token has expired")
        except jwt.InvalidTokenError:
            raise HTTPException(status_code=401, detail="Invalid token")

        if payload.get("token_type") != "access":
            raise HTTPException(status_code=401, detail="Invalid token type")

        user_id = payload.get("user_id")
        if user_id is None:
            raise HTTPException(status_code=401, detail="Invalid token: missing user_id")

        return AuthenticatedUser(user_id=user_id, auth_method="jwt")

    # Priority 2: API key (service-to-service)
    if x_api_key is not None:
        if x_api_key != ANALYTICS_API_KEY:
            raise HTTPException(status_code=401, detail="Unauthorized")
        return AuthenticatedUser(user_id=None, auth_method="api_key")

    # No auth provided
    raise HTTPException(
        status_code=401,
        detail="Authentication required: provide either Authorization: Bearer <token> or X-Api-Key header",
    )
