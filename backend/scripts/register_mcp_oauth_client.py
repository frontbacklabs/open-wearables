"""Run once per environment. Pipe stdout directly to secure credential storage."""

import argparse
import json

import httpx

SERVERS = {
    "coros": ("https://mcpus.coros.com/connect/register", "mcp.tools offline_access"),  # fork-provider: coros
    "orion_sleep": ("https://mcp.orionsleep.com/oauth/register", "orion:mcp"),
    "eight_sleep": ("https://auth-api.8slp.net/v1/oauth/register", "read_sleep read_device"),
}


def register(provider: str, redirect_uri: str) -> dict[str, str]:
    endpoint, scope = SERVERS[provider]
    metadata = dict(
        client_name="Ren",
        redirect_uris=[redirect_uri],
        grant_types=["authorization_code", "refresh_token"],
        response_types=["code"],
        scope=scope,
    )
    for method in ("client_secret_post", "none"):
        response = httpx.post(endpoint, json={**metadata, "token_endpoint_auth_method": method}, timeout=30)
        if response.status_code in (400, 422) and method == "client_secret_post":
            continue
        response.raise_for_status()
        result = response.json()
        auth = result.get("token_endpoint_auth_method", method)
        if auth not in ("client_secret_post", "none") or not result.get("client_id"):
            raise ValueError("Unexpected registration response")
        return {
            "client_id": result["client_id"],
            "client_secret": result["client_secret"] if auth == "client_secret_post" else "",
        }
    raise ValueError("Registration failed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("provider", choices=SERVERS)
    parser.add_argument("--redirect-uri", required=True)
    args = parser.parse_args()
    print(json.dumps(register(args.provider, args.redirect_uri)))
