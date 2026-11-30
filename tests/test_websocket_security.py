import asyncio
import getpass

import httpx
import websockets

from websockets.exceptions import InvalidStatus


BASE_URL = "http://127.0.0.1:3001"

WS_URL = (
    "ws://127.0.0.1:3001"
    "/api/v1/adwiser/ws/overview"
)

ALLOWED_ORIGIN = "http://localhost:5173"


async def test_connection(
    name,
    url,
    origin,
    token=None,
    should_connect=False
):

    headers = {}

    if token:
        headers["Cookie"] = f"adw_session={token}"

    try:

        async with websockets.connect(
            url,
            origin=origin,
            additional_headers=headers,
            open_timeout=10
        ):

            if should_connect:
                print(f"[PASS] {name}")
            else:
                print(f"[FAIL] {name}: Connection accepted")

    except InvalidStatus as error:

        status = error.response.status_code

        if not should_connect and status == 403:
            print(f"[PASS] {name}: HTTP 403")
        else:
            print(f"[FAIL] {name}: HTTP {status}")

    except Exception as error:

        print(f"[ERROR] {name}: {error}")


async def main():

    email = input("Email: ")
    password = getpass.getpass("Password: ")

    async with httpx.AsyncClient() as client:

        response = await client.post(
            f"{BASE_URL}/api/v1/adwiser/session",
            json={
                "email": email,
                "password": password
            },
            timeout=15
        )

        response.raise_for_status()

        token = client.cookies.get("adw_session")

        if not token:
            raise RuntimeError("Session cookie missing")

    print("\nAuthentication successful.")
    print("\n--- WebSocket Security Tests ---\n")

    await test_connection(
        "Valid authenticated connection",
        WS_URL,
        ALLOWED_ORIGIN,
        token,
        should_connect=True
    )

    await test_connection(
        "Missing session cookie",
        WS_URL,
        ALLOWED_ORIGIN
    )

    await test_connection(
        "Invalid session cookie",
        WS_URL,
        ALLOWED_ORIGIN,
        "x" * 43
    )

    await test_connection(
        "Unauthorized origin",
        WS_URL,
        "http://untrusted.example",
        token
    )

    await test_connection(
        "Missing origin",
        WS_URL,
        None,
        token
    )

    await test_connection(
        "Unsupported historical range",
        WS_URL + "?range=24h",
        ALLOWED_ORIGIN,
        token
    )

    await test_connection(
        "Unsupported query parameter",
        WS_URL + "?unexpected=true",
        ALLOWED_ORIGIN,
        token
    )

    print("\nSecurity testing completed.")


if __name__ == "__main__":
    asyncio.run(main())

