import asyncio
import json
import time
import getpass

import httpx
import websockets


BASE_URL = "http://127.0.0.1:3001"

WS_URL = (
    "ws://127.0.0.1:3001"
    "/api/v1/adwiser/ws/overview"
    "?range=live"
)

ORIGIN = "http://localhost:5173"


async def main():

    email = input("Email: ")
    password = getpass.getpass("Password: ")

    # Step 1: Authenticate using REST API

    async with httpx.AsyncClient() as client:

        response = await client.post(
            f"{BASE_URL}/api/v1/adwiser/session",
            json={
                "email": email,
                "password": password
            },
            timeout=15
        )

        print("\nLogin status:", response.status_code)

        if response.status_code != 200:

            print("Authentication failed.")
            return

        token = client.cookies.get("adw_session")

        if not token:

            print("Session cookie not received.")
            return

        print("Authentication successful.")
        print("Session cookie received.")

        session = response.json()

        print(
            "Permissions:",
            session.get("permissions", [])
        )

    # Step 2: Connect to WebSocket

    print("\nConnecting to WebSocket...")

    async with websockets.connect(
        WS_URL,
        origin=ORIGIN,
        additional_headers={
            "Cookie": f"adw_session={token}"
        },
        open_timeout=10,
        max_size=10 * 1024 * 1024
    ) as websocket:

        print("WebSocket connected successfully.")

        previous = None
        count = 0
        intervals = []

        # Step 3: Receive 10 snapshots

        while count < 10:

            raw = await asyncio.wait_for(
                websocket.recv(),
                timeout=30
            )

            now = time.monotonic()

            message = json.loads(raw)

            if message.get("type") != "snapshot":

                print("Server message:", message)
                break

            count += 1

            payload = message["payload"]
            meta = payload["meta"]
            data = payload["data"]

            size = len(raw.encode("utf-8")) / 1024

            print(f"\n--- Snapshot {count} ---")

            print("Type:", message["type"])

            print(
                "Generated at:",
                meta.get("generatedAt")
            )

            print(
                "Refresh interval:",
                meta.get("refreshS"),
                "seconds"
            )
            print(
                "Aggregation bucket:",
                meta["window"]["bucketS"],
                "seconds"
            )

            print(
                "User role:",
                meta["user"]["role"]
            )

            print(
                "User email:",
                meta["user"]["email"]
            ) 

            print(
                "Message size:",
                round(size, 2),
                "KB"
            )

            print(
                "KPIs:",
                len(data.get("kpis", []))
            )

            if previous is not None:

                interval = now - previous

                intervals.append(interval)

                print(
                    "Actual interval:",
                    round(interval, 3),
                    "seconds"
                )

            previous = now

        # Step 4: Print test summary

        print("\n--- TEST SUMMARY ---")

        print("Snapshots received:", count)

        if intervals:

            print(
                "Average interval:",
                round(
                    sum(intervals) / len(intervals),
                    3
                ),
                "seconds"
            )

            print(
                "Minimum interval:",
                round(min(intervals), 3),
                "seconds"
            )

            print(
                "Maximum interval:",
                round(max(intervals), 3),
                "seconds"
            )

        if count == 10:
            print("WebSocket test PASSED.")
        else:
            print("WebSocket test incomplete.")

    print("\nWebSocket connection closed.")


if __name__ == "__main__":

    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        print("\nTest stopped.")

    except Exception as error:
        print("\nTest failed:", error)
