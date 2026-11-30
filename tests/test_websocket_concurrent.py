import asyncio
import json
import time
import getpass
import statistics

import httpx
import websockets


BASE_URL = "http://127.0.0.1:3001"

WS_URL = (
    "ws://127.0.0.1:3001"
    "/api/v1/adwiser/ws/overview"
    "?range=live"
)

ORIGIN = "http://localhost:5173"


async def test_client(client_id, token, duration):

    count = 0
    duplicates = 0
    unavailable = 0
    intervals = []
    generated_times = set()
    total_bytes = 0
    previous = None

    async with websockets.connect(
        WS_URL,
        origin=ORIGIN,
        additional_headers={
            "Cookie": f"adw_session={token}"
        },
        open_timeout=10,
        max_size=10 * 1024 * 1024
    ) as ws:

        print(f"Client {client_id}: Connected")

        deadline = time.monotonic() + duration

        while time.monotonic() < deadline:

            remaining = deadline - time.monotonic()

            try:

                raw = await asyncio.wait_for(
                    ws.recv(),
                    timeout=remaining
                )

            except asyncio.TimeoutError:
                break

            now = time.monotonic()
            message = json.loads(raw)

            if message.get("type") != "snapshot":

                unavailable += 1
                continue

            generated_at = (
                message["payload"]
                ["meta"]["generatedAt"]
            )

            if generated_at in generated_times:
                duplicates += 1

            generated_times.add(generated_at)

            count += 1

            total_bytes += len(raw.encode("utf-8"))

            if previous is not None:

                intervals.append(now - previous)

            previous = now

    return {
        "client_id": client_id,
        "snapshots": count,
        "duplicates": duplicates,
        "unavailable": unavailable,
        "intervals": intervals,
        "generated_times": generated_times,
        "bytes": total_bytes
    }


async def main():

    email = input("Email: ")

    password = getpass.getpass("Password: ")

    clients = int(
        input("Number of clients: ")
    )

    duration = int(
        input("Test duration in seconds: ")
    )

    if clients < 1 or duration < 1:
        raise ValueError("Use positive values.")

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
            raise RuntimeError("Session cookie missing.")

    print("\nAuthentication successful.")

    print(f"Starting {clients} WebSocket clients...")

    started = time.monotonic()

    results = await asyncio.gather(
        *[
            test_client(i + 1, token, duration)
            for i in range(clients)
        ],
        return_exceptions=True
    )

    elapsed = time.monotonic() - started

    successful = []
    failed = 0

    for result in results:

        if isinstance(result, BaseException):

            failed += 1
            print("Client error:", result)

        else:

            successful.append(result)

    total_snapshots = sum(
        r["snapshots"] for r in successful
    )

    total_duplicates = sum(
        r["duplicates"] for r in successful
    )

    total_unavailable = sum(
        r["unavailable"] for r in successful
    )

    total_bytes = sum(
        r["bytes"] for r in successful
    )

    all_intervals = [
        interval
        for r in successful
        for interval in r["intervals"]
    ]

    unique_snapshots = set()

    for result in successful:

        unique_snapshots.update(
            result["generated_times"]
        )

    print("\n========== TEST SUMMARY ==========")

    print("Requested clients:", clients)
    print("Completed clients:", len(successful))
    print("Failed clients:", failed)

    print("Duration:", round(elapsed, 2), "seconds")

    print("Total snapshots:", total_snapshots)

    print("Unique generated timestamps:",
          len(unique_snapshots))

    print("Duplicate deliveries:", total_duplicates)

    print("Unavailable messages:", total_unavailable)

    print(
        "Total payload:",
        round(total_bytes / 1024 / 1024, 2),
        "MiB"
    )

    if all_intervals:

        print(
            "Average interval:",
            round(statistics.mean(all_intervals), 3),
            "seconds"
        )

        print(
            "Minimum interval:",
            round(min(all_intervals), 3),
            "seconds"
        )

        print(
            "Maximum interval:",
            round(max(all_intervals), 3),
            "seconds"
        )

    if unique_snapshots:

        print(
            "Snapshot sharing ratio:",
            round(
                total_snapshots / len(unique_snapshots),
                2
            )
        )

    print("\nPer-client results:")

    for result in successful:

        print(
            f"Client {result['client_id']}: "
            f"{result['snapshots']} snapshots, "
            f"{result['duplicates']} duplicates, "
            f"{result['unavailable']} unavailable"
        )


if __name__ == "__main__":

    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        print("\nTest stopped.")

