"""End-to-end demo client.

Creates a call, follows its WebSocket until the recording URL arrives,
then prints the final REST state and metrics.

    python scripts/demo.py [--base http://localhost:8000] [--key test-api-key-123]
"""
import argparse
import asyncio
import json

import httpx
import websockets


async def main(base: str, api_key: str) -> None:
    headers = {"Authorization": f"Bearer {api_key}"}
    async with httpx.AsyncClient(base_url=base, headers=headers) as client:
        resp = await client.post(
            "/calls",
            json={"from": "+15550100", "to": "+15550199", "metadata": {"demo": True}},
        )
        resp.raise_for_status()
        call = resp.json()
        print(f"created call {call['call_id']}")

        ws_url = f"{call['websocket_url']}?api_key={api_key}"
        async with websockets.connect(ws_url) as ws:
            async for raw in ws:
                message = json.loads(raw)
                print("ws:", message)
                if message.get("recording_url"):
                    break

        state = (await client.get(f"/calls/{call['call_id']}")).json()
        print("final state:", json.dumps(state, indent=2))
        metrics = (await client.get("/metrics")).json()
        print("metrics:", json.dumps(metrics, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://localhost:8000")
    parser.add_argument("--key", default="test-api-key-123")
    args = parser.parse_args()
    asyncio.run(main(args.base, args.key))
