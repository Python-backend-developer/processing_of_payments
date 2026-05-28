import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


api_url = os.getenv("API_URL", "http://localhost:8000").rstrip("/")
api_key = os.getenv("API_KEY", "super-secret-api-key")
webhook_host = os.getenv("WEBHOOK_HOST", "0.0.0.0")
webhook_port = int(os.getenv("WEBHOOK_PORT", "9000"))
webhook_url = os.getenv("WEBHOOK_URL", f"http://localhost:{webhook_port}/webhook")

received_webhooks: list[dict] = []


class WebhookHandler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        content_length = int(self.headers.get("Content-Length", "0"))
        payload = json.loads(self.rfile.read(content_length))
        received_webhooks.append(payload)
        self.send_response(204)
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:
        return


def request_json(method: str, path: str, payload: dict | None = None, extra_headers: dict | None = None) -> dict:
    body = json.dumps(payload).encode() if payload is not None else None
    headers = {"X-API-Key": api_key, **(extra_headers or {})}
    if payload is not None:
        headers["Content-Type"] = "application/json"

    request = Request(f"{api_url}{path}", data=body, headers=headers, method=method)
    with urlopen(request, timeout=10) as response:
        return json.loads(response.read().decode())


def wait_for_api() -> None:
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            with urlopen(f"{api_url}/docs", timeout=5) as response:
                if response.status == 200:
                    return
        except (HTTPError, URLError, TimeoutError):
            time.sleep(2)
    raise RuntimeError("API did not become ready in time")


def wait_for_processed_payment(payment_id: str) -> dict:
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        payment = request_json("GET", f"/api/v1/payments/{payment_id}")
        if payment["processed_at"] is not None and received_webhooks:
            return payment
        time.sleep(2)
    raise RuntimeError("Payment was not processed or webhook was not delivered in time")


def main() -> None:
    server = ThreadingHTTPServer((webhook_host, webhook_port), WebhookHandler)
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()

    try:
        wait_for_api()
        create_response = request_json(
            "POST",
            "/api/v1/payments",
            {
                "amount": "100.00",
                "currency": "RUB",
                "description": "E2E payment",
                "metadata": {"source": "docker-compose-e2e"},
                "webhook_url": webhook_url,
            },
            {"Idempotency-Key": f"e2e-{int(time.time())}"},
        )

        payment = wait_for_processed_payment(create_response["payment_id"])
        webhook = received_webhooks[-1]

        assert payment["status"] in {"succeeded", "failed"}
        assert webhook["payment_id"] == create_response["payment_id"]
        assert webhook["status"] == payment["status"]
        print("E2E payment flow passed")
    finally:
        server.shutdown()


if __name__ == "__main__":
    main()
