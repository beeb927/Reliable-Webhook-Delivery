import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os

secret = os.environ["WEBHOOK_SECRET"].encode()
attempts = {}


class Receiver(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/webhooks":
            self.send_error(404)
            return
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        delivery_id = self.headers.get("X-Webhook-Id", "")
        signature = self.headers.get("X-Webhook-Signature", "")
        signed = delivery_id.encode() + b"." + body
        expected = "sha256=" + hmac.new(secret, signed, hashlib.sha256).hexdigest()
        if not delivery_id or not hmac.compare_digest(signature, expected):
            self.send_error(401)
            return

        mode = json.loads(body).get("demoMode")
        if mode == "fail":
            status = 503
        elif mode == "reject":
            status = 400
        else:
            attempts[delivery_id] = attempts.get(delivery_id, 0) + 1
            status = 503 if mode == "retry" and attempts[delivery_id] < 3 else 204
        print(f"delivery={delivery_id} status={status}")
        self.send_response(status)
        self.end_headers()


if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 8090), Receiver).serve_forever()
