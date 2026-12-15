"""Отправляет ограниченную серию обычных заказов в учебный TechShop."""

import argparse
import json
from urllib.request import Request, urlopen


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8084")
    parser.add_argument("--count", type=int, default=1)
    parser.add_argument("--product", default="pulse-75")
    args = parser.parse_args()
    if not 1 <= args.count <= 30:
        parser.error("--count должен быть от 1 до 30")

    request = Request(
        args.url.rstrip("/") + "/orders", method="POST",
        headers={"Content-Type": "application/json"}, data=json.dumps({"product_id": args.product}).encode(),
    )
    for _ in range(args.count):
        with urlopen(request, timeout=10) as response:
            order = json.load(response)
        print(json.dumps({"order_id": order["order_id"], **order["kafka"]}), flush=True)


if __name__ == "__main__":
    main()
