import json
import sys
from pathlib import Path

assert sys.argv[1:] == ["app-server"]
expected = iter([
    ("initialize", {"userAgent": "fake-codex"}),
    ("account/read", {"account": {"type": "chatgpt", "email": "fixture@example.invalid", "planType": "plus"}}),
    ("account/rateLimits/read", {"rateLimits": {
        "primary": {"usedPercent": 61, "windowDurationMins": 10080, "resetsAt": 2117246400},
        "secondary": None,
    }}),
])

for line in sys.stdin:
    request = json.loads(line)
    if request.get("method") == "initialized":
        continue
    method, result = next(expected)
    assert request["method"] == method
    if method == "account/read":
        assert request["params"]["refreshToken"] is False
    # Unsolicited stdout notifications cannot be mistaken for the reply.
    print(json.dumps({"method": "fixture/notification", "params": {}}), flush=True)
    print(json.dumps({"id": request["id"], "result": result}), flush=True)
    if method == "account/rateLimits/read":
        with Path(__file__).with_name("calls").open("a") as calls:
            calls.write("codex\n")
        break
