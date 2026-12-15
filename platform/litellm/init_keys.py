"""Provision only missing virtual keys and persist them outside Git."""
import json
import os
from pathlib import Path
from secrets import token_hex
import urllib.error
import urllib.request

BASE = "http://litellm:4000"
MASTER_KEY = os.environ["LITELLM_MASTER_KEY"]


def request(path, payload=None, key=MASTER_KEY):
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(
        BASE + path, data=data,
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=20) as response:
        return json.load(response)


def provision(name, models, budget):
    path = Path(f"/keys/{name}/key")
    if path.is_file():
        key = path.read_text().strip()
        try:
            request("/v1/models", key=key)
            return
        except urllib.error.HTTPError as error:
            if error.code not in (401, 403):
                raise RuntimeError(f"LiteLLM key validation failed (HTTP {error.code})") from None
    try:
        result = request("/key/generate", {
            "key_alias": f"day28-{name}-{token_hex(4)}", "models": models, "max_budget": budget,
        })
    except urllib.error.HTTPError as error:
        raise RuntimeError(f"LiteLLM key provisioning failed (HTTP {error.code})") from None
    temp = path.with_name("key.new")
    temp.write_text(result["key"] + "\n")
    temp.chmod(0o444)
    temp.replace(path)
    print(f"Provisioned virtual key for {name}")


if __name__ == "__main__":
    provision("agent", ["llm"], float(os.environ.get("AGENT_BUDGET_USD", "1.0")))
    provision("research", ["llm", "embed"], float(os.environ.get("RESEARCH_BUDGET_USD", "0.50")))
    provision("embed", ["embed"], 0.10)
