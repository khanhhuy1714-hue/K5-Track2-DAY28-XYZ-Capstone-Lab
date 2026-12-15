"""Cross-platform setup and checkpoint entry points for the lab."""
from datetime import datetime, timezone
import argparse
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
os.chdir(ROOT)
COMPOSE = ["docker", "compose", "--progress", "plain", "-f", "compose.yaml"]
for extra in ("data/compose.yaml", "apps/compose.yaml"):
    if Path(extra).exists():
        COMPOSE.extend(["-f", extra])
if os.environ.get("DAY28_COMPACT_EMBEDDING") == "1":
    COMPOSE.extend(["-f", "platform/embedding-compact.yaml"])
EXAMPLE = Path(".env.example")
EVIDENCE = Path("evidence")
PIPE = "http://127.0.0.1:28116"
AGENT = "http://127.0.0.1:28101"
LITELLM = "http://127.0.0.1:28108"
LANGFUSE = "http://127.0.0.1:28109"
PROM = "http://127.0.0.1:28106"
MODEL_REV = "e8f8c211226b894fcb81acc59f3b34ba3efd5f42"
MODEL_URL = f"https://huggingface.co/sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2/resolve/{MODEL_REV}/"
MODEL_FILES = (
    "config.json", "model.safetensors", "tokenizer.json", "tokenizer_config.json", "special_tokens_map.json",
    "sentencepiece.bpe.model", "sentence_bert_config.json", "config_sentence_transformers.json",
    "1_Pooling/config.json", "modules.json",
)
NONSECRET = {"DATA_SEED", "SANDBOX_RUNTIME", "AGENT_BUDGET_USD", "RESEARCH_BUDGET_USD"}
PREFIXES = {"LITELLM_MASTER_KEY": "sk-", "LANGFUSE_SECRET_KEY": "sk-lf-", "LANGFUSE_PUBLIC_KEY": "pk-lf-"}
STEPS = ("bronze", "silver", "contract", "gold", "publish")
DOC_STEPS = ("docs_bronze", "docs_silver", "docs_contract", "docs_embed")


def values(path):
    file = Path(path)
    if not file.exists():
        return {}
    return {name.strip(): value.strip().strip('"').strip("'")
            for line in file.read_text(encoding="utf-8-sig").splitlines()
            if line.strip() and not line.lstrip().startswith("#") and "=" in line
            for name, value in [line.split("=", 1)]}


def env():
    return values(".env")


def init_env():
    existing = env()
    desired = values(EXAMPLE)
    missing = {key: (value if key in NONSECRET else PREFIXES.get(key, "") + secrets.token_hex(32))
               for key, value in desired.items() if not existing.get(key)}
    if missing:
        existing.update(missing)
        path = Path(".env")
        temporary = path.with_suffix(".env.new")
        with open(temporary, "w", encoding="utf-8") as file:
            file.write("".join(f"{key}={value}\n" for key, value in existing.items()))
        temporary.chmod(0o600)
        temporary.replace(path)
        print(f"Đã bổ sung {len(missing)} mục cấu hình local trong .env")
    if not Path(".llm.env").exists():
        fd = os.open(".llm.env", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as file:
            file.write("# Chỉ LiteLLM đọc cấu hình này.\nLLM_MODEL=\nLLM_API_KEY=\n")
        print("Đã tạo .llm.env. Điền LLM_MODEL và LLM_API_KEY trước khi make up.")


def fetch_models():
    root = Path("models/embedding")
    files = {name: name for name in MODEL_FILES}
    if os.environ.get("DAY28_COMPACT_EMBEDDING") == "1":
        files["onnx/model.onnx"] = "onnx/model_quint8_avx2.onnx"
    for local_name, name in files.items():
        destination = root / local_name
        if destination.is_file() and destination.stat().st_size:
            continue
        destination.parent.mkdir(parents=True, exist_ok=True)
        partial = destination.with_suffix(destination.suffix + ".part")
        print(f"Tải embedding: {name}", flush=True)
        with urlopen(MODEL_URL + name, timeout=90) as source, partial.open("wb") as output:
            shutil.copyfileobj(source, output)
        partial.replace(destination)


def command(*arguments, capture=False):
    result = subprocess.run(arguments, check=True, encoding="utf-8", errors="replace",
                            stdout=subprocess.PIPE if capture else None)
    return result.stdout.strip() if capture else None


def compose(*arguments, capture=False):
    return command(*COMPOSE, *arguments, capture=capture)


def request(method, url, payload=None, bearer=None, headers=None, accepted=(200,), timeout=90):
    body = None if payload is None else json.dumps(payload).encode()
    fields = {"Content-Type": "application/json", **(headers or {})}
    if bearer:
        fields["Authorization"] = "Bearer " + bearer
    req = Request(url, data=body, headers=fields, method=method)
    try:
        response = urlopen(req, timeout=timeout)
    except HTTPError as error:
        response = error
    with response:
        if response.status not in accepted:
            raise RuntimeError(f"{method} {url} returned {response.status}")
        if response.status >= 400:
            return response.status
        if "json" in response.headers.get("Content-Type", ""):
            return json.load(response)
        return response.read().decode()


def eventually(function, seconds=180, interval=4):
    deadline = time.monotonic() + seconds
    error_type = "not ready"
    while time.monotonic() <= deadline:
        try:
            if result := function():
                return result
        except (RuntimeError, OSError) as error:
            error_type = str(error) if isinstance(error, RuntimeError) else type(error).__name__
        time.sleep(interval)
    raise RuntimeError(f"Quá thời gian chờ ({error_type})")


def pipeline(path, payload=None, accepted=(200,)):
    return request("POST" if payload is not None else "GET", PIPE + path, payload,
                   bearer=env()["PIPELINE_TOKEN"], accepted=accepted, timeout=480)


def step(path, run_id, accepted=(200,)):
    return pipeline("/steps/" + path, {"airflow_run_id": run_id}, accepted=accepted)


def sql(query):
    return compose("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "capstone",
                   "-X", "-v", "ON_ERROR_STOP=1", "-Atc", query, capture=True)


def record(name, values_to_save):
    EVIDENCE.mkdir(exist_ok=True)
    path = EVIDENCE / name
    payload = {"observed_at_utc": datetime.now(timezone.utc).isoformat(), **values_to_save}
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(path.as_posix())


def bootstrap_data():
    run_id = "make-up-" + secrets.token_hex(6)

    def ready():
        step("bronze", run_id)
        snapshot = pipeline("/tables").get("bronze/cdc", {}).get("rows", 0)
        return snapshot >= 2500

    eventually(ready, seconds=180)
    for name in STEPS[1:] + DOC_STEPS:
        step(name, run_id)


def states():
    raw = compose("ps", "--all", "--format", "json", capture=True)
    if raw.startswith("["):
        return json.loads(raw)
    return [json.loads(line) for line in raw.splitlines() if line]


def wait_services():
    desired = set(compose("config", "--services", capture=True).splitlines())
    one_shots = {"init-buckets", "init-llm-keys", "seed-source", "register-cdc", "airflow-init"} & desired

    def ready():
        current = {service["Service"]: service for service in states()}
        for name, item in current.items():
            if name not in desired:
                continue
            if item["Health"] == "unhealthy" or (item["State"] == "exited" and
                                                  (item["ExitCode"] != 0 or name not in one_shots)):
                raise SystemExit(f"Service {name}: {item['State']} {item['Health']} exit={item['ExitCode']}")
        return all(current.get(name, {}).get("State") == "exited" for name in one_shots) and all(
            current.get(name, {}).get("State") == "running" and
            current[name].get("Health", "") in ("", "healthy") for name in desired - one_shots)

    eventually(ready, seconds=420)


def up():
    init_env()
    missing = [key for key in ("LLM_MODEL", "LLM_API_KEY") if not values(".llm.env").get(key)]
    if missing:
        raise SystemExit("Điền cấu hình mô hình thật trong .llm.env trước khi chạy make up")
    fetch_models()
    if Path("apps/compose.yaml").exists():
        try:
            command("docker", "image", "inspect", "python:3.12-slim", capture=True)
        except subprocess.CalledProcessError:
            command("docker", "pull", "python:3.12-slim")
    targets = ["minio"]
    if Path("data/compose.yaml").exists():
        targets.append("pipeline")
    if Path("apps/compose.yaml").exists():
        targets.append("agent-api")
    for target in targets:
        compose("build", target)
    compose("up", "-d", "--no-build")
    wait_services()
    if Path("data/compose.yaml").exists():
        bootstrap_data()
    compose("ps")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("task", choices=("init-env", "models", "up", "verify", "stop", "status"))
    parser.add_argument("--checkpoint", action="append", choices=("1", "2-3", "4-5", "6", "7"))
    args = parser.parse_args()
    task = args.task
    if task == "verify":
        from verify import verify
        verify(args.checkpoint)
    elif task in ("stop", "status"):
        compose("stop" if task == "stop" else "ps")
    else:
        {"init-env": init_env, "models": fetch_models, "up": up}[task]()


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, URLError, subprocess.CalledProcessError) as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(1) from None
