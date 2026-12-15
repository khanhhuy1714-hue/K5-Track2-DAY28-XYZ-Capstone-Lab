"""Checkpoint probes using the running lab, with sanitized local evidence."""
from datetime import datetime, timezone
import json
import secrets

from acceptance import login
from lab import (
    AGENT, LANGFUSE, LITELLM, PROM, DOC_STEPS, STEPS, command, compose, env, eventually, pipeline,
    record, request, sql, states, step, values,
)

QDRANT = "http://127.0.0.1:28107"
A2A = "http://127.0.0.1:28111/"
CONNECT = "http://127.0.0.1:28115"


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def virtual_key(name):
    return compose("run", "--rm", "--no-deps", "-T", "--entrypoint", "cat", "init-llm-keys",
                   f"/keys/{name}/key", capture=True)


def checkpoint1():
    config = env()
    check(sql("SHOW wal_level") == "logical" and sql("SELECT count(*) FROM pg_extension WHERE extname='vector'") == "1",
          "Postgres thiếu logical WAL hoặc pgvector")
    unauthorized = request("GET", QDRANT + "/collections", accepted=(401, 403))
    check(unauthorized in (401, 403), "Qdrant thiếu bảo vệ bằng API key")
    request("GET", QDRANT + "/collections", headers={"api-key": config["QDRANT_API_KEY"]})
    request("GET", LITELLM + "/health/liveliness")
    payload = {"model": "llm", "messages": [{"role": "user", "content": "Chỉ trả lời: OK"}], "max_tokens": 32}
    check(request("POST", LITELLM + "/v1/chat/completions", payload, bearer="invalid", accepted=(401,)) == 401,
          "LiteLLM chấp nhận token sai")
    embed_key = virtual_key("embed")
    agent_key = virtual_key("agent")
    chat = request("POST", LITELLM + "/v1/chat/completions", payload, bearer=agent_key)
    check(chat["choices"][0]["message"]["content"], "Mô hình không trả nội dung")
    embedding = request("POST", LITELLM + "/v1/embeddings",
                        {"model": "embed", "input": "chính sách hạn mức"}, bearer=embed_key)
    dimension = len(embedding["data"][0]["embedding"])
    check(dimension == 384, "Sai chiều embedding")
    series = request("GET", LITELLM + "/metrics/", bearer=config["LITELLM_MASTER_KEY"])
    check("litellm_" in series, "Không thấy metrics LiteLLM")
    buckets = compose("logs", "--no-color", "init-buckets", capture=True)
    record("cp1-core.txt", {"postgres": "logical", "pgvector": True, "qdrant_unauthorized_status": unauthorized,
                           "litellm_chat": "ok", "model": values(".llm.env").get("LLM_MODEL"),
                           "embedding_dimensions": dimension, "litellm_metrics": True,
                           "buckets": [bucket for bucket in ("lake", "artifacts", "langfuse") if bucket in buckets]})


def checkpoint2_3():
    connector = request("GET", CONNECT + "/connectors/day28-postgres/status")
    check(connector["connector"]["state"] == "RUNNING" and all(task["state"] == "RUNNING" for task in connector["tasks"])
          and connector["tasks"], "Debezium chưa RUNNING")
    connector_topics = request("GET", CONNECT + "/connectors/day28-postgres/topics")
    topics = sorted(topic for topic in connector_topics["day28-postgres"]["topics"] if topic.startswith("vin."))
    check(len(topics) == 3, "Thiếu topic CDC")
    first = compose("exec", "-T", "pipeline", "python", "seed.py", capture=True)
    second = compose("exec", "-T", "pipeline", "python", "seed.py", capture=True)
    check(first == second, "Checksum seed không xác định")
    baseline_tables = pipeline("/tables")
    count = baseline_tables["bronze/cdc"]["rows"]
    check(count >= 2500, "Bronze chưa đủ snapshot tối thiểu")
    record("cp2-cdc.json", {"connector": connector["connector"]["state"], "topics": topics,
                           "seed_runs": [first, second], "bronze_rows": count})

    account = f"C-{int(secrets.token_hex(6), 16)}"
    run_id = "verify-" + secrets.token_hex(6)
    before = pipeline("/publication")["gold_version"]
    good = 225_000_000
    try:
        sql(f"INSERT INTO crm.accounts VALUES ('{account}','Khách CP3','Hà Nội','sme','active',{good},now())")

        def publish_new():
            for name in STEPS:
                step(name, run_id)
            response = pipeline(f"/facts/{account}")
            return response if response["credit_vnd"] == good else None

        published = eventually(publish_new)
        check(published["gold_version"] > before, "Gold không tăng version khi cập nhật CRM")
        step("bronze", run_id)
        count_before = pipeline("/tables")["bronze/cdc"]["rows"]
        step("bronze", run_id)
        step("bronze", run_id)
        count_after = pipeline("/tables")["bronze/cdc"]["rows"]
        check(count_before == count_after, "Replay Bronze thay đổi số dòng")
        sql(f"UPDATE crm.accounts SET credit_vnd=450000000, updated_at=now() WHERE id='{account}'")

        def reject():
            step("bronze", run_id)
            step("silver", run_id)
            return step("contract", run_id, accepted=(200, 422)) == 422

        eventually(reject)
        stopped = pipeline("/publication")["gold_version"]
        check(stopped == published["gold_version"], "Contract fail làm đổi bản công bố")
        failed_lineage = [item for item in pipeline("/lineage/events?limit=20")["events"]
                          if item["eventType"] == "FAIL" and item.get("airflow_run_id") == run_id]
        check(failed_lineage, "Thiếu OpenLineage FAIL cho lần kiểm contract")
        sql(f"UPDATE crm.accounts SET credit_vnd={good}, updated_at=now() WHERE id='{account}'")
        def republished():
            item = publish_new()
            return item if item and item["gold_version"] > stopped else None

        recovered = eventually(republished)
        sql(f"DELETE FROM crm.accounts WHERE id='{account}'")

        def deleted():
            for name in STEPS:
                step(name, run_id)
            return pipeline(f"/facts/{account}", accepted=(200, 404)) == 404

        eventually(deleted)
        lineage = [item for item in pipeline("/lineage/events?limit=30")["events"]
                   if item.get("airflow_run_id") == run_id]
        check(any(event["eventType"] == "COMPLETE" for event in lineage), "Thiếu OpenLineage COMPLETE")
        for name in DOC_STEPS:
            step(name, run_id)
        vector = request("POST", LITELLM + "/v1/embeddings",
                         {"model": "embed", "input": "Ai được phê duyệt hạn mức tín dụng?"},
                         bearer=virtual_key("embed"))["data"][0]["embedding"]
        result = request("POST", QDRANT + "/collections/docs/points/query", {
            "query": vector, "filter": {"must": [{"key": "min_role", "match": {"value": "viewer"}}]},
            "limit": 4, "with_payload": True,
        }, headers={"api-key": env()["QDRANT_API_KEY"]})["result"]
        docs = [point["payload"] for point in result["points"]]
        check(any(doc["category"] == "credit" for doc in docs), "Qdrant chưa tìm được chính sách tín dụng")
        record("cp3-lakehouse.json", {"gold_before": before, "gold_after_source": published["gold_version"],
                                     "bronze_replay_count": [count_before, count_after],
                                     "contract_status": 422, "gold_during_violation": stopped,
                                     "gold_after_recovery": recovered["gold_version"], "deleted_fact_status": 404,
                                     "lineage": [item["eventType"] for item in failed_lineage + lineage],
                                     "policy_docs": [doc["doc_id"] for doc in docs]})
    finally:
        sql(f"DELETE FROM crm.accounts WHERE id='{account}'")


def mcp(port, token, method, params=None, accepted=(200,)):
    body = {"jsonrpc": "2.0", "id": 1, "method": method}
    if params is not None:
        body["params"] = params
    return request("POST", f"http://127.0.0.1:{port}/mcp", body, bearer=token,
                   headers={"Accept": "application/json, text/event-stream", "MCP-Protocol-Version": "2025-03-26"},
                   accepted=accepted)


def checkpoint4_5():
    viewer, analyst = login("viewer"), login("analyst")
    denial = request("POST", AGENT + "/tools/call", {"tool": "read_erp", "args": {}}, bearer=viewer, accepted=(403,))
    blocked = mcp(28112, viewer, "tools/call", {"name": "read_erp", "arguments": {}})
    check(denial == 403 and blocked.get("result", {}).get("isError"), "MCP trực tiếp hoặc API không chặn viewer")
    listed = []
    for port in (28112, 28113, 28114):
        listed.extend(tool["name"] for tool in mcp(port, analyst, "tools/list")["result"]["tools"])
    check(len(listed) >= 8, "Thiếu MCP tools")
    account = sql("SELECT id FROM crm.accounts ORDER BY id LIMIT 1")
    marker = "verify-cp4-" + secrets.token_hex(8)
    arguments = {"account_id": account, "requested_vnd": 1_000_000, "reason": marker, "idempotency_key": marker}
    attempts = []
    for _ in range(2):
        result = mcp(28114, analyst, "tools/call", {"name": "create_credit_request", "arguments": arguments})["result"]
        attempts.append(result.get("structuredContent") or json.loads(result["content"][0]["text"]))
    check(attempts[0]["created"] and attempts[1]["idempotent_replay"] and
          attempts[0]["request_id"] == attempts[1]["request_id"], "MCP actions không đảm bảo idempotency")
    check(sql(f"SELECT count(*) FROM erp.credit_requests WHERE idempotency_key='{marker}'") == "1", "ERP ghi trùng")
    card = request("GET", A2A + ".well-known/agent-card.json")
    unauth = request("POST", A2A, {"jsonrpc": "2.0", "id": 1, "method": "message/send"}, accepted=(401,))
    check(card["skills"] and unauth == 401, "A2A thiếu agent card hoặc thiếu token check")
    record("cp4-tools.json", {"tools": sorted(listed), "backend_viewer_status": denial, "direct_mcp_viewer": "denied",
                             "action_rows": 1, "replay": True, "a2a_card": card["name"], "a2a_unauthorized_status": unauth})

    probe = request("GET", AGENT + "/sandbox/probe", bearer=analyst)
    cases = ("print(sum(range(1, 101)))",
             "import socket; socket.create_connection(('192.0.2.1', 443), 1)")
    safe, blocked = [request("POST", AGENT + "/tools/call", {"tool": "run_python", "args": {"code": item}},
                             bearer=analyst)["result"] for item in cases]
    check(safe["stdout"].strip() == "5050" and blocked["exit_code"] != 0 and blocked["stderr"],
          "Sandbox tham chiếu hoặc kiểm tra mạng thất bại")
    record("cp5-agent.json", {"probe": probe, "sandbox_calculation": 5050, "network_exit": blocked["exit_code"],
                             "runtime": safe["runtime"], "full_chat_suite": "make test"})


def checkpoint6():
    targets = request("GET", PROM + "/api/v1/targets")["data"]["activeTargets"]
    check(len(targets) == 10 and all(target["health"] == "up" for target in targets), "Prometheus chưa đạt 10/10")
    rules = request("GET", PROM + "/api/v1/rules")["data"]["groups"]
    request("GET", LANGFUSE + "/api/public/health")

    def alert(status):
        alerts = request("GET", PROM + "/api/v1/alerts")["data"]["alerts"]
        active = any(item["labels"].get("alertname") == "ScrapeDown" and item["labels"].get("job") == "pipeline"
                     and item["state"] == "firing" for item in alerts)
        return active == status

    compose("stop", "pipeline", capture=True)
    try:
        eventually(lambda: alert(True), seconds=125, interval=5)
    finally:
        compose("start", "pipeline", capture=True)
    eventually(lambda: alert(False), seconds=80, interval=3)
    record("cp6-observability.json", {"target_health": {target["labels"]["job"]: target["health"] for target in targets},
                                     "rules": [rule["name"] for group in rules for rule in group["rules"]],
                                     "alert": {"name": "ScrapeDown", "job": "pipeline", "fired": True, "cleared": True}})


def checkpoint7():
    results = states()
    machine = command("docker", "info", "--format", "{{.OSType}} {{.Architecture}} {{.NCPU}} {{.MemTotal}}", capture=True)
    running_ids = compose("ps", "-q", "--status", "running", capture=True).splitlines()
    check(running_ids, "Không có container đang chạy để đo RAM")
    resources = command("docker", "stats", "--no-stream", "--format", "{{.Name}} {{.MemUsage}}",
                        *running_ids, capture=True)
    running = {
        row["Service"]: row["Health"] or row["State"] for row in results if row["State"] == "running"
    }
    healthy = sum(status == "healthy" for status in running.values())
    evidence = {"docker_os_arch_cpus_memory_bytes": machine, "running": running, "long_lived_expected": 22,
                "long_lived_healthy": healthy, "memory": resources.splitlines(),
                "timestamp": datetime.now(timezone.utc).isoformat()}
    record("cp7-stack.json", evidence)
    check(healthy == 22, f"Đo được {healthy}/22 service healthy trong phiên hiện tại")


def verify(selected=None):
    probes = {"1": checkpoint1, "2-3": checkpoint2_3, "4-5": checkpoint4_5,
              "6": checkpoint6, "7": checkpoint7}
    failed = []
    for number in selected or probes:
        print(f"Đang kiểm CP{number}", flush=True)
        try:
            probes[number]()
        except Exception as error:
            failed.append(number)
            print(f"CP{number}: {error}", flush=True)
    if failed:
        raise SystemExit(1)
