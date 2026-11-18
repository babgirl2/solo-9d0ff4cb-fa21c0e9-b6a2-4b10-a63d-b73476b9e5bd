"""单节点清查 / 隔离专项自测。

覆盖：
- 平台外加载形成账外占用 -> 清查发现并隔离 -> 账本预留与已有副本不变
- 清查失败（失联/503）即隔离；隔离期间新部署与重试都不得分配到该节点
- 只有再次清查确认可达且无账外占用才能解除隔离
- 并发清查交错：旧的“干净”结果不能解除较新的隔离；旧的“账外”结果不能覆盖较新的干净结论
- 演练用账外加载/卸载代理端点

运行：
  PYTHONPATH=/tmp/pylibs PLATFORM_DB=/tmp/platform-test-audit/test.db \
  python3 -m pytest tests/test_audit.py -v
"""
from __future__ import annotations

import asyncio
import os
import uuid

import httpx
import pytest

TEST_DIR = f"/tmp/platform-audit-{uuid.uuid4().hex[:8]}"
# 每个用例使用独立 DB 文件：模块级 sqlite 连接是单例，删文件重建会让旧连接
# 指向失效 inode；唯一文件名可保证与 test_platform.py 及各用例之间完全隔离
os.environ["PLATFORM_DB"] = os.path.join(TEST_DIR, "audit.db")
os.environ.setdefault("PLATFORM_NODES",
                      "node-a|模拟节点A|http://testnode-a:9001|8192,"
                      "node-b|模拟节点B|http://testnode-b:9002|8192")
os.environ.setdefault("NODE_CALL_TIMEOUT", "1.0")
os.environ.setdefault("LOAD_TIMEOUT", "4")
os.environ.setdefault("POLL_INTERVAL", "0.2")
os.environ.setdefault("HEALTH_INTERVAL", "3600")

from app.main import app as platform_app          # noqa: E402
from app import config, service                    # noqa: E402
from app import node_client                        # noqa: E402
from node import simulator                         # noqa: E402


class RoutingTransport(httpx.AsyncBaseTransport):
    def __init__(self, sim_a, sim_b):
        self._a = httpx.ASGITransport(app=sim_a)
        self._b = httpx.ASGITransport(app=sim_b)
        self._p = httpx.ASGITransport(app=platform_app)
        self.app = sim_a  # 便于测试直接检查模拟器内部状态

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host
        if host == "testnode-a":
            return await self._a.handle_async_request(request)
        if host == "testnode-b":
            return await self._b.handle_async_request(request)
        return await self._p.handle_async_request(request)


@pytest.fixture
async def client():
    # 每个用例独立 DB 文件并重置连接单例，杜绝跨用例/跨文件状态残留
    from app import db as db_mod
    db_path = os.path.join(TEST_DIR, f"audit-{uuid.uuid4().hex[:8]}.db")
    config.DB_PATH = db_path
    db_mod._conn = None
    os.makedirs(TEST_DIR, exist_ok=True)
    sim_a = simulator.create_app("node-a", "模拟节点A", 8192, 0.2, 0.1,
                                 unreachable_sleep=0)
    sim_b = simulator.create_app("node-b", "模拟节点B", 8192, 0.2, 0.1,
                                 unreachable_sleep=0)
    transport = RoutingTransport(sim_a, sim_b)
    async with httpx.AsyncClient(base_url="http://platform", transport=transport,
                                 timeout=10) as c:
        service.init_db()
        await node_client.close()
        node_client._client = httpx.AsyncClient(
            base_url="http://platform", transport=transport, timeout=1.0
        )
        async def poll_loop():
            while True:
                await service.poll_loading()
                await service.poll_releasing()
                await asyncio.sleep(0.2)
        poller = asyncio.create_task(poll_loop())
        yield c
        poller.cancel()
    await node_client.close()


def get_node(book, nid):
    return next(n for n in book if n["node_id"] == nid)


async def wait_dep(client, dep_id, statuses, timeout=12.0):
    deadline = asyncio.get_event_loop().time() + timeout
    last = None
    while asyncio.get_event_loop().time() < deadline:
        last = (await client.get(f"/api/deployments/{dep_id}")).json()
        if last["status"] in statuses:
            return last
        await asyncio.sleep(0.2)
    raise AssertionError(f"部署未进入 {statuses}，最后 {last['status']}/{last['reason']}")


# ---------------------------------------------------------------- 1. 账外发现 -> 隔离 -> 清理 -> 解除
@pytest.mark.asyncio
async def test_01_offbook_replica_detected_and_quarantined_then_lifted(client):
    # 先有一个正常平台部署：node-a 上有平台登记的预留
    r = await client.post("/api/deployments", json={
        "model_name": "svc", "mem_per_replica_mb": 2048, "replica_count": 1})
    dep_id = r.json()["id"]
    dep = await wait_dep(client, dep_id, {"AVAILABLE"})
    platform_rid = dep["replicas"][0]["id"]
    assert dep["replicas"][0]["node_id"] == "node-a"

    # 初始无隔离
    book = (await client.get("/api/nodes")).json()
    assert get_node(book, "node-a")["quarantined"] is False

    # 平台外作业直接在 node-a 加载模型（平台账本不知情）
    r = await client.post("/api/nodes/node-a/external-load", json={
        "replica": "ext-shadow-1", "model": "shadow", "mem_mb": 1024})
    assert r.status_code == 201 or r.status_code == 200, r.text
    # 账本仍只显示平台预留的 2048，对外显空闲
    book = (await client.get("/api/nodes")).json()
    na = get_node(book, "node-a")
    assert na["used_mb"] == 2048

    # 清查：必须发现账外副本并隔离
    r = await client.post("/api/nodes/node-a/audit")
    assert r.status_code == 200, r.text
    rep = r.json()
    assert rep["status"] == "OFFBOOK"
    assert rep["quarantined"] is True and rep["quarantine_entered"] is True
    off = {x["replica"]: x for x in rep["off_book_replicas"]}
    assert "ext-shadow-1" in off and off["ext-shadow-1"]["mem_mb"] == 1024
    # 平台自己的副本不在账外清单里
    assert platform_rid not in off
    assert platform_rid in rep["reserved_replica_ids"]

    # 隔离状态持久化在账本接口可见；已有副本与预留不变
    book = (await client.get("/api/nodes")).json()
    na = get_node(book, "node-a")
    assert na["quarantined"] is True
    assert na["used_mb"] == 2048  # 预留金额未被改动
    assert any(x["replica"] == "ext-shadow-1" for x in na["off_book_replicas"])
    dep2 = (await client.get(f"/api/deployments/{dep_id}")).json()
    assert all(x["status"] == "LOADED" for x in dep2["replicas"])

    # 未清理前再次清查：仍然隔离，不算“新进入”
    r = await client.post("/api/nodes/node-a/audit")
    again = r.json()
    assert again["status"] == "OFFBOOK" and again["quarantined"] is True
    assert again["quarantine_entered"] is False

    # 通知节点卸载账外副本，等待节点侧真正移除
    r = await client.post("/api/nodes/node-a/external-unload",
                          json={"replica": "ext-shadow-1"})
    assert r.status_code == 200, r.text
    deadline = asyncio.get_event_loop().time() + 5
    while asyncio.get_event_loop().time() < deadline:
        state = client._transport.app.state.replicas
        if "ext-shadow-1" not in state:
            break
        await asyncio.sleep(0.1)
    assert "ext-shadow-1" not in client._transport.app.state.replicas

    # 再次清查：可达且无账外 -> 解除隔离
    r = await client.post("/api/nodes/node-a/audit")
    clean = r.json()
    assert clean["status"] == "CLEAN"
    assert clean["quarantined"] is False and clean["quarantine_lifted"] is True
    book = (await client.get("/api/nodes")).json()
    assert get_node(book, "node-a")["quarantined"] is False


# ---------------------------------------------------------------- 2. 清查失败即隔离
@pytest.mark.asyncio
async def test_02_audit_failure_quarantines_node(client):
    # 数据面故障（503）：清查请求被显式拒绝
    await client.post("/api/nodes/node-b/control", json={"mode": "fail"})
    r = await client.post("/api/nodes/node-b/audit")
    rep = r.json()
    assert rep["status"] == "FAILED" and rep["quarantined"] is True
    book = (await client.get("/api/nodes")).json()
    assert get_node(book, "node-b")["quarantined"] is True

    # 故障未恢复时反复清查，不能解除
    r = await client.post("/api/nodes/node-b/audit")
    assert r.json()["status"] == "FAILED" and r.json()["quarantined"] is True

    # 失联（传输层超时/连接异常）同样隔离
    await client.post("/api/nodes/node-b/control", json={"mode": "unreachable"})
    r = await client.post("/api/nodes/node-b/audit")
    rep = r.json()
    assert rep["status"] == "FAILED" and rep["quarantined"] is True
    assert "不可达" in rep["note"] or "超时" in rep["note"] or "连接" in rep["note"]

    # 恢复后清查通过才解除
    await client.post("/api/nodes/node-b/control", json={"mode": "normal"})
    r = await client.post("/api/nodes/node-b/audit")
    clean = r.json()
    assert clean["status"] == "CLEAN" and clean["quarantined"] is False
    assert clean["quarantine_lifted"] is True


# ---------------------------------------------------------------- 3. 隔离后新部署与重试都不可绕过
@pytest.mark.asyncio
async def test_03_quarantine_blocks_new_deployment_and_retry(client):
    # node-a 制造账外并隔离
    await client.post("/api/nodes/node-a/external-load", json={
        "replica": "ext-block", "model": "shadow", "mem_mb": 512})
    rep = (await client.post("/api/nodes/node-a/audit")).json()
    assert rep["quarantined"] is True

    # 单副本部署只能落在未隔离的 node-b（按剩余显存两者相同，排序后原本优先 node-a）
    r = await client.post("/api/deployments", json={
        "model_name": "only-b", "mem_per_replica_mb": 1024, "replica_count": 1})
    assert r.status_code == 201, r.text
    dep_id = r.json()["id"]
    dep = await wait_dep(client, dep_id, {"AVAILABLE"})
    assert {x["node_id"] for x in dep["replicas"]} == {"node-b"}

    # 双副本需要两台未隔离节点 -> 直接 409，提交无法绕过隔离
    r = await client.post("/api/deployments", json={
        "model_name": "need-two", "mem_per_replica_mb": 1024, "replica_count": 2})
    assert r.status_code == 409
    assert "隔离" in r.json()["detail"]

    # 让 node-b 上的部署失败后重试：隔离仍在，重试同样不能选 node-a。
    # 先解除不了（账外还在），直接对 node-b 制造一次失败部署再重试
    await client.post("/api/nodes/node-b/control", json={"load_fail": True})
    r = await client.post("/api/deployments", json={
        "model_name": "retry-me", "mem_per_replica_mb": 700, "replica_count": 1})
    f_id = r.json()["id"]
    f_dep = await wait_dep(client, f_id, {"FAILED"})
    assert f_dep["replicas"][0]["node_id"] == "node-b"
    await client.post("/api/nodes/node-b/control",
                      json={"load_fail": False, "mode": "normal"})
    r = await client.post(f"/api/deployments/{f_id}/retry")
    assert r.status_code == 200, r.text
    dep = await wait_dep(client, f_id, {"AVAILABLE"})
    assert {x["node_id"] for x in dep["replicas"] if x["epoch"] == 2} == {"node-b"}

    # 两台都隔离时任何新部署都被拒
    await client.post("/api/nodes/node-b/external-load", json={
        "replica": "ext-b", "model": "shadow", "mem_mb": 256})
    assert (await client.post("/api/nodes/node-b/audit")).json()["quarantined"] is True
    r = await client.post("/api/deployments", json={
        "model_name": "no-node", "mem_per_replica_mb": 128, "replica_count": 1})
    assert r.status_code == 409 and "隔离" in r.json()["detail"]


# ---------------------------------------------------------------- 4. 并发交错：旧 clean 不能覆盖新隔离
@pytest.mark.asyncio
async def test_04_stale_clean_audit_cannot_lift_newer_quarantine(client):
    # 注入账外副本并隔离 node-a
    await client.post("/api/nodes/node-a/external-load", json={
        "replica": "ext-race", "model": "shadow", "mem_mb": 800})
    first = (await client.post("/api/nodes/node-a/audit")).json()
    assert first["status"] == "OFFBOOK" and first["seq"] == 1
    book = (await client.get("/api/nodes")).json()
    assert get_node(book, "node-a")["quarantined"] is True

    real_inventory = node_client.inventory
    gate = asyncio.Event()       # 旧清查（seq=2）在拿到 HTTP 结果后阻塞
    entered = asyncio.Event()     # 已进入被门控的清查
    state = {"calls": 0}

    async def gated_inventory(base_url):
        state["calls"] += 1
        result = await real_inventory(base_url)
        # 只门控第一次（seq=2 的旧清查），让它在落地前挂起
        if state["calls"] == 1:
            entered.set()
            await gate.wait()
        return result

    node_client.inventory = gated_inventory
    try:
        old_task = asyncio.create_task(service.audit_node("node-a"))
        await asyncio.wait_for(entered.wait(), timeout=5)
        # 旧清查已领取 seq=2 并挂起；此时做一笔更新的清查（seq=3）：
        # 先让账外仍存在 -> OFFBOOK，隔离结论保持
        newer = await service.audit_node("node-a")
        assert newer["seq"] == 3 and newer["status"] == "OFFBOOK"
        assert newer["quarantined"] is True

        # 放行旧清查（它拿到的也是账外结果，但 seq 已过期）
        gate.set()
        old = await asyncio.wait_for(old_task, timeout=5)
        assert old["stale"] is True and old["status"] == "STALE"
        # 关键：旧结果没有覆盖新结论
        book = (await client.get("/api/nodes")).json()
        na = get_node(book, "node-a")
        assert na["quarantined"] is True and na["audit_seq"] == 3
    finally:
        node_client.inventory = real_inventory

    # 再演示“旧 clean 不能解除新隔离”的变体：
    # 清理账外后，先挂起一笔 clean 清查(seq=4)，期间重新注入账外并清查(seq=5=OFFBOOK)
    await client.post("/api/nodes/node-a/external-unload",
                      json={"replica": "ext-race"})
    deadline = asyncio.get_event_loop().time() + 5
    while asyncio.get_event_loop().time() < deadline:
        if "ext-race" not in client._transport.app.state.replicas:
            break
        await asyncio.sleep(0.1)

    gate2 = asyncio.Event()
    entered2 = asyncio.Event()
    state2 = {"calls": 0}

    async def gated_clean(base_url):
        state2["calls"] += 1
        result = await real_inventory(base_url)
        if state2["calls"] == 1:
            entered2.set()
            await gate2.wait()
        return result

    node_client.inventory = gated_clean
    try:
        clean_task = asyncio.create_task(service.audit_node("node-a"))  # seq=4, clean
        await asyncio.wait_for(entered2.wait(), timeout=5)
        # 挂起期间再次出现账外占用，新清查 seq=5 落隔离
        await client.post("/api/nodes/node-a/external-load", json={
            "replica": "ext-race2", "model": "shadow", "mem_mb": 300})
        newer2 = await service.audit_node("node-a")
        assert newer2["seq"] == 5 and newer2["status"] == "OFFBOOK"
        gate2.set()
        stale_clean = await asyncio.wait_for(clean_task, timeout=5)
        assert stale_clean["stale"] is True
        book = (await client.get("/api/nodes")).json()
        na = get_node(book, "node-a")
        # 关键：旧的干净结果不得解除较新的隔离
        assert na["quarantined"] is True and na["audit_seq"] == 5
    finally:
        node_client.inventory = real_inventory


# ---------------------------------------------------------------- 5. 并发交错：旧 offbook 不能覆盖新 clean
@pytest.mark.asyncio
async def test_05_stale_offbook_audit_cannot_override_newer_clean(client):
    # node-a 先有一笔账外并隔离
    await client.post("/api/nodes/node-a/external-load", json={
        "replica": "ext-flip", "model": "shadow", "mem_mb": 400})
    assert (await client.post("/api/nodes/node-a/audit")).json()["status"] == "OFFBOOK"

    real_inventory = node_client.inventory
    gate = asyncio.Event()
    entered = asyncio.Event()
    state = {"calls": 0}

    async def gated_offbook(base_url):
        state["calls"] += 1
        result = await real_inventory(base_url)
        if state["calls"] == 1:
            entered.set()
            await gate.wait()
        return result

    node_client.inventory = gated_offbook
    try:
        # seq=2：账外仍在，结果被门控挂起（旧的 OFFBOOK 结论）
        old_task = asyncio.create_task(service.audit_node("node-a"))
        await asyncio.wait_for(entered.wait(), timeout=5)

        # 清理账外，新清查 seq=3 顺利完成 -> CLEAN，解除隔离
        await client.post("/api/nodes/node-a/external-unload",
                          json={"replica": "ext-flip"})
        deadline = asyncio.get_event_loop().time() + 5
        while asyncio.get_event_loop().time() < deadline:
            if "ext-flip" not in client._transport.app.state.replicas:
                break
            await asyncio.sleep(0.1)
        newer = await service.audit_node("node-a")
        assert newer["seq"] == 3 and newer["status"] == "CLEAN"
        book = (await client.get("/api/nodes")).json()
        assert get_node(book, "node-a")["quarantined"] is False

        # 旧 OFFBOOK 落地时发现 seq 过期 -> 丢弃，不得重新隔离
        gate.set()
        old = await asyncio.wait_for(old_task, timeout=5)
        assert old["stale"] is True and old["status"] == "STALE"
        book = (await client.get("/api/nodes")).json()
        na = get_node(book, "node-a")
        assert na["quarantined"] is False and na["audit_seq"] == 3
        assert na["last_audit_status"] == "CLEAN"
    finally:
        node_client.inventory = real_inventory

    # 解除后新部署可以重新分配到 node-a
    r = await client.post("/api/deployments", json={
        "model_name": "back-online", "mem_per_replica_mb": 1024, "replica_count": 1})
    assert r.status_code == 201, r.text
    dep = await wait_dep(client, r.json()["id"], {"AVAILABLE"})
    assert {x["node_id"] for x in dep["replicas"]} == {"node-a"}


# ---------------------------------------------------------------- 6. 隔离不影响既有副本与对账
@pytest.mark.asyncio
async def test_06_quarantine_keeps_existing_reservations_and_reconcile(client):
    r = await client.post("/api/deployments", json={
        "model_name": "keep", "mem_per_replica_mb": 1500, "replica_count": 2})
    dep_id = r.json()["id"]
    dep = await wait_dep(client, dep_id, {"AVAILABLE"})
    rids = {x["node_id"]: x["id"] for x in dep["replicas"]}

    # node-a 因账外被隔离，其平台副本与预留必须原样保留
    await client.post("/api/nodes/node-a/external-load", json={
        "replica": "ext-keep", "model": "shadow", "mem_mb": 256})
    assert (await client.post("/api/nodes/node-a/audit")).json()["quarantined"] is True
    book = (await client.get("/api/nodes")).json()
    assert get_node(book, "node-a")["used_mb"] == 1500
    assert get_node(book, "node-b")["used_mb"] == 1500
    dep2 = (await client.get(f"/api/deployments/{dep_id}")).json()
    assert dep2["status"] == "AVAILABLE"
    assert all(x["status"] == "LOADED" for x in dep2["replicas"])

    # 隔离节点上的既有副本仍可正常对账（状态一致），对账不会因隔离被拒绝
    rec = (await client.post(f"/api/deployments/{dep_id}/reconcile")).json()
    assert rec["status"] == "AVAILABLE"
    assert rids["node-a"] in {x["id"] for x in rec["replicas"]}


# ---------------------------------------------------------------- 7. 卸载中/加载中 的账外副本同样被识别
@pytest.mark.asyncio
async def test_07_loading_and_unloading_remote_states_are_held(client):
    # 直接在模拟器里构造 loading / unloading 两个账外条目
    state = client._transport.app.state.replicas
    state["ext-loading"] = {"model": "m", "mem_mb": 100, "epoch": 1, "status": "loading"}
    state["ext-unloading"] = {"model": "m", "mem_mb": 200, "epoch": 1, "status": "unloading"}
    state["ext-done"] = {"model": "m", "mem_mb": 300, "epoch": 1, "status": "unloaded"}
    rep = (await client.post("/api/nodes/node-a/audit")).json()
    assert rep["status"] == "OFFBOOK"
    found = {x["replica"] for x in rep["off_book_replicas"]}
    assert {"ext-loading", "ext-unloading"} <= found
    assert "ext-done" not in found  # 已卸载不再占显存，不算账外占用
    total = rep["off_book_total_mb"]
    assert total == 300


# ---------------------------------------------------------------- 8. 未知节点 404
@pytest.mark.asyncio
async def test_08_unknown_node_returns_404(client):
    r = await client.post("/api/nodes/node-x/audit")
    assert r.status_code == 404
    r = await client.post("/api/nodes/node-x/external-load",
                          json={"replica": "a", "model": "m", "mem_mb": 1})
    assert r.status_code == 404
