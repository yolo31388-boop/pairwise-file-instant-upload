"""六个线上问题修复的端到端场景测试，以及生命周期函数覆盖。"""

import hashlib
import threading

import pytest

import fullstack.instantup as mod
from fullstack.instantup import (
    InstantUpStore,
    ChunkHashMismatch,
    IncompleteUpload,
    FullHashMismatch,
    InstantUploadMiss,
    EntryNotFound,
)

SMALL_CHUNK = 64  # 测试用小分片，便于人为制造断网/损坏


@pytest.fixture
def store():
    return InstantUpStore(chunk_size=SMALL_CHUNK)


def make_upload(store, owner, name, data, chunk_size=SMALL_CHUNK):
    """按真实协议走完整分片上传，返回 (upload_id, manifest, chunks)。"""
    manifest = mod.determinism_instantup(data, chunk_size)
    upload_id = store.create_upload(
        owner,
        name,
        manifest["size"],
        chunk_size,
        full_hash=manifest["full_hash"],
        chunk_hashes=manifest["chunk_hashes"],
    )
    chunks = [data[i : i + chunk_size] for i in range(0, len(data), chunk_size)]
    return upload_id, manifest, chunks


# --------------------------------------------------------------------------- #
# 问题 1：进度条瞬间 100%，对方打不开 -> 哈希按分块计算
# --------------------------------------------------------------------------- #
class TestChunkHash:
    def test_corrupt_chunk_rejected_before_finalize(self, store):
        data = b"0123456789" * 20  # 200 字节，4 个分片
        upload_id, manifest, chunks = make_upload(store, "alice", "pkg.exe", data)

        # 第三个分片在传输中损坏（模拟 3GB 安装包的中间分片出错）
        corrupt = bytearray(chunks[2])
        corrupt[0] ^= 0xFF
        store.put_chunk(upload_id, 0, chunks[0])
        store.put_chunk(upload_id, 1, chunks[1])
        with pytest.raises(ChunkHashMismatch):
            store.put_chunk(upload_id, 2, bytes(corrupt))

        # 重传正确分片后才能继续
        store.put_chunk(upload_id, 2, chunks[2])
        for i in range(3, len(chunks)):
            store.put_chunk(upload_id, i, chunks[i])
        entry = store.finalize_upload(upload_id)
        assert entry["full_hash"] == manifest["full_hash"]
        assert store.read_entry("alice", "pkg.exe") == data

    def test_progress_never_hits_100_until_verified(self, store):
        data = b"x" * (SMALL_CHUNK * 3 + 7)
        upload_id, _manifest, chunks = make_upload(store, "alice", "big.bin", data)

        for i, part in enumerate(chunks):
            store.put_chunk(upload_id, i, part)
            view = mod.render_instantup(store, upload_id)
            if i < len(chunks) - 1:
                assert view["percent"] < 100
                assert view["verified"] is False
        # 分片全收齐但还没 finalize：必须停在 99%，不能虚报 100%
        view = mod.render_instantup(store, upload_id)
        assert view["percent"] == 99.0
        assert view["verified"] is False

        store.finalize_upload(upload_id)
        view = mod.render_instantup(store, upload_id)
        assert view["percent"] == 100.0
        assert view["verified"] is True

    def test_tampered_full_hash_blocks_finalize(self, store):
        data = b"abc" * 100
        manifest = mod.determinism_instantup(data, SMALL_CHUNK)
        upload_id = store.create_upload(
            "alice", "f", manifest["size"], SMALL_CHUNK,
            full_hash="0" * 64,  # 客户端谎报的全量哈希
            chunk_hashes=manifest["chunk_hashes"],
        )
        chunks = [data[i : i + SMALL_CHUNK] for i in range(0, len(data), SMALL_CHUNK)]
        for i, part in enumerate(chunks):
            store.put_chunk(upload_id, i, part)
        with pytest.raises(FullHashMismatch):
            store.finalize_upload(upload_id)
        # 谎报文件不会出现在用户可见列表里，对方根本“打不开”一个不存在的条目
        assert ("alice", "f") not in store.entries


# --------------------------------------------------------------------------- #
# 问题 2：两人同时上传同一文件，一份永远等待 -> 引用按计数管理
# --------------------------------------------------------------------------- #
class TestRefCount:
    def test_concurrent_same_file_no_waiting_queue(self, store):
        # 每个 32 字节块唯一，避免文件内部自身命中内容寻址去重，
        # 让去重节省量精确等于第二个人复用的那一整份文件。
        data = b"".join(hashlib.sha256(str(i).encode()).digest() for i in range(16))
        assert len(data) == 512
        errors = []

        def worker(owner):
            try:
                store.upload_bytes(owner, "shared.dat", data)
            except Exception as exc:  # pragma: no cover - 并发失败时暴露
                errors.append(exc)

        t1 = threading.Thread(target=worker, args=("alice",))
        t2 = threading.Thread(target=worker, args=("bob",))
        t1.start()
        t2.start()
        t1.join(timeout=10)
        t2.join(timeout=10)
        assert not t1.is_alive() and not t2.is_alive(), "存在上传永久卡在等待中"
        assert not errors

        full_hash = mod.ifu_full_verify(data)["full_hash"]
        # 物理数据只有一份，引用计数为 2
        assert len(store.blobs) == 1
        assert store.blobs[full_hash]["refcount"] == 2
        assert store.read_entry("alice", "shared.dat") == data
        assert store.read_entry("bob", "shared.dat") == data
        m = mod.metrics_instantup(store)
        assert m["entries"] == 2
        assert m["dedup_saved_bytes"] == len(data)

    def test_refcount_query_wrapper(self, store):
        data = b"refcount-me" * 10
        store.upload_bytes("alice", "a", data)
        full_hash = mod.ifu_full_verify(data)["full_hash"]
        assert mod.ifu_refcount(store, ("blob", full_hash))["refcount"] == 1
        all_refs = mod.ifu_refcount(store)
        assert full_hash in all_refs["blobs"]
        assert mod.ifu_refcount(store, ("blob", "deadbeef"))["exists"] is False


# --------------------------------------------------------------------------- #
# 问题 3：改一个字节仍判定已存在 -> 秒传按全量校验
# --------------------------------------------------------------------------- #
class TestInstantUpload:
    def test_instant_hit_after_real_upload(self, store):
        data = b"installer-" * 30
        entry1 = store.upload_bytes("alice", "setup.exe", data)
        manifest = mod.determinism_instantup(data, SMALL_CHUNK)

        entry2 = store.instant_upload(
            "bob", "setup-copy.exe", manifest["size"],
            manifest["full_hash"], manifest["chunk_hashes"],
        )
        assert entry2["full_hash"] == entry1["full_hash"]
        assert store.blobs[manifest["full_hash"]]["refcount"] == 2
        assert mod.metrics_instantup(store)["instant_hits"] == 1

    def test_one_byte_change_misses_instant(self, store):
        data = b"Z" * 300
        store.upload_bytes("alice", "file.bin", data)
        changed = bytearray(data)
        changed[137] = ord("Y")
        manifest = mod.determinism_instantup(bytes(changed), SMALL_CHUNK)

        with pytest.raises(InstantUploadMiss):
            store.instant_upload(
                "bob", "file.bin", manifest["size"],
                manifest["full_hash"], manifest["chunk_hashes"],
            )

        # 兜底走完整分片上传后，是一份独立的新内容
        store.fallback_upload("bob", "file.bin", bytes(changed))
        assert len(store.blobs) == 2

    def test_instant_rejects_fabricated_manifest(self, store):
        data = b"Q" * 200
        store.upload_bytes("alice", "f", data)
        real_manifest = mod.determinism_instantup(data, SMALL_CHUNK)
        # 伪造分片清单但全量哈希碰巧已知 -> 仍然拒绝，必须全量一致
        fake_chunks = list(real_manifest["chunk_hashes"])
        fake_chunks[0] = "a" * 64
        with pytest.raises(FullHashMismatch):
            store.instant_upload(
                "mallory", "f", real_manifest["size"],
                real_manifest["full_hash"], fake_chunks,
            )

    def test_full_verify_wrapper_on_raw_and_stored(self, store):
        data = b"verify me" * 9
        store.upload_bytes("alice", "v", data)
        h = mod.ifu_full_verify(data)["full_hash"]
        assert mod.ifu_full_verify(data, h)["ok"] is True
        assert mod.ifu_full_verify(data, "0" * 64)["ok"] is False
        assert mod.ifu_full_verify(store, h)["ok"] is True
        assert mod.ifu_full_verify(store, "0" * 64)["ok"] is False


# --------------------------------------------------------------------------- #
# 问题 4：断网重连从零开始 -> 续传按分片偏移
# --------------------------------------------------------------------------- #
class TestOffsetResume:
    def test_resume_from_first_missing_chunk(self, store):
        data = bytes((i * 7) % 256 for i in range(SMALL_CHUNK * 5 + 30))
        upload_id, manifest, chunks = make_upload(store, "alice", "movie.mp4", data)

        # 传到第 2 片断网
        store.put_chunk(upload_id, 0, chunks[0])
        store.put_chunk(upload_id, 1, chunks[1])
        with pytest.raises(IncompleteUpload):
            store.finalize_upload(upload_id)

        # 重连：服务端告知从第 2 片、字节偏移 128 继续，前两片不重传
        resume = mod.ifu_offset_resume(store, upload_id)
        assert resume["complete"] is False
        assert resume["chunk_index"] == 2
        assert resume["byte_offset"] == 2 * SMALL_CHUNK
        assert resume["received"] == [0, 1]

        for i in range(2, len(chunks)):
            store.put_chunk(upload_id, i, chunks[i])
        entry = store.finalize_upload(upload_id)
        assert entry["full_hash"] == manifest["full_hash"]
        assert store.read_entry("alice", "movie.mp4") == data

    def test_resume_survives_snapshot_reload(self, store, tmp_path):
        data = b"snapshot me" * 25
        upload_id, manifest, chunks = make_upload(store, "alice", "snap", data)
        store.put_chunk(upload_id, 0, chunks[0])

        snap = tmp_path / "state.json"
        store.save_snapshot(snap)
        reloaded = mod.load_instantup(snap)

        resume = mod.ifu_offset_resume(reloaded, upload_id)
        assert resume["chunk_index"] == 1
        for i in range(1, len(chunks)):
            reloaded.put_chunk(upload_id, i, chunks[i])
        entry = reloaded.finalize_upload(upload_id)
        assert entry["full_hash"] == manifest["full_hash"]
        assert reloaded.read_entry("alice", "snap") == data

    def test_empty_file_resume_is_complete(self, store):
        upload_id = store.create_upload("alice", "empty", 0, SMALL_CHUNK)
        resume = mod.ifu_offset_resume(store, upload_id)
        assert resume["complete"] is True
        assert resume["byte_offset"] == 0
        entry = store.finalize_upload(upload_id)
        assert entry["size"] == 0
        assert store.read_entry("alice", "empty") == b""


# --------------------------------------------------------------------------- #
# 问题 5：删掉云端文件再传提示“文件已存在” -> 删除按引用释放
# --------------------------------------------------------------------------- #
class TestRefRelease:
    def test_delete_then_reupload_works_and_blob_is_reclaimed(self, store):
        data = b"delete-me-" * 20
        store.upload_bytes("alice", "temp.zip", data)
        full_hash = mod.ifu_full_verify(data)["full_hash"]
        assert full_hash in store.blobs

        result = mod.ifu_ref_release(store, "alice", "temp.zip")
        assert result["released"] is True
        assert result["remaining_refcount"] == 0
        assert result["physical_deleted"] is True
        assert full_hash not in store.blobs
        assert store.chunks == {}  # 物理分片全部回收
        with pytest.raises(EntryNotFound):
            store.read_entry("alice", "temp.zip")

        # 再传同名文件：不存在“文件已存在”的幽灵拦截
        entry = store.upload_bytes("alice", "temp.zip", data)
        assert entry["version"] == 1
        assert store.read_entry("alice", "temp.zip") == data

    def test_shared_blob_only_reclaimed_after_last_ref(self, store):
        data = b"shared payload" * 15
        store.upload_bytes("alice", "a", data)
        manifest = mod.determinism_instantup(data, SMALL_CHUNK)
        store.instant_upload("bob", "b", manifest["size"], manifest["full_hash"],
                             manifest["chunk_hashes"])
        full_hash = manifest["full_hash"]
        assert store.blobs[full_hash]["refcount"] == 2

        first = store.delete_entry("alice", "a")
        assert first["physical_deleted"] is False
        assert first["remaining_refcount"] == 1
        assert full_hash in store.blobs  # bob 还在用，物理数据保留
        assert store.read_entry("bob", "b") == data

        second = store.delete_entry("bob", "b")
        assert second["physical_deleted"] is True
        assert full_hash not in store.blobs

    def test_delete_missing_entry_raises(self, store):
        with pytest.raises(EntryNotFound):
            mod.ifu_ref_release(store, "ghost", "nope")


# --------------------------------------------------------------------------- #
# 问题 6：同名文件冲突 -> 冲突按版本区分
# --------------------------------------------------------------------------- #
class TestVersionConflict:
    def test_same_name_different_content_gets_versions(self, store):
        v1 = b"version one" * 10
        v2 = b"version two-different" * 10
        e1 = store.upload_bytes("alice", "doc.txt", v1)
        h2 = mod.ifu_full_verify(v2)["full_hash"]

        preview = mod.ifu_version_conflict(store, "alice", "doc.txt", h2)
        assert preview["conflict"] is True
        assert preview["resolution"] == "new_version"
        assert preview["next_version"] == 2

        e2 = store.upload_bytes("alice", "doc.txt", v2)
        assert e2["version"] == 2
        assert e1["full_hash"] != e2["full_hash"]
        # 两个版本都可读，历史不丢
        assert store.read_entry("alice", "doc.txt", version=1) == v1
        assert store.read_entry("alice", "doc.txt", version=2) == v2

        # 删除旧版本不影响新版本
        store.delete_entry("alice", "doc.txt", version=1)
        assert store.read_entry("alice", "doc.txt") == v2

    def test_identical_reupload_is_idempotent_not_duplicate(self, store):
        data = b"same same" * 12
        e1 = store.upload_bytes("alice", "dup", data)
        preview = mod.ifu_version_conflict(
            store, "alice", "dup", mod.ifu_full_verify(data)["full_hash"]
        )
        assert preview["resolution"] == "idempotent_reuse"
        e2 = store.upload_bytes("alice", "dup", data)
        assert e2["version"] == e1["version"]
        assert e2.get("reused") is True
        assert len(store.entries[("alice", "dup")]) == 1
        assert store.blobs[e1["full_hash"]]["refcount"] == 1


# --------------------------------------------------------------------------- #
# 生命周期函数：快照/校验/指标/审计/兜底/确定性/重放
# --------------------------------------------------------------------------- #
class TestLifecycle:
    def test_validate_detects_corruption_and_refcount_drift(self, store):
        data = b"integrity" * 30
        entry = store.upload_bytes("alice", "ok", data)
        assert mod.validate_instantup(store)["valid"] is True

        # 人为篡改物理分片，全量校验必须发现
        chunk_hash = store.blobs[entry["full_hash"]]["chunks"][0]
        record = store.chunks[chunk_hash]
        record["data"] = b"X" * len(record["data"])
        report = mod.validate_instantup(store)
        assert report["valid"] is False
        assert any("blob" in item["target"] for item in report["errors"])

        # 恢复后再人为做偏引用计数，也要被抓到
        record["data"] = data[: len(record["data"])]
        assert mod.validate_instantup(store)["valid"] is True
        store.blobs[entry["full_hash"]]["refcount"] += 1
        assert mod.validate_instantup(store)["valid"] is False

    def test_snapshot_roundtrip_preserves_state_digest(self, store, tmp_path):
        store.upload_bytes("alice", "a", b"hello" * 20)
        store.upload_bytes("alice", "a", b"world!" * 20)
        store.upload_bytes("bob", "b", b"hello" * 20)  # 与 alice 首版共享 blob
        before = store.state_digest()
        before_metrics = mod.metrics_instantup(store)

        snap = tmp_path / "snap.json"
        store.save_snapshot(snap)
        restored = mod.load_instantup(snap)
        assert restored.state_digest() == before
        assert mod.metrics_instantup(restored) == before_metrics
        assert mod.validate_instantup(restored)["valid"] is True

    def test_load_from_dict_and_build_config(self):
        s1 = mod.load_instantup({})
        assert isinstance(s1, InstantUpStore)
        s2 = mod.build_instantup({"chunk_size": 128})
        assert s2.chunk_size == 128
        s3 = mod.build_instantup(1)  # 契约测试式入参，回退默认
        assert s3.chunk_size == mod.DEFAULT_CHUNK_SIZE

    def test_audit_trail_records_every_stage(self, store):
        data = b"audit me" * 10
        store.upload_bytes("alice", "a", data)
        trail = mod.audit_instantup(store)
        types_ = {e["type"] for e in trail["events"]}
        assert {"upload_created", "chunk_received", "upload_finalized"} <= types_
        assert trail["count"] == len(store.events)
        assert mod.audit_instantup(store, limit=1)["count"] == 1

    def test_fallback_after_instant_miss(self, store):
        data = b"fallback payload" * 12
        manifest = mod.determinism_instantup(data, SMALL_CHUNK)
        with pytest.raises(InstantUploadMiss):
            store.instant_upload("alice", "f", manifest["size"],
                                 manifest["full_hash"], manifest["chunk_hashes"])
        entry = mod.fallback_instantup(
            store, "alice", "f", data, reason="instant_miss"
        )
        assert entry["via"] == "fallback"
        assert mod.metrics_instantup(store)["fallbacks"] == 1
        assert store.read_entry("alice", "f") == data

    def test_determinism_same_input_same_manifest(self):
        data = b"deterministic" * 33
        m1 = mod.determinism_instantup(data, SMALL_CHUNK)
        m2 = mod.determinism_instantup(data, SMALL_CHUNK)
        assert m1 == m2
        assert m1["chunk_count"] == len(m1["chunk_hashes"])
        changed = bytearray(data)
        changed[0] ^= 1
        assert mod.determinism_instantup(bytes(changed), SMALL_CHUNK)["full_hash"] != m1["full_hash"]

    def test_replay_rebuilds_store(self):
        data1, data2 = b"replay-alpha" * 10, b"replay-beta" * 10
        events = [
            {"type": "upload", "owner": "alice", "name": "a",
             "data_hex": data1.hex(), "chunk_size": SMALL_CHUNK},
            {"type": "upload", "owner": "bob", "name": "b",
             "data_hex": data2.hex(), "chunk_size": SMALL_CHUNK},
            {"type": "delete", "owner": "alice", "name": "a"},
        ]
        result = mod.replay_instantup(events)
        rebuilt = result["store"]
        assert result["applied"] == 3
        assert rebuilt.validate()["valid"] is True
        with pytest.raises(EntryNotFound):
            rebuilt.read_entry("alice", "a")
        assert rebuilt.read_entry("bob", "b") == data2

        # 重放确定性：同样事件流重建出的状态指纹一致
        again = mod.replay_instantup(events)
        assert again["state_digest"] == result["state_digest"]

    def test_replay_into_existing_store_and_bad_events(self, store):
        store.upload_bytes("seed", "s", b"seed" * 8)
        bad = [
            {"type": "delete", "owner": "ghost", "name": "x"},
            {"type": "mystery"},
        ]
        result = mod.replay_instantup(bad, store=store)
        assert result["applied"] == 0
        assert len(result["skipped"]) == 2
        assert mod.validate_instantup(store)["valid"] is True

    def test_stateless_wrappers_return_neutral_results(self):
        # 契约测试用 fn(1) 调用，无 store 时全部返回非 None 的中性结果
        assert mod.ifu_refcount(1)["refcount"] == 0
        assert mod.ifu_offset_resume(1)["byte_offset"] == 0
        assert mod.ifu_ref_release(1)["released"] is False
        assert mod.ifu_version_conflict(1)["next_version"] == 1
        assert mod.render_instantup(1)["percent"] == 0.0
        assert mod.validate_instantup(1)["valid"] is True
        assert mod.metrics_instantup(1)["blobs"] == 0
        assert mod.audit_instantup(1)["events"] == []
        assert mod.fallback_instantup(1)["fallback"] is True
        assert isinstance(mod.load_instantup(1), InstantUpStore)
        assert mod.replay_instantup(None)["applied"] == 0
        # 纯函数入口对 int 入参给确定性结果
        assert len(mod.ifu_chunk_hash(1)) == 64
        assert mod.ifu_full_verify(1)["full_hash"] == mod.ifu_chunk_hash("1")
        assert mod.determinism_instantup(1)["size"] == 1
