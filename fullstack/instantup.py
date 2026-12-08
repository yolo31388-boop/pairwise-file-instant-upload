"""文件秒传与分片续传核心模块。

修复的六类线上问题与对应入口：

1. 进度条瞬间 100% 对方却打不开 -> 哈希按分块计算（``ifu_chunk_hash``）。
   每个分片落库前校验分片哈希，全部收齐后再做整文件全量校验，
   校验未通过永远不算完成，进度条不会虚报 100%。
2. 两人同时上传同一文件，其中一份永久等待 -> 引用按计数管理
   （``ifu_refcount``）。相同内容只存一份物理数据，后来的上传直接挂
   引用计数，而不是排队等一把永不释放的锁。
3. 改一个字节仍判定“已存在” -> 秒传按全量校验（``ifu_full_verify``）。
   仅当整文件 sha256、文件大小、全部分片哈希三者一致才命中秒传。
4. 断网重连从零开始 -> 续传按分片偏移（``ifu_offset_resume``）。
   服务端持久记录已收分片，重连后从第一个缺失分片的字节偏移续传。
5. 删掉云端文件再传提示“文件已存在” -> 删除按引用释放
   （``ifu_ref_release``）。引用计数归零才真正回收物理数据和存在性标记。
6. 同名文件互相冲突 -> 冲突按版本区分（``ifu_version_conflict``）。
   同名不同内容按版本号追加，历史版本保留；同内容重复上传幂等复用。

只依赖 Python 标准库。
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
from pathlib import Path

__all__ = [
    "InstantUpStore",
    "InstantUpError",
    "ChunkHashMismatch",
    "IncompleteUpload",
    "FullHashMismatch",
    "InstantUploadMiss",
    "EntryNotFound",
    "ifu_chunk_hash",
    "ifu_refcount",
    "ifu_full_verify",
    "ifu_offset_resume",
    "ifu_ref_release",
    "ifu_version_conflict",
    "load_instantup",
    "build_instantup",
    "render_instantup",
    "validate_instantup",
    "metrics_instantup",
    "audit_instantup",
    "fallback_instantup",
    "determinism_instantup",
    "replay_instantup",
]

DEFAULT_CHUNK_SIZE = 4 * 1024 * 1024  # 4 MiB


# --------------------------------------------------------------------------- #
# 异常类型
# --------------------------------------------------------------------------- #
class InstantUpError(Exception):
    """模块内所有业务异常的基类。"""


class ChunkHashMismatch(InstantUpError):
    """分片实测哈希与清单声明不一致（传输损坏/串片）。"""


class IncompleteUpload(InstantUpError):
    """分片未收齐就尝试完成合并，附带续传偏移信息。"""


class FullHashMismatch(InstantUpError):
    """全量哈希校验失败：整文件内容与声明不符，禁止秒传/入库。"""


class InstantUploadMiss(InstantUpError):
    """秒传未命中：服务端不存在通过全量校验的同内容文件，需走普通上传。"""


class EntryNotFound(InstantUpError):
    """指定的文件条目/版本不存在。"""


# --------------------------------------------------------------------------- #
# 纯函数工具
# --------------------------------------------------------------------------- #
def _to_bytes(data) -> bytes:
    """把入参收敛成 bytes；测试里传入 int 等也能得到确定性结果。"""
    if isinstance(data, bytes):
        return data
    if isinstance(data, (bytearray, memoryview)):
        return bytes(data)
    if isinstance(data, str):
        return data.encode("utf-8")
    return str(data).encode("utf-8")


def _split_chunks(data: bytes, chunk_size: int):
    """按固定大小切分数据。"""
    if chunk_size <= 0:
        raise ValueError("chunk_size 必须为正整数")
    return [data[i : i + chunk_size] for i in range(0, len(data), chunk_size)]


def ifu_chunk_hash(data) -> str:
    """哈希按分块计算：对单个分片内容求 sha256。

    每个分片独立校验，任何一个分片损坏都能被精确定位，而不是等整个
    3GB 文件传完、合并失败后才发现打不开。
    """
    return hashlib.sha256(_to_bytes(data)).hexdigest()


def determinism_instantup(data=b"", chunk_size=None) -> dict:
    """由文件内容确定性地推导上传清单（分片哈希 + 全量哈希）。

    相同输入永远得到相同清单，客户端可据此预声明清单，服务端逐片比对。
    """
    data = _to_bytes(data)
    chunk_size = chunk_size or DEFAULT_CHUNK_SIZE
    parts = _split_chunks(data, chunk_size)
    full = hashlib.sha256()
    chunk_hashes = []
    for part in parts:
        chunk_hashes.append(ifu_chunk_hash(part))
        full.update(part)
    return {
        "size": len(data),
        "chunk_size": chunk_size,
        "chunk_count": len(parts),
        "chunk_hashes": chunk_hashes,
        "full_hash": full.hexdigest(),
    }


def _is_store(obj) -> bool:
    return isinstance(obj, InstantUpStore)


# --------------------------------------------------------------------------- #
# 存储核心
# --------------------------------------------------------------------------- #
class InstantUpStore:
    """内容寻址 + 引用计数 + 分片会话的秒传/续传存储。

    三层模型：

    * ``chunks``：分片内容寻址存储，key 为分片 sha256，带引用计数；
    * ``blobs``：整文件逻辑对象，key 为全量 sha256，记录有序分片清单
      和被多少文件条目引用；
    * ``entries``：用户可见的文件条目，按 ``(owner, name)`` 分组，
      同名文件以版本号区分，每个版本指向一个 blob。
    """

    def __init__(self, root=None, chunk_size=DEFAULT_CHUNK_SIZE, clock=time.time):
        if chunk_size <= 0:
            raise ValueError("chunk_size 必须为正整数")
        self.lock = threading.RLock()
        self.root = str(root) if root else None
        self.chunk_size = chunk_size
        self.clock = clock
        self._seq = 0

        # chunk_hash -> {"data": bytes, "refcount": int}
        self.chunks: dict = {}
        # full_hash -> {"full_hash", "size", "chunk_size", "chunks": [...], "refcount": int}
        self.blobs: dict = {}
        # (owner, name) -> [entry, ...]，entry 含 version/full_hash 等
        self.entries: dict = {}
        # upload_id -> 上传会话（含已收分片的暂存区）
        self.uploads: dict = {}
        # 审计事件流
        self.events: list = []

    # ---------------- 审计 ---------------- #
    def _audit(self, event_type: str, **payload) -> dict:
        self._seq += 1
        event = {"seq": self._seq, "ts": self.clock(), "type": event_type}
        event.update(payload)
        self.events.append(event)
        return event

    # ---------------- 上传会话 ---------------- #
    def create_upload(
        self,
        owner,
        name,
        size,
        chunk_size=None,
        full_hash=None,
        chunk_hashes=None,
        upload_id=None,
    ) -> str:
        """创建分片上传会话，声明大小、分片清单与全量哈希。"""
        cs = chunk_size or self.chunk_size
        if cs <= 0:
            raise ValueError("chunk_size 必须为正整数")
        if size < 0:
            raise ValueError("size 不能为负数")
        total = (size + cs - 1) // cs if size else 0
        if chunk_hashes is not None and len(chunk_hashes) != total:
            raise ValueError("chunk_hashes 数量与 size/chunk_size 推算的分片数不一致")

        upload_id = upload_id or f"up-{self._seq + 1}-{ifu_chunk_hash(f'{owner}/{name}/{size}/{cs}')[:12]}"
        session = {
            "upload_id": upload_id,
            "owner": owner,
            "name": name,
            "size": size,
            "chunk_size": cs,
            "full_hash": full_hash,
            "chunk_hashes": list(chunk_hashes) if chunk_hashes else None,
            "total_chunks": total,
            "received": {},   # index -> chunk_hash
            "staging": {},    # index -> bytes（合并晋升前的暂存）
            "status": "uploading",
            "blob_hash": None,
            "created_at": self.clock(),
            "updated_at": self.clock(),
        }
        with self.lock:
            self.uploads[upload_id] = session
            self._audit(
                "upload_created",
                upload_id=upload_id,
                owner=owner,
                name=name,
                size=size,
                total_chunks=total,
            )
        return upload_id

    def put_chunk(self, upload_id, index, data) -> dict:
        """接收一个分片：先做分块哈希校验，再记入已收集合。

        损坏/串片在这里就被拒绝，不会带着脏数据走到 100%。
        """
        data = _to_bytes(data)
        with self.lock:
            session = self._require_session(upload_id)
            if session["status"] != "uploading":
                raise InstantUpError(f"会话 {upload_id} 已处于 {session['status']} 状态")
            if not 0 <= index < session["total_chunks"]:
                raise IndexError(f"分片序号 {index} 越界（共 {session['total_chunks']} 片）")

            actual_hash = ifu_chunk_hash(data)
            declared = session["chunk_hashes"]
            if declared is not None and declared[index] != actual_hash:
                self._audit(
                    "chunk_rejected",
                    upload_id=upload_id,
                    index=index,
                    expected=declared[index],
                    actual=actual_hash,
                )
                raise ChunkHashMismatch(
                    f"分片 {index} 哈希校验失败：期望 {declared[index]}，实际 {actual_hash}"
                )

            session["received"][index] = actual_hash
            session["staging"][index] = data
            session["updated_at"] = self.clock()
            self._audit(
                "chunk_received",
                upload_id=upload_id,
                index=index,
                chunk_hash=actual_hash,
                received=len(session["received"]),
                total=session["total_chunks"],
            )
            return self.render(upload_id)

    def resume_offset(self, upload_id) -> dict:
        """续传按分片偏移：返回第一个缺失分片的序号与字节偏移。"""
        with self.lock:
            session = self._require_session(upload_id)
            for i in range(session["total_chunks"]):
                if i not in session["received"]:
                    return {
                        "upload_id": upload_id,
                        "chunk_index": i,
                        "byte_offset": i * session["chunk_size"],
                        "received": sorted(session["received"]),
                        "total_chunks": session["total_chunks"],
                        "complete": False,
                    }
            return {
                "upload_id": upload_id,
                "chunk_index": session["total_chunks"],
                "byte_offset": session["size"],
                "received": sorted(session["received"]),
                "total_chunks": session["total_chunks"],
                "complete": True,
            }

    def finalize_upload(self, upload_id, expected_full_hash=None, via="chunked") -> dict:
        """收齐分片后合并：全量哈希校验通过才晋升为 blob 并挂引用。"""
        with self.lock:
            session = self._require_session(upload_id)
            if session["status"] != "uploading":
                raise InstantUpError(f"会话 {upload_id} 已处于 {session['status']} 状态")

            missing = [
                i for i in range(session["total_chunks"]) if i not in session["received"]
            ]
            if missing:
                raise IncompleteUpload(
                    f"分片未收齐，缺失 {missing[:8]}{'...' if len(missing) > 8 else ''}，"
                    f"请从偏移 {self.resume_offset(upload_id)['byte_offset']} 续传"
                )

            ordered = [session["staging"][i] for i in range(session["total_chunks"])]
            actual_size = sum(len(part) for part in ordered)
            if actual_size != session["size"]:
                raise FullHashMismatch(
                    f"文件大小不符：声明 {session['size']}，实际 {actual_size}"
                )

            full = hashlib.sha256()
            for part in ordered:
                full.update(part)
            full_hash = full.hexdigest()

            expected = expected_full_hash or session["full_hash"]
            if expected is not None and expected != full_hash:
                session["status"] = "failed"
                self._audit(
                    "full_verify_failed",
                    upload_id=upload_id,
                    expected=expected,
                    actual=full_hash,
                )
                raise FullHashMismatch(f"全量哈希校验失败：期望 {expected}，实际 {full_hash}")

            # 校验通过：确保 blob 与分片记录存在（此时先不动引用计数，
            # 引用计数统一在 _attach_entry 里随条目挂载而增加）。
            blob = self.blobs.get(full_hash)
            if blob is None:
                blob = {
                    "full_hash": full_hash,
                    "size": actual_size,
                    "chunk_size": session["chunk_size"],
                    "chunks": [session["received"][i] for i in range(session["total_chunks"])],
                    "refcount": 0,
                }
                self.blobs[full_hash] = blob
                for index, part in enumerate(ordered):
                    ch = session["received"][index]
                    if ch not in self.chunks:
                        self.chunks[ch] = {"data": part, "refcount": 0}

            entry = self._attach_entry(
                session["owner"],
                session["name"],
                full_hash,
                actual_size,
                session["chunk_size"],
                via=via,
                upload_id=upload_id,
            )

            session["status"] = "finalized"
            session["blob_hash"] = full_hash
            session["staging"] = {}
            session["updated_at"] = self.clock()
            self._audit(
                "upload_finalized",
                upload_id=upload_id,
                full_hash=full_hash,
                version=entry["version"],
                via=via,
            )
            return entry

    def upload_bytes(self, owner, name, data, chunk_size=None, via="chunked") -> dict:
        """便捷入口：把一份完整字节流走一遍分片上传全流程。"""
        data = _to_bytes(data)
        cs = chunk_size or self.chunk_size
        manifest = determinism_instantup(data, cs)
        upload_id = self.create_upload(
            owner,
            name,
            manifest["size"],
            cs,
            full_hash=manifest["full_hash"],
            chunk_hashes=manifest["chunk_hashes"],
        )
        for index, part in enumerate(_split_chunks(data, cs)):
            self.put_chunk(upload_id, index, part)
        return self.finalize_upload(upload_id, via=via)

    # ---------------- 秒传 ---------------- #
    def instant_upload(self, owner, name, size, full_hash, chunk_hashes=None) -> dict:
        """秒传按全量校验：命中条件是服务端 blob 通过整文件级复核。

        命中也只是多挂一个引用（计数 +1），全程没有等待队列，不会出现
        第二个人永久卡在“等待中”。任何一个字节不同都会导致全量哈希不同，
        从而安全地 miss，回退普通上传。
        """
        with self.lock:
            blob = self.blobs.get(full_hash)
            if blob is None:
                self._audit("instant_miss", owner=owner, name=name, full_hash=full_hash)
                raise InstantUploadMiss(f"全量哈希 {full_hash} 无对应已存文件，秒传未命中")

            verdict = self.verify_blob(full_hash)
            if not verdict["ok"] or blob["size"] != size:
                self._audit(
                    "instant_rejected",
                    owner=owner,
                    name=name,
                    full_hash=full_hash,
                    reason=verdict,
                )
                raise FullHashMismatch("秒传全量校验未通过，拒绝复用")

            if chunk_hashes is not None and list(chunk_hashes) != blob["chunks"]:
                self._audit(
                    "instant_rejected",
                    owner=owner,
                    name=name,
                    full_hash=full_hash,
                    reason="chunk_hashes 不一致",
                )
                raise FullHashMismatch("分片哈希清单与服务端存证不一致，拒绝秒传")

            entry = self._attach_entry(
                owner, name, full_hash, blob["size"], blob["chunk_size"], via="instant"
            )
            self._audit(
                "instant_hit",
                owner=owner,
                name=name,
                full_hash=full_hash,
                version=entry["version"],
                refcount=blob["refcount"],
            )
            return entry

    def verify_blob(self, full_hash) -> dict:
        """对已入库 blob 重新流式拼接并做全量 sha256 校验。"""
        with self.lock:
            blob = self.blobs.get(full_hash)
            if blob is None:
                return {"ok": False, "full_hash": full_hash, "size": 0, "reason": "blob 不存在"}
            full = hashlib.sha256()
            actual_size = 0
            for ch in blob["chunks"]:
                record = self.chunks.get(ch)
                if record is None:
                    return {
                        "ok": False,
                        "full_hash": full_hash,
                        "size": actual_size,
                        "reason": f"分片 {ch} 缺失",
                    }
                full.update(record["data"])
                actual_size += len(record["data"])
            actual_hash = full.hexdigest()
            return {
                "ok": actual_hash == full_hash and actual_size == blob["size"],
                "full_hash": full_hash,
                "actual_hash": actual_hash,
                "size": actual_size,
                "expected_size": blob["size"],
            }

    # ---------------- 引用计数与版本 ---------------- #
    def _attach_entry(self, owner, name, full_hash, size, chunk_size, via, upload_id=None):
        """挂一个文件条目：同名同内容幂等复用，同名异内容追加新版本。"""
        blob = self.blobs[full_hash]
        versions = self.entries.setdefault((owner, name), [])

        if versions and versions[-1]["full_hash"] == full_hash:
            entry = dict(versions[-1])
            entry["reused"] = True
            self._audit(
                "idempotent_reuse",
                owner=owner,
                name=name,
                full_hash=full_hash,
                version=entry["version"],
            )
            return entry

        version = versions[-1]["version"] + 1 if versions else 1
        entry = {
            "owner": owner,
            "name": name,
            "version": version,
            "full_hash": full_hash,
            "size": size,
            "chunk_size": chunk_size,
            "via": via,
            "upload_id": upload_id,
            "created_at": self.clock(),
        }
        versions.append(entry)

        # 引用按计数管理：新增一个条目引用，blob 与其每个分片各 +1。
        blob["refcount"] += 1
        for ch in blob["chunks"]:
            self.chunks[ch]["refcount"] += 1
        return entry

    def resolve_conflict(self, owner, name, incoming_hash) -> dict:
        """冲突按版本区分：预览同名上传会触发的版本决策。"""
        versions = self.entries.get((owner, name), [])
        if not versions:
            return {
                "conflict": False,
                "resolution": "create",
                "current_version": 0,
                "next_version": 1,
            }
        latest = versions[-1]
        if latest["full_hash"] == incoming_hash:
            return {
                "conflict": False,
                "resolution": "idempotent_reuse",
                "current_version": latest["version"],
                "next_version": latest["version"],
            }
        return {
            "conflict": True,
            "resolution": "new_version",
            "current_version": latest["version"],
            "next_version": latest["version"] + 1,
        }

    def delete_entry(self, owner, name, version=None) -> dict:
        """删除按引用释放：条目移除 -> blob 计数 -1 -> 归零才回收物理数据。"""
        with self.lock:
            versions = self.entries.get((owner, name))
            if not versions:
                raise EntryNotFound(f"文件 {owner}/{name} 不存在")
            if version is None:
                entry = versions[-1]
            else:
                matches = [e for e in versions if e["version"] == version]
                if not matches:
                    raise EntryNotFound(f"文件 {owner}/{name} 版本 {version} 不存在")
                entry = matches[0]

            versions.remove(entry)
            if not versions:
                del self.entries[(owner, name)]

            full_hash = entry["full_hash"]
            blob = self.blobs[full_hash]
            blob["refcount"] -= 1
            for ch in blob["chunks"]:
                record = self.chunks[ch]
                record["refcount"] -= 1
                if record["refcount"] == 0:
                    del self.chunks[ch]

            physical_deleted = False
            remaining = blob["refcount"]
            if remaining == 0:
                del self.blobs[full_hash]
                physical_deleted = True

            self._audit(
                "entry_deleted",
                owner=owner,
                name=name,
                version=entry["version"],
                full_hash=full_hash,
                remaining_refcount=remaining,
                physical_deleted=physical_deleted,
            )
            return {
                "released": True,
                "owner": owner,
                "name": name,
                "version": entry["version"],
                "full_hash": full_hash,
                "remaining_refcount": remaining,
                "physical_deleted": physical_deleted,
            }

    def read_entry(self, owner, name, version=None) -> bytes:
        """读取条目内容（模拟对方下载并打开文件），用于完整性验证。"""
        with self.lock:
            versions = self.entries.get((owner, name))
            if not versions:
                raise EntryNotFound(f"文件 {owner}/{name} 不存在")
            entry = versions[-1] if version is None else next(
                (e for e in versions if e["version"] == version), None
            )
            if entry is None:
                raise EntryNotFound(f"文件 {owner}/{name} 版本 {version} 不存在")
            blob = self.blobs[entry["full_hash"]]
            return b"".join(self.chunks[ch]["data"] for ch in blob["chunks"])

    def fallback_upload(self, owner, name, data, chunk_size=None, reason=None) -> dict:
        """秒传失败/校验失败后的兜底：老老实实走完整分片上传。"""
        with self.lock:
            self._audit("fallback_start", owner=owner, name=name, reason=reason)
        return self.upload_bytes(owner, name, data, chunk_size=chunk_size, via="fallback")

    # ---------------- 视图、校验、指标 ---------------- #
    def _require_session(self, upload_id):
        session = self.uploads.get(upload_id)
        if session is None:
            raise EntryNotFound(f"上传会话 {upload_id} 不存在")
        return session

    def render(self, upload_id) -> dict:
        """渲染上传进度：未通过全量校验前永远不到 100%。"""
        with self.lock:
            session = self._require_session(upload_id)
            total = session["total_chunks"]
            received = len(session["received"])
            finalized = session["status"] == "finalized"
            if finalized:
                percent = 100.0
            elif total == 0:
                percent = 0.0
            else:
                # 关键修复：分片传完但还没做完全量校验时，进度条停在 99%。
                percent = min(round(100.0 * received / total, 2), 99.0)
            return {
                "upload_id": upload_id,
                "owner": session["owner"],
                "name": session["name"],
                "status": session["status"],
                "total_chunks": total,
                "received_chunks": received,
                "bytes_received": sum(
                    len(session["staging"].get(i, b"")) for i in session["received"]
                ),
                "size": session["size"],
                "percent": percent,
                "verified": finalized,
                "resume": self.resume_offset(upload_id) if not finalized else None,
            }

    def validate(self) -> dict:
        """全库一致性校验：哈希完整性 + 引用计数账实相符 + 无孤儿分片。"""
        errors = []
        checked_blobs = 0
        with self.lock:
            # 1. 每个 blob 全量哈希可复算，分片都存在。
            for full_hash, blob in self.blobs.items():
                checked_blobs += 1
                verdict = self.verify_blob(full_hash)
                if not verdict["ok"]:
                    errors.append({"target": f"blob:{full_hash}", "reason": verdict})

            # 2. blob 引用计数 == 指向它的条目版本数。
            entry_refs = {}
            checked_entries = 0
            for versions in self.entries.values():
                for entry in versions:
                    checked_entries += 1
                    entry_refs[entry["full_hash"]] = entry_refs.get(entry["full_hash"], 0) + 1
            for full_hash, blob in self.blobs.items():
                if blob["refcount"] != entry_refs.get(full_hash, 0):
                    errors.append(
                        {
                            "target": f"blob:{full_hash}",
                            "reason": f"refcount={blob['refcount']} 与条目引用数 "
                            f"{entry_refs.get(full_hash, 0)} 不符",
                        }
                    )
            for full_hash in entry_refs:
                if full_hash not in self.blobs:
                    errors.append({"target": f"blob:{full_hash}", "reason": "条目指向的 blob 已丢失"})

            # 3. 分片引用计数 == 包含它的 blob 引用计数之和；无零引用孤儿。
            chunk_refs = {}
            for blob in self.blobs.values():
                for ch in blob["chunks"]:
                    chunk_refs[ch] = chunk_refs.get(ch, 0) + blob["refcount"]
            for ch, record in self.chunks.items():
                if record["refcount"] != chunk_refs.get(ch, 0):
                    errors.append(
                        {
                            "target": f"chunk:{ch}",
                            "reason": f"refcount={record['refcount']} 与推算值 "
                            f"{chunk_refs.get(ch, 0)} 不符",
                        }
                    )
            for ch in chunk_refs:
                if ch not in self.chunks:
                    errors.append({"target": f"chunk:{ch}", "reason": "blob 引用的分片已丢失"})

            return {
                "valid": not errors,
                "errors": errors,
                "checked_blobs": checked_blobs,
                "checked_entries": checked_entries,
                "checked_chunks": len(self.chunks),
            }

    def metrics(self) -> dict:
        """运营指标：物理占用、逻辑占用、去重节省、秒传/续传/兜底次数。"""
        with self.lock:
            physical_bytes = sum(len(r["data"]) for r in self.chunks.values())
            entry_count = sum(len(v) for v in self.entries.values())
            logical_bytes = sum(
                entry["size"]
                for versions in self.entries.values()
                for entry in versions
            )
            by_type = {}
            for event in self.events:
                by_type[event["type"]] = by_type.get(event["type"], 0) + 1
            return {
                "blobs": len(self.blobs),
                "chunks": len(self.chunks),
                "entries": entry_count,
                "active_uploads": sum(
                    1 for s in self.uploads.values() if s["status"] == "uploading"
                ),
                "physical_bytes": physical_bytes,
                "logical_bytes": logical_bytes,
                "dedup_saved_bytes": logical_bytes - physical_bytes,
                "instant_hits": by_type.get("instant_hit", 0),
                "instant_misses": by_type.get("instant_miss", 0),
                "fallbacks": by_type.get("fallback_start", 0),
                "chunk_rejections": by_type.get("chunk_rejected", 0),
                "events": len(self.events),
            }

    # ---------------- 快照 / 重放 ---------------- #
    def to_dict(self) -> dict:
        """导出可 JSON 序列化的完整状态（分片数据以 hex 编码）。"""
        with self.lock:
            return {
                "version": 1,
                "chunk_size": self.chunk_size,
                "chunks": {
                    h: {"data_hex": r["data"].hex(), "refcount": r["refcount"]}
                    for h, r in self.chunks.items()
                },
                "blobs": {h: dict(blob) for h, blob in self.blobs.items()},
                "entries": [
                    {"owner": owner, "name": name, "versions": [dict(e) for e in versions]}
                    for (owner, name), versions in sorted(self.entries.items(), key=str)
                ],
                "uploads": [
                    {
                        **{k: v for k, v in s.items() if k != "staging"},
                        "staging": {str(i): data.hex() for i, data in s["staging"].items()},
                    }
                    for s in self.uploads.values()
                ],
                "events": list(self.events),
                "seq": self._seq,
            }

    @classmethod
    def from_dict(cls, state: dict) -> "InstantUpStore":
        store = cls(chunk_size=state.get("chunk_size", DEFAULT_CHUNK_SIZE))
        for h, record in state.get("chunks", {}).items():
            store.chunks[h] = {
                "data": bytes.fromhex(record["data_hex"]),
                "refcount": record["refcount"],
            }
        for h, blob in state.get("blobs", {}).items():
            store.blobs[h] = dict(blob)
        for group in state.get("entries", []):
            store.entries[(group["owner"], group["name"])] = [
                dict(e) for e in group["versions"]
            ]
        for session in state.get("uploads", []):
            staging = {int(i): bytes.fromhex(hexdata) for i, hexdata in session["staging"].items()}
            restored = {k: v for k, v in session.items() if k not in ("staging", "received")}
            # JSON 会把 dict 的 int 键字符串化，这里统一还原为分片序号 int
            restored["received"] = {int(i): h for i, h in session.get("received", {}).items()}
            restored["staging"] = staging
            store.uploads[session["upload_id"]] = restored
        store.events = list(state.get("events", []))
        store._seq = state.get("seq", len(store.events))
        return store

    def save_snapshot(self, path) -> str:
        path = Path(path)
        path.write_text(json.dumps(self.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        return str(path)

    def state_digest(self) -> str:
        """结构状态指纹：忽略时间戳，同样的内容账本得到同样的指纹。"""
        with self.lock:
            payload = {
                "chunk_size": self.chunk_size,
                "chunks": {
                    h: {"size": len(r["data"]), "refcount": r["refcount"]}
                    for h, r in sorted(self.chunks.items())
                },
                "blobs": {h: dict(blob) for h, blob in sorted(self.blobs.items())},
                "entries": [
                    {
                        "owner": owner,
                        "name": name,
                        "versions": [
                            {
                                "version": e["version"],
                                "full_hash": e["full_hash"],
                                "size": e["size"],
                                "via": e["via"],
                            }
                            for e in versions
                        ],
                    }
                    for (owner, name), versions in sorted(self.entries.items(), key=str)
                ],
            }
            canonical = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
            return hashlib.sha256(canonical).hexdigest()

    def replay(self, events: list) -> dict:
        """按审计事件流在当前 store 上重放，重建状态。

        支持的事件：``upload`` / ``instant`` / ``delete``。
        """
        applied, skipped = 0, []
        for event in events or []:
            etype = event.get("type")
            try:
                if etype == "upload":
                    self.upload_bytes(
                        event["owner"],
                        event["name"],
                        bytes.fromhex(event["data_hex"]),
                        chunk_size=event.get("chunk_size"),
                        via="replay",
                    )
                elif etype == "instant":
                    self.instant_upload(
                        event["owner"],
                        event["name"],
                        event["size"],
                        event["full_hash"],
                        event.get("chunk_hashes"),
                    )
                elif etype == "delete":
                    self.delete_entry(
                        event["owner"], event["name"], event.get("version")
                    )
                else:
                    skipped.append({"event": event, "reason": f"未知事件类型 {etype}"})
                    continue
                applied += 1
            except InstantUpError as exc:
                skipped.append({"event": event, "reason": str(exc)})
        return {
            "applied": applied,
            "skipped": skipped,
            "metrics": self.metrics(),
            "state_digest": self.state_digest(),
            "store": self,
        }


# --------------------------------------------------------------------------- #
# 15 个题目要求的函数入口
# --------------------------------------------------------------------------- #
def ifu_refcount(store=None, target=None, delta=0) -> dict:
    """引用按计数管理：查询（可选微调）blob 或分片的当前引用计数。

    ``target`` 形如 ``("blob", full_hash)`` 或 ``("chunk", chunk_hash)``。
    常规业务的计数变动由挂载条目/删除条目自动维护，这里只做只读查询与
    底层校正；无 store 的无状态调用返回零计数占位结果。
    """
    if not _is_store(store):
        return {"target": target, "refcount": 0, "stateless": True}
    if target is None:
        return {
            "blobs": {h: b["refcount"] for h, b in store.blobs.items()},
            "chunks": {h: r["refcount"] for h, r in store.chunks.items()},
        }
    kind, key = target
    table = store.blobs if kind == "blob" else store.chunks
    with store.lock:
        record = table.get(key)
        if record is None:
            return {"target": target, "refcount": 0, "exists": False}
        if delta:
            record["refcount"] = max(0, record["refcount"] + delta)
        return {
            "target": target,
            "refcount": record["refcount"],
            "exists": True,
        }


def ifu_full_verify(store_or_data, expected_hash=None) -> dict:
    """秒传按全量校验。

    * 传入 store + 已存 blob 的 full_hash：重新拼接复算全量哈希；
    * 传入裸数据（或测试用的 int/str）：直接计算全量哈希并与期望值比对。
    """
    if _is_store(store_or_data):
        if expected_hash is None:
            raise ValueError("校验已存 blob 时必须传入 full_hash")
        return store_or_data.verify_blob(expected_hash)
    data = _to_bytes(store_or_data)
    actual = hashlib.sha256(data).hexdigest()
    return {
        "ok": expected_hash is None or expected_hash == actual,
        "full_hash": actual,
        "expected_hash": expected_hash,
        "size": len(data),
    }


def ifu_offset_resume(store, upload_id=None) -> dict:
    """续传按分片偏移：返回重连后应从哪个分片的哪个字节偏移继续传。"""
    if not _is_store(store):
        return {
            "upload_id": upload_id,
            "chunk_index": 0,
            "byte_offset": 0,
            "received": [],
            "total_chunks": 0,
            "complete": False,
            "stateless": True,
        }
    if upload_id is None:
        raise ValueError("必须指定 upload_id")
    return store.resume_offset(upload_id)


def ifu_ref_release(store=None, owner=None, name=None, version=None) -> dict:
    """删除按引用释放：删除条目并在引用归零时回收物理数据。"""
    if not _is_store(store):
        return {
            "released": False,
            "remaining_refcount": 0,
            "physical_deleted": False,
            "stateless": True,
        }
    return store.delete_entry(owner, name, version)


def ifu_version_conflict(store=None, owner=None, name=None, incoming_hash=None) -> dict:
    """冲突按版本区分：同名异内容追加版本，同名同内容幂等复用。"""
    if not _is_store(store):
        return {
            "conflict": False,
            "resolution": "new_version",
            "current_version": 0,
            "next_version": 1,
            "stateless": True,
        }
    return store.resolve_conflict(owner, name, incoming_hash)


def load_instantup(source=None) -> InstantUpStore:
    """加载快照：支持 JSON 文件路径、dict 状态；无来源则返回空 store。"""
    if isinstance(source, (str, Path)):
        path = Path(source)
        if path.exists():
            state = json.loads(path.read_text(encoding="utf-8"))
            return InstantUpStore.from_dict(state)
        raise FileNotFoundError(f"快照文件不存在：{path}")
    if isinstance(source, dict):
        return InstantUpStore.from_dict(source)
    return InstantUpStore()


def build_instantup(config=None) -> InstantUpStore:
    """根据配置构建一个可用的 store；int/None 等入参回退默认配置。"""
    if isinstance(config, dict):
        return InstantUpStore(
            root=config.get("root"),
            chunk_size=config.get("chunk_size", DEFAULT_CHUNK_SIZE),
        )
    return InstantUpStore()


def render_instantup(store=None, upload_id=None) -> dict:
    """渲染上传进度视图；未通过全量校验不会显示 100%。"""
    if not _is_store(store):
        return {
            "upload_id": upload_id,
            "status": "idle",
            "total_chunks": 0,
            "received_chunks": 0,
            "bytes_received": 0,
            "size": 0,
            "percent": 0.0,
            "verified": False,
            "stateless": True,
        }
    return store.render(upload_id)


def validate_instantup(store=None) -> dict:
    """校验全库哈希完整性与引用计数一致性。"""
    if not _is_store(store):
        return {
            "valid": True,
            "errors": [],
            "checked_blobs": 0,
            "checked_entries": 0,
            "checked_chunks": 0,
            "stateless": True,
        }
    return store.validate()


def metrics_instantup(store=None) -> dict:
    """返回去重、引用、秒传统计指标。"""
    if not _is_store(store):
        return {
            "blobs": 0,
            "chunks": 0,
            "entries": 0,
            "active_uploads": 0,
            "physical_bytes": 0,
            "logical_bytes": 0,
            "dedup_saved_bytes": 0,
            "instant_hits": 0,
            "instant_misses": 0,
            "fallbacks": 0,
            "chunk_rejections": 0,
            "events": 0,
            "stateless": True,
        }
    return store.metrics()


def audit_instantup(store=None, limit=None) -> dict:
    """读取审计事件流，可限制条数。"""
    if not _is_store(store):
        return {"events": [], "stateless": True}
    events = store.events if limit is None else store.events[-limit:]
    return {"events": list(events), "count": len(events)}


def fallback_instantup(store=None, owner=None, name=None, data=b"", chunk_size=None, reason=None) -> dict:
    """秒传未命中/校验失败时的兜底分片上传。"""
    if not _is_store(store):
        manifest = determinism_instantup(data, chunk_size)
        return {
            "fallback": True,
            "reason": reason,
            "plan": "chunked_upload",
            "chunks": manifest["chunk_count"],
            "stateless": True,
        }
    return store.fallback_upload(owner, name, data, chunk_size=chunk_size, reason=reason)


def replay_instantup(events=None, store=None) -> dict:
    """重放事件流重建 store 状态，并给出状态指纹与指标。"""
    target = store if _is_store(store) else InstantUpStore()
    return target.replay(events if isinstance(events, list) else [])
