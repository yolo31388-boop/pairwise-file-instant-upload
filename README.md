# pairwise-file-instant-upload

## 领域

应用开发

## 主题

文件秒传与分片续传

## 说明

哈希按分块、引用按计数、续传按偏移。六个线上问题与修复入口的对应关系：

| 线上问题 | 修复原则 | 入口函数 |
| --- | --- | --- |
| 进度条瞬间 100%、对方打不开 | 哈希按分块计算，全量校验不过永远不算完成 | `ifu_chunk_hash` |
| 两人同传同一文件，一份永久等待 | 引用按计数管理，相同内容只存一份物理数据 | `ifu_refcount` |
| 改一个字节仍判定已存在 | 秒传按全量校验（全量哈希+大小+分片清单三者一致） | `ifu_full_verify` |
| 断网重连从零开始 | 续传按分片偏移，服务端记录已收分片 | `ifu_offset_resume` |
| 删除后再传提示“文件已存在” | 删除按引用释放，计数归零才回收物理数据与存在性标记 | `ifu_ref_release` |
| 同名文件互相冲突 | 冲突按版本区分，同内容重复上传幂等复用 | `ifu_version_conflict` |

存储核心为 `InstantUpStore`：分片内容寻址（sha256）+ blob/分片两级引用计数
+ 分片上传会话（含暂存区与续传偏移），配套快照、审计、指标、事件重放能力，
仅依赖标准库。

## 目录

- `fullstack/__init__.py`
- `fullstack/instantup.py`：15 个入口函数 + `InstantUpStore` 存储核心
- `tests/test_instantup.py`：15 个参数化契约用例
- `tests/test_scenarios.py`：六个问题修复的端到端场景与生命周期用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。实现后：41 个用例全部通过。
