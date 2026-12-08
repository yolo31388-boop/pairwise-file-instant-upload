# pairwise-file-instant-upload

## 领域

应用开发

## 主题

文件秒传与分片续传

## 说明

哈希按分块、引用按计数、续传按偏移。

## 目录

- `fullstack/__init__.py`
- `fullstack/instantup.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_instantup.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。
