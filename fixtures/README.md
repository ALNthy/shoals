# fixtures

测试夹具目录（见 `docs/plan.md` §3.1）。夹具只含元数据，不含对应的数据文件。

| 文件 | 内容 |
| --- | --- |
| `single-one-piece.torrent` | 单文件 `hello.bin`，1000 B，piece 16384，1 个 piece |
| `single-exact.torrent` | 单文件 `exact.bin`，32768 B，piece 16384，2 个完整 piece |
| `multi-mixed.torrent` | 多文件 `multi-mixed/`：`a.txt` 20000 B、`sub/b.bin` 5000 B、`empty.txt` 0 B；piece 16384，共 2 个 piece，piece 1 跨文件 |

- 三个夹具的 tracker 均为 `http://tracker.invalid/announce`。
- `pieces` 中的哈希是确定性占位值：第 i 个 piece 哈希 = `SHA-1("shoals-fixture:<夹具名>:<i>")`。
- `info_hash` 期望值写死在测试中，生成时经 Python `hashlib` 与 `sha1sum` 两套独立实现对 `info` 原始字节交叉核对：
  - single-one-piece：`1ac5c18b7e7f335d65230283fa7182f8fe1ceba0`
  - single-exact：`e7d445c641467485a109bfaa0cfca4e49c2aeecc`
  - multi-mixed：`ebb52f02007b82724de5afe975c60a8974a29750`
