# fixtures

测试夹具目录（见 `docs/plan.md` §3.1）。

- M1 起在此放置固定的 `.torrent` 夹具（`single-one-piece.torrent`、`single-exact.torrent`、`multi-mixed.torrent`），期望值写死进测试。
- 夹具只含元数据，不含对应的数据文件；数据文件由 `fixturegen`（M3 起）在测试时生成到临时目录。
