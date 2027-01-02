//! 构建脚本（M33）：把构建时存在的 `web/dist` 资源嵌入 `btd` 二进制（Windows/Linux 发布单文件
//! 自带 Web UI）。生成 `$OUT_DIR/embedded_assets.rs`（`EMBEDDED_ASSETS: &[(&str, &[u8])]`）；
//! 当 `web/dist` 不存在时生成空表（运行时回退文件系统 `web/dist` 或 404）。
//! 任一 `web/dist` 文件变化都会触发重新生成（`cargo:rerun-if-changed`）。

use std::env;
use std::fs;
use std::path::{Path, PathBuf};

fn main() {
    let manifest_dir =
        PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("缺少 CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir.join("..").join("..");
    let dist = repo_root.join("web").join("dist");
    println!("cargo:rerun-if-changed={}", dist.display());

    let mut entries: Vec<(String, PathBuf)> = Vec::new();
    if dist.is_dir() {
        collect(&dist, &dist, &mut entries);
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    for (_, path) in &entries {
        println!("cargo:rerun-if-changed={}", path.display());
    }

    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("缺少 OUT_DIR"));
    let generated = out_dir.join("embedded_assets.rs");
    let mut code = String::new();
    code.push_str(
        "// 由 crates/btd/build.rs 生成（M33）：构建时存在的 web/dist 资源（相对路径, 字节）。\n",
    );
    code.push_str("pub(crate) static EMBEDDED_ASSETS: &[(&str, &[u8])] = &[\n");
    for (rel, path) in &entries {
        let abs = path.to_string_lossy();
        code.push_str(&format!(
            "    ({:?}, include_bytes!({:?})),\n",
            rel,
            abs.as_ref()
        ));
    }
    code.push_str("];\n");
    fs::write(&generated, code).expect("写入 embedded_assets.rs 失败");
}

/// 递归收集 `dir` 下的普通文件（相对 `root` 的 `/` 连接路径与绝对路径）。
fn collect(root: &Path, dir: &Path, out: &mut Vec<(String, PathBuf)>) {
    let Ok(read) = fs::read_dir(dir) else {
        return;
    };
    for entry in read.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect(root, &path, out);
        } else if path.is_file() {
            if let Ok(rel) = path.strip_prefix(root) {
                let rel_str = rel
                    .components()
                    .map(|component| component.as_os_str().to_string_lossy().into_owned())
                    .collect::<Vec<_>>()
                    .join("/");
                out.push((rel_str, path));
            }
        }
    }
}
