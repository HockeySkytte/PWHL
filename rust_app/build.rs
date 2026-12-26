use std::env;
use std::fs;
use std::path::{Path, PathBuf};

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=DUCKDB_LIB_DIR");

    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if target_os != "linux" {
        return;
    }

    // Ensure the compiled binary can always resolve `libduckdb.so` from its own
    // directory ($ORIGIN) or system lib paths without needing LD_LIBRARY_PATH.
    println!("cargo:rustc-link-arg=-Wl,-rpath,$ORIGIN");
    println!("cargo:rustc-link-arg=-Wl,-rpath,/usr/local/lib");

    let lib_src_dir = env::var("DUCKDB_LIB_DIR")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| env::var("DEP_DUCKDB_INCLUDE").ok())
        .map(PathBuf::from);

    if let Some(src_dir) = lib_src_dir {
        println!("cargo:rustc-link-arg=-Wl,-rpath,{}", src_dir.display());
        let src_so = src_dir.join("libduckdb.so");
        if src_so.is_file() {
            if let Some(profile_dir) = env::var("OUT_DIR")
                .ok()
                .and_then(|o| find_profile_dir(Path::new(&o)))
            {
                let dst_so = profile_dir.join("libduckdb.so");
                if let Err(err) = fs::copy(&src_so, &dst_so) {
                    println!(
                        "cargo:warning=Could not copy {} to {}: {err}",
                        src_so.display(),
                        dst_so.display()
                    );
                }
            }
        }
    }
}

fn find_profile_dir(out_dir: &Path) -> Option<PathBuf> {
    // OUT_DIR = <target>/<profile>/build/<pkg>-<hash>/out
    let mut cur = out_dir;
    while let Some(parent) = cur.parent() {
        if cur.file_name().and_then(|n| n.to_str()) == Some("build") {
            return Some(parent.to_path_buf());
        }
        cur = parent;
    }
    None
}
