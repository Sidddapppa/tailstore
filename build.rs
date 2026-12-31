use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

fn find_libtailscale_dir(manifest_dir: &Path) -> PathBuf {
    if let Ok(dir) = env::var("LIBTAILSCALE_DIR") {
        let p = PathBuf::from(dir);
        if p.join("tailscale.h").exists() {
            return p;
        }
        panic!("LIBTAILSCALE_DIR={} does not contain tailscale.h", p.display());
    }

    let zig_pkg = manifest_dir.join("zig-pkg");
    if let Ok(entries) = fs::read_dir(&zig_pkg) {
        for entry in entries.flatten() {
            let candidate = entry.path();
            if candidate.join("tailscale.h").exists() {
                return candidate;
            }
        }
    }

    panic!(
        "Could not locate libtailscale source directory. Set LIBTAILSCALE_DIR or run `zig build` to populate zig-pkg/."
    );
}

fn main() {
    println!("cargo:rerun-if-env-changed=LIBTAILSCALE_DIR");

    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    let libtailscale_dir = find_libtailscale_dir(&manifest_dir);

    let so_path = out_dir.join("libtailscale.so");
    let status = Command::new("go")
        .arg("build")
        .arg("-C")
        .arg(&libtailscale_dir)
        .arg("-buildmode=c-shared")
        .arg("-o")
        .arg(&so_path)
        .arg(".")
        .env("CGO_ENABLED", "1")
        .status()
        .expect("failed to invoke `go build` for libtailscale");

    if !status.success() {
        panic!("`go build` for libtailscale failed with status: {status}");
    }

    println!("cargo:rustc-link-search=native={}", out_dir.display());
    println!("cargo:rustc-link-lib=dylib=tailscale");
    println!("cargo:rustc-link-arg=-Wl,-rpath,{}", out_dir.display());
}
