//! Sets `subetha_io_uring` on Linux targets whose architecture the io-uring
//! crate ships bindings for: x86_64, aarch64, riscv64, loongarch64 and
//! powerpc64, the list that names io-uring's target in Cargo.toml. The
//! io_uring backends of `dgram` and `kernel_async_ring` compile only under it.

const IO_URING_ARCHES: [&str; 5] = ["x86_64", "aarch64", "riscv64", "loongarch64", "powerpc64"];

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rustc-check-cfg=cfg(subetha_io_uring)");
    let os = std::env::var("CARGO_CFG_TARGET_OS").expect("cargo sets CARGO_CFG_TARGET_OS for a build script");
    let arch = std::env::var("CARGO_CFG_TARGET_ARCH").expect("cargo sets CARGO_CFG_TARGET_ARCH for a build script");
    if os == "linux" && IO_URING_ARCHES.contains(&arch.as_str()) {
        println!("cargo::rustc-cfg=subetha_io_uring");
    }
}
