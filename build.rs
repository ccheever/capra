use ibex_compile::{CompileOptions, compile_source};
use ibex_ts::{
    CEmitOptions, ContractMode, check_and_certify_path, compile_to_ibc, emit_c, emit_rs,
    format_diagnostics_human,
};
use std::path::{Path, PathBuf};

fn compile_ibx_kernel(stem: &str, path: &str, prefix: &str, out_dir: &Path) {
    println!("cargo:rerun-if-changed={path}");

    let checked = check_and_certify_path(Path::new(path), true).unwrap_or_else(|diags| {
        let pretty = format_diagnostics_human(&diags);
        panic!("ibex-ts certification failed for {path}:\n{pretty}");
    });

    // 1. Strict ISO C11 native kernel compiled with -O3 -ffp-contract=off -fno-fast-math.
    let c_src = emit_c(
        &checked.module,
        &CEmitOptions {
            emit_main: false,
            symbol_prefix: prefix.to_owned(),
            fast_build: false,
            ubsan: false,
            contracts: ContractMode::Erase,
        },
    );
    let c_path = out_dir.join(format!("{stem}_ibx.c"));
    std::fs::write(&c_path, &c_src).expect("write generated C11 kernel");

    cc::Build::new()
        .file(&c_path)
        .opt_level(3)
        .flag("-std=c11")
        .flag("-pedantic-errors")
        .flag("-ffp-contract=off")
        .flag("-fno-fast-math")
        .flag("-Wall")
        .flag("-Wextra")
        .compile(&format!("capra_{stem}_ibx"));

    // 2. Safe zero-`unsafe` Rust FFI wrapper (included inside a module via `include!`).
    // Strip the crate/file-level `#![allow(...)]` attribute because `include!` inside a `mod {}`
    // block cannot contain inner attributes; the enclosing module applies `#[allow(...)]`.
    let rs_src = emit_rs(&checked.module, prefix, None);
    let rs_body = rs_src.replace("#![allow(dead_code, clippy::all)]", "");
    std::fs::write(out_dir.join(format!("{stem}_ibx.rs")), rs_body)
        .expect("write generated Rust FFI wrapper");

    // 3. Matching .ibc bytecode for bit-exact C11 <-> VM parity tests.
    let parity_ibc = compile_to_ibc(&checked.module, false)
        .unwrap_or_else(|e| panic!("failed to compile {path} to .ibc for parity: {e}"));
    std::fs::write(out_dir.join(format!("{stem}_ibx.ibc")), parity_ibc)
        .expect("write generated .ibc parity module");
}

fn compile_ts_handler(stem: &str, path: &str, out_dir: &Path) {
    println!("cargo:rerun-if-changed={path}");
    let src = std::fs::read_to_string(path)
        .unwrap_or_else(|e| panic!("failed to read {path}: {e}"));
    let ibc = compile_source(
        &src,
        &CompileOptions {
            is_typescript: true,
            is_script: false,
            return_module_namespace: true,
            filename: path.to_owned(),
            ..CompileOptions::default()
        },
    )
    .unwrap_or_else(|e| panic!("failed to compile {path} to .ibc: {e:?}"));
    std::fs::write(out_dir.join(format!("{stem}.ibc")), ibc)
        .expect("write compiled handler .ibc");
}

fn main() {
    let out_dir = PathBuf::from(std::env::var("OUT_DIR").expect("OUT_DIR"));
    compile_ibx_kernel("rollout", "kernels/rollout.ibx.ts", "capra_rollout_", &out_dir);
    compile_ts_handler("api", "handlers/api.ts", &out_dir);
}
