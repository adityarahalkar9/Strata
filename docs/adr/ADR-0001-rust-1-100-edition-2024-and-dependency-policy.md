# ADR-0001: Rust 1.100.1, Edition 2024, and Dependency Policy

- **Status:** Accepted
- **Date:** 2026-11-28

## Context
Strata is a long-lived distributed systems infrastructure project requiring memory safety, predictable latency, cross-platform Windows 11 / Linux support, and zero hidden nightly dependencies.

## Decision
1. Pin the stable Rust toolchain to **`1.100.1`** via `rust-toolchain.toml` and use **Rust Edition `2024`** across all workspace crates.
2. Commit `Cargo.lock` to version control so all builds and CI runs use `--locked`.
3. Never use nightly Rust or unstable compiler features in production crates (dedicated fuzzing/sanitizer jobs may use isolated toolchains when documented).
4. Pin core verified dependencies: `openraft 0.10.2`, `egui 0.37.0`, `eframe 0.37.0`, `egui_plot 0.38.0`, `tokio 1.54.1`, `rustls 0.23.46`, `prost 0.14.x`, `sqlx` (latest stable `0.8.x`/`0.9.x` verified at lockfile generation), and `wgpu` matched to `eframe 0.37.0`.

## Consequences
- Reproducible builds across Windows 11, Ubuntu 24.04 LTS, and WSL2.
- Clean adoption of Rust 1.100.1 features (including stable `!` never type and Cargo unused-dependency checks) without unstable flags.
- Lockfile generation requires a Rust `1.100.1+` toolchain with crates.io access.
