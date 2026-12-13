//! `peer_smol`：smol 装配的长测 peer。

fn main() -> std::process::ExitCode {
    smol::block_on(socks_mem_longtest::rt_smol::run_main())
}
