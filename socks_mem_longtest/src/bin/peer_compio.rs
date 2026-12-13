//! `peer_compio`：compio 装配的长测 peer。

#[compio::main]
async fn main() -> std::process::ExitCode {
    socks_mem_longtest::rt_compio::run_main().await
}
