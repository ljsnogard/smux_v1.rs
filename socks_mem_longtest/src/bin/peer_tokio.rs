//! `peer_tokio`：tokio 装配的长测 peer。

#[tokio::main]
async fn main() -> std::process::ExitCode {
    socks_mem_longtest::rt_tokio::run_main().await
}
