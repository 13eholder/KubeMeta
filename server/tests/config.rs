// ADR-015：真实 server 二进制只从进程工作目录下的 server/config/config.toml 取配置，配置错误必须在 bind 前终止启动。
// 每个场景都在独立临时目录启动子进程；有界等待仅用于异常常驻时的挂起保护，不修改测试进程的工作目录与环境。
// 含合法地址的失败场景一律使用 127.0.0.1:0，避免与其他进程争用固定端口导致错误原因不再是配置本身。
// 每个拒绝场景断言自身的诊断类别，任何其他启动失败都不算通过。

use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::{env, fs};

const SERVER_BIN: &str = env!("CARGO_BIN_EXE_server");
const CONFIG_FILE: &str = "server/config/config.toml";

/// 有界等待只用于防止异常常驻的子进程让测试挂起。
const HANG_GUARD_TIMEOUT: Duration = Duration::from_secs(5);

/// 轮询间隔；标准库没有带超时的 wait，只能轮询 try_wait。
const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// 进程内唯一名称；结合进程 id 与纳秒时间戳隔离并发测试各自的临时目录。
fn unique_name() -> String {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let counter = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("kubemeta-config-{}-{counter}-{nanos}", std::process::id())
}

/// 子进程工作目录；Drop 时清理，避免在系统临时目录留下残留。
struct ConfigDir {
    path: PathBuf,
}

impl ConfigDir {
    fn new() -> Self {
        let path = env::temp_dir().join(unique_name());
        fs::create_dir(&path).expect("create temp dir");
        Self { path }
    }

    fn config_path(&self) -> PathBuf {
        self.path.join(CONFIG_FILE)
    }

    fn write_config(&self, contents: &str) {
        let path = self.config_path();
        fs::create_dir_all(path.parent().expect("config path parent"))
            .expect("create config parent");
        fs::write(&path, contents).expect("write server/config/config.toml");
    }
}

impl Drop for ConfigDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// 真实二进制子进程；Drop 时杀死并回收，测试提前 panic 也不会留下常驻进程。
struct ServerProcess {
    child: Option<Child>,
}

impl ServerProcess {
    /// 在给定工作目录启动真实二进制，父进程的工作目录与环境保持不变。
    fn spawn(dir: &ConfigDir, arguments: &[&str]) -> Self {
        let child = Command::new(SERVER_BIN)
            .current_dir(&dir.path)
            .args(arguments)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn server binary");
        Self { child: Some(child) }
    }

    /// 有界等待并回收；超时只用于挂起保护，随后杀死并回收子进程。
    fn wait_bounded(&mut self) -> Output {
        let deadline = Instant::now() + HANG_GUARD_TIMEOUT;
        let mut exited = false;
        while Instant::now() < deadline {
            let child = self.child.as_mut().expect("child alive");
            if child.try_wait().expect("poll server").is_some() {
                exited = true;
                break;
            }
            thread::sleep(POLL_INTERVAL);
        }

        let mut child = self.child.take().expect("child alive");
        if !exited {
            let _ = child.kill();
        }
        child.wait_with_output().expect("reap server")
    }

    /// 从 stderr 有界等待真实监听行；读取线程在子进程回收时随管道关闭退出。
    fn wait_for_listening_line(&mut self) -> String {
        let stderr = self
            .child
            .as_mut()
            .expect("child alive")
            .stderr
            .take()
            .expect("server stderr piped");
        let (sender, receiver) = mpsc::channel();
        thread::spawn(move || {
            let line = BufReader::new(stderr).lines().find_map(|line| match line {
                Ok(line) if line.starts_with("listening on ") => Some(line),
                Ok(_) | Err(_) => None,
            });
            let _ = sender.send(line);
        });

        receiver
            .recv_timeout(HANG_GUARD_TIMEOUT)
            .expect("timed out waiting for listening line")
            .expect("server exited before listening")
    }
}

impl Drop for ServerProcess {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// 断言进程因配置被拒绝，且报告了该场景对应的诊断。
/// 启动成功的二进制只会打印监听地址，因此该输出缺席也证明没走到监听状态。
fn assert_rejected(output: Output, diagnostic: &str) {
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.code().is_some_and(|code| code != 0),
        "expected rejected config to exit with non-zero code, got {:?}: {stderr}",
        output.status.code()
    );
    assert!(
        !stderr.contains("listening on"),
        "server reached listening: {stderr}"
    );
    assert!(
        stderr.contains(diagnostic),
        "expected {diagnostic:?} in stderr: {stderr}"
    );
}

#[test]
fn test_config_missing_rejected() {
    let dir = ConfigDir::new();
    assert_rejected(
        ServerProcess::spawn(&dir, &[]).wait_bounded(),
        "read config",
    );
}

#[test]
fn test_config_unreadable_rejected() {
    let dir = ConfigDir::new();
    let config_path = dir.config_path();
    fs::create_dir_all(config_path.parent().expect("config path parent"))
        .expect("create config parent");
    fs::create_dir(&config_path).expect("create config dir");
    assert_rejected(
        ServerProcess::spawn(&dir, &[]).wait_bounded(),
        "read config",
    );
}

#[test]
fn test_config_malformed_rejected() {
    let dir = ConfigDir::new();
    dir.write_config("listen_address = \n");
    assert_rejected(
        ServerProcess::spawn(&dir, &[]).wait_bounded(),
        "parse config",
    );
}

#[test]
fn test_config_invalid_address_rejected() {
    let dir = ConfigDir::new();
    dir.write_config("listen_address = \"127.0.0.1\"\n");
    assert_rejected(
        ServerProcess::spawn(&dir, &[]).wait_bounded(),
        "invalid socket address",
    );
}

#[test]
fn test_config_port_out_of_range_rejected() {
    let dir = ConfigDir::new();
    dir.write_config("listen_address = \"127.0.0.1:70000\"\n");
    assert_rejected(
        ServerProcess::spawn(&dir, &[]).wait_bounded(),
        "invalid socket address",
    );
}

#[test]
fn test_config_unknown_field_rejected() {
    let dir = ConfigDir::new();
    dir.write_config("listen_address = \"127.0.0.1:0\"\nnode_id = 1\n");
    assert_rejected(
        ServerProcess::spawn(&dir, &[]).wait_bounded(),
        "unknown field",
    );
}

#[test]
fn test_config_duplicate_field_rejected() {
    let dir = ConfigDir::new();
    let line = "listen_address = \"127.0.0.1:0\"\n";
    dir.write_config(&format!("{line}{line}"));
    assert_rejected(
        ServerProcess::spawn(&dir, &[]).wait_bounded(),
        "duplicate key",
    );
}

#[test]
fn test_config_missing_listen_address_rejected() {
    let dir = ConfigDir::new();
    dir.write_config("# 缺少必填字段 listen_address\n");
    assert_rejected(
        ServerProcess::spawn(&dir, &[]).wait_bounded(),
        "missing field",
    );
}

#[test]
fn test_config_legacy_cli_argument_rejected() {
    let dir = ConfigDir::new();
    dir.write_config("listen_address = \"127.0.0.1:0\"\n");
    let arguments = ["--listen-address", "127.0.0.1:0"];
    let mut process = ServerProcess::spawn(&dir, &arguments);
    assert_rejected(process.wait_bounded(), "unexpected argument");
}

#[test]
fn test_config_listen_address_served() {
    let dir = ConfigDir::new();
    dir.write_config("listen_address = \"127.0.0.1:0\"\n");
    let mut process = ServerProcess::spawn(&dir, &[]);
    let line = process.wait_for_listening_line();
    let address = line
        .strip_prefix("listening on ")
        .expect("listening line prefix")
        .parse::<SocketAddr>()
        .expect("parse listening address");

    assert!(
        address.ip().is_loopback(),
        "expected loopback address: {address}"
    );
    assert_ne!(address.port(), 0, "expected an allocated listening port");
    TcpStream::connect(address).expect("connect to listening server");
}
