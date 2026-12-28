//! The service binary end to end: a real process with Python workers, driven over HTTP.
//!
//! Blocks here use only Python's standard library, so the tests need `python3` and nothing
//! else. `MAGE_SERVICE_TEST_PYTHON` picks another interpreter.

use std::fmt::Write as _;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

const TOKEN: &str = "test-token-0123456789";
const READ_TOKEN: &str = "read-token-0123456789";

fn worker() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../runtime/worker.py")
}

fn python() -> String {
    std::env::var("MAGE_SERVICE_TEST_PYTHON").unwrap_or_else(|_| "python3".into())
}

/// The port in the service's "serves ... on http://host:port" line.
fn listening_port(log: &str) -> Option<u16> {
    let line = log.lines().find(|l| l.contains(" serves "))?;
    let address = line.split("on http://").nth(1)?.split_whitespace().next()?;
    address.rsplit(':').next()?.parse().ok()
}

struct Service {
    dir: tempfile::TempDir,
    port: u16,
    child: Option<Child>,
}

const BLOCKS: &[(&str, &str)] = &[
    (
        "data_loaders/load.py",
        "@data_loader\ndef load(*args, **kwargs):\n    print('loading', kwargs.get('n', 3))\n    return {'values': list(range(int(kwargs.get('n', 3))))}\n",
    ),
    (
        "transformers/total.py",
        "@transformer\ndef total(data, *args, **kwargs):\n    return {'total': sum(data['values'])}\n\n@test\ndef positive(output, *args):\n    assert output['total'] >= 0\n",
    ),
    (
        "transformers/flaky.py",
        "import os\n\n@transformer\ndef flaky(data, *args, **kwargs):\n    marker = os.path.join(kwargs['marker_dir'], 'attempts')\n    n = int(open(marker).read()) + 1 if os.path.exists(marker) else 1\n    open(marker, 'w').write(str(n))\n    if n < 3:\n        raise ValueError(f'attempt {n} fails')\n    return n\n",
    ),
    (
        "transformers/broken.py",
        "@transformer\ndef broken(data, *args, **kwargs):\n    raise RuntimeError('this block always fails')\n",
    ),
    (
        "transformers/after_broken.py",
        "@transformer\ndef after(data, *args, **kwargs):\n    return data\n",
    ),
    (
        "data_loaders/environ.py",
        "import os\n\n@data_loader\ndef environ(*args, **kwargs):\n    return {'names': sorted(os.environ)}\n",
    ),
    (
        "data_loaders/probe.py",
        "import os\n\n@data_loader\ndef probe(*args, **kwargs):\n    try:\n        input()\n        stdin = 'read'\n    except EOFError:\n        stdin = 'eof'\n    status = os.system('test -e /dev/fd/3 && exit 3; test -e /dev/fd/4 && exit 4; exit 0')\n    return {'stdin': stdin, 'child': os.waitstatus_to_exitcode(status)}\n",
    ),
    (
        "data_loaders/thing.py",
        "@data_loader\ndef thing(*args, **kwargs):\n    return {1, 2}\n",
    ),
    (
        "conditionals/gate.py",
        "@condition\ndef evaluate_condition(data, *args, **kwargs):\n    return kwargs.get('gate') == 'open'\n",
    ),
    (
        "transformers/slow.py",
        "import os, time\n\n@transformer\ndef slow(data, *args, **kwargs):\n    open(os.path.join(kwargs['marker_dir'], 'pid'), 'w').write(str(os.getpid()))\n    time.sleep(float(kwargs.get('seconds', 30)))\n    return 1\n",
    ),
];

fn manifest(once_trigger: bool) -> Value {
    let block = |uuid: &str, kind: &str, file: &str, upstream: &[&str]| {
        json!({"uuid": uuid, "type": kind, "language": "python", "file": file, "sha256": "0",
               "upstream": upstream})
    };
    let mut flaky = block("flaky", "transformer", "transformers/flaky.py", &["load"]);
    flaky["retry"] = json!({"retries": 2, "delay_seconds": 0.1, "max_delay_seconds": 1.0,
                            "exponential_backoff": false});
    let triggers = if once_trigger {
        json!([{"name": "first", "kind": "time", "schedule": "@once", "active": true}])
    } else {
        json!([])
    };
    json!({
        "schema_version": 1,
        "service": {"name": "test-service", "project": "proj", "exported_at": "2026-10-10T00:00:00Z",
                    "mage_version": "test", "source_sha256": "abc"},
        "pipelines": [
            {"uuid": "sum", "name": "sum", "max_concurrent_runs": 2, "variables": {"n": 4},
             "blocks": [block("load", "data_loader", "data_loaders/load.py", &[]),
                        block("total", "transformer", "transformers/total.py", &["load"])],
             "triggers": triggers},
            {"uuid": "retry", "name": "retry", "max_concurrent_runs": 1,
             "blocks": [block("load", "data_loader", "data_loaders/load.py", &[]), flaky]},
            {"uuid": "fails", "name": "fails", "max_concurrent_runs": 1,
             "blocks": [block("load", "data_loader", "data_loaders/load.py", &[]),
                        block("broken", "transformer", "transformers/broken.py", &["load"]),
                        block("after", "transformer", "transformers/after_broken.py", &["broken"])]},
            {"uuid": "environ", "name": "environ", "max_concurrent_runs": 1,
             "blocks": [block("environ", "data_loader", "data_loaders/environ.py", &[])]},
            {"uuid": "probe", "name": "probe", "max_concurrent_runs": 1,
             "blocks": [block("probe", "data_loader", "data_loaders/probe.py", &[])]},
            {"uuid": "thing", "name": "thing", "max_concurrent_runs": 1,
             "blocks": [block("thing", "data_loader", "data_loaders/thing.py", &[])]},
            {"uuid": "slow", "name": "slow", "max_concurrent_runs": 1,
             "blocks": [block("load", "data_loader", "data_loaders/load.py", &[]),
                        block("slow", "transformer", "transformers/slow.py", &["load"])]},
            {"uuid": "follow", "name": "follow", "max_concurrent_runs": 1,
             "blocks": [block("load", "data_loader", "data_loaders/load.py", &[])],
             "triggers": [{"name": "after_thing", "kind": "after_run", "active": true,
                           "after_pipeline": "thing", "variables": {"n": 2}}]},
            {"uuid": "gated", "name": "gated", "max_concurrent_runs": 1,
             "blocks": [block("load", "data_loader", "data_loaders/load.py", &[]),
                        {"uuid": "rusty", "type": "transformer", "language": "rust",
                         "file": "transformers/rusty.rs", "sha256": "0", "upstream": ["load"],
                         "binary": "bin/always-fails", "conditions": ["gate"]},
                        block("after", "transformer", "transformers/after_broken.py", &["rusty"])],
             "conditionals": [{"uuid": "gate", "file": "conditionals/gate.py", "sha256": "0"}]},
            {"uuid": "on_failure", "name": "on_failure", "max_concurrent_runs": 1,
             "blocks": [block("load", "data_loader", "data_loaders/load.py", &[])],
             "triggers": [{"name": "after_fails", "kind": "after_run", "active": true,
                           "after_pipeline": "fails", "after_status": "failed"}]}
        ]
    })
}

impl Service {
    /// A service with its own manifest and block files.
    fn with_manifest(manifest: &Value, files: &[(&str, &str)]) -> Service {
        let dir = tempfile::tempdir().unwrap();
        for (file, code) in files {
            let path = dir.path().join("proj").join(file);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, code).unwrap();
        }
        std::fs::write(dir.path().join("service.json"), manifest.to_string()).unwrap();
        Service {
            dir,
            port: 0,
            child: None,
        }
    }

    fn create(once_trigger: bool) -> Service {
        let dir = tempfile::tempdir().unwrap();
        for (file, code) in BLOCKS {
            let path = dir.path().join("proj").join(file);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, code).unwrap();
        }
        std::fs::write(
            dir.path().join("service.json"),
            manifest(once_trigger).to_string(),
        )
        .unwrap();
        // A Rust block's program that fails whenever it starts: a skipped block never does.
        std::fs::write(dir.path().join("proj/transformers/rusty.rs"), "").unwrap();
        let program = dir.path().join("bin/always-fails");
        std::fs::create_dir_all(program.parent().unwrap()).unwrap();
        std::fs::write(&program, "#!/bin/sh\necho 'the block ran' >&2\nexit 3\n").unwrap();
        std::fs::set_permissions(
            &program,
            std::os::unix::fs::PermissionsExt::from_mode(0o755),
        )
        .unwrap();
        Service {
            dir,
            port: 0,
            child: None,
        }
    }

    fn start(&mut self, extra: &[(&str, &str)]) {
        let log_path = self.dir.path().join("service.log");
        let log = std::fs::File::create(&log_path).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_mage-service"));
        command
            .arg("serve")
            .env("MAGE_SERVICE_DIR", self.dir.path())
            .env("MAGE_SERVICE_WORKER", worker())
            .env("MAGE_SERVICE_PYTHON", python())
            // The service picks a free port and logs it: a port chosen here could be taken
            // before the service binds it.
            .env("MAGE_SERVICE_PORT", "0")
            .env("MAGE_SERVICE_TOKEN", TOKEN)
            .env("MAGE_SERVICE_READ_TOKEN", READ_TOKEN)
            .env("MAGE_SERVICE_SHUTDOWN_SECONDS", "2")
            .stdout(log.try_clone().unwrap())
            .stderr(log);
        for (key, value) in extra {
            command.env(key, value);
        }
        self.child = Some(command.spawn().unwrap());
        let deadline = Instant::now() + Duration::from_secs(60);
        while Instant::now() < deadline {
            let text = std::fs::read_to_string(&log_path).unwrap_or_default();
            if let Some(port) = listening_port(&text) {
                self.port = port;
                if let Ok((200, _)) = self.request("GET", "/healthz", None, None) {
                    return;
                }
            }
            if self.child.as_mut().unwrap().try_wait().unwrap().is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let exited = self.child.as_mut().unwrap().try_wait().unwrap();
        let text = std::fs::read_to_string(&log_path).unwrap_or_default();
        let lines: Vec<&str> = text.lines().collect();
        let tail = lines[lines.len().saturating_sub(30)..].join("\n");
        panic!("the service did not start (exited: {exited:?}):\n{tail}");
    }

    fn request(
        &self,
        method: &str,
        path: &str,
        token: Option<&str>,
        body: Option<&Value>,
    ) -> std::io::Result<(u16, Value)> {
        self.request_text(
            method,
            path,
            token,
            &body.map(Value::to_string).unwrap_or_default(),
        )
    }

    /// A request with the body as written, for JSON a `Value` cannot hold.
    fn request_text(
        &self,
        method: &str,
        path: &str,
        token: Option<&str>,
        body: &str,
    ) -> std::io::Result<(u16, Value)> {
        self.request_with(method, path, token, body, &[])
    }

    fn request_with(
        &self,
        method: &str,
        path: &str,
        token: Option<&str>,
        body: &str,
        headers: &[(&str, &str)],
    ) -> std::io::Result<(u16, Value)> {
        let extra: String = headers
            .iter()
            .fold(String::new(), |mut out, (name, value)| {
                let _ = write!(out, "{name}: {value}\r\n");
                out
            });
        let mut stream = TcpStream::connect(("127.0.0.1", self.port))?;
        stream.set_read_timeout(Some(Duration::from_secs(120)))?;
        let auth = token
            .map(|t| format!("Authorization: Bearer {t}\r\n"))
            .unwrap_or_default()
            + &extra;
        write!(
            stream,
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )?;
        let mut response = String::new();
        stream.read_to_string(&mut response)?;
        let status = response[9..12].parse().unwrap_or(0);
        let text = response.split_once("\r\n\r\n").map_or("", |(_, b)| b);
        Ok((
            status,
            serde_json::from_str(text).unwrap_or(Value::String(text.into())),
        ))
    }

    fn post(&self, path: &str, body: &Value) -> (u16, Value) {
        self.request("POST", path, Some(TOKEN), Some(body)).unwrap()
    }

    fn get(&self, path: &str) -> (u16, Value) {
        self.request("GET", path, Some(TOKEN), None).unwrap()
    }

    fn signal(&mut self, signal: &str) {
        let pid = self.child.as_ref().unwrap().id().to_string();
        Command::new("kill").args([signal, &pid]).status().unwrap();
        let child = self.child.as_mut().unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        while Instant::now() < deadline {
            if child.try_wait().unwrap().is_some() {
                self.child = None;
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("the service did not stop after {signal}");
    }

    fn markers(&self) -> PathBuf {
        let path = self.dir.path().join("markers");
        std::fs::create_dir_all(&path).unwrap();
        path
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn wait_status(service: &Service, id: &str, wanted: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (_, run) = service.get(&format!("/v1/runs/{id}"));
        if run["status"] == wanted {
            return run;
        }
        assert!(
            Instant::now() < deadline,
            "run {id} never became {wanted}: {run}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn runs_complete_and_return_their_blocks_when_waited_for() {
    let mut service = Service::create(false);
    service.start(&[]);

    let (status, run) = service.post(
        "/v1/pipelines/sum/runs?wait=60",
        &json!({"variables": {"n": 5}}),
    );
    assert_eq!(status, 201, "{run}");
    assert_eq!(run["status"], "completed", "{run}");
    let blocks: Vec<_> = run["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["status"].clone())
        .collect();
    assert_eq!(blocks, vec!["completed", "completed"]);
    let output = &run["blocks"][1]["outputs"][0];
    assert_eq!(output["kind"], "json");
    let total: Value =
        serde_json::from_str(&std::fs::read_to_string(output["path"].as_str().unwrap()).unwrap())
            .unwrap();
    assert_eq!(total, json!({"total": 10}));

    // Logs keep what the blocks printed, per block.
    let (_, logs) = service.get(&format!(
        "/v1/runs/{}/logs?block=load",
        run["id"].as_str().unwrap()
    ));
    let lines: Vec<_> = logs["lines"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l["message"].as_str().unwrap().to_string())
        .collect();
    assert!(lines.iter().any(|l| l == "loading 5"), "{lines:?}");
    // A reader that follows the run asks for the lines after the ones it has.
    let id = run["id"].as_str().unwrap();
    let (_, all) = service.get(&format!("/v1/runs/{id}/logs"));
    let total = all["lines"].as_array().unwrap().len();
    assert_eq!(all["next"], json!(total));
    let (_, rest) = service.get(&format!("/v1/runs/{id}/logs?after=1"));
    assert_eq!(rest["lines"].as_array().unwrap().len(), total - 1);
    assert_eq!(rest["lines"][0], all["lines"][1]);
    let (_, none) = service.get(&format!("/v1/runs/{id}/logs?after={}", total + 5));
    assert_eq!(
        (
            none["lines"].as_array().unwrap().len(),
            none["next"].clone()
        ),
        (0, json!(total))
    );

    // The same idempotency key returns the first run.
    let (first_status, first) = service.post(
        "/v1/pipelines/sum/runs?wait=60",
        &json!({"idempotency_key": "k1"}),
    );
    let (again_status, again) =
        service.post("/v1/pipelines/sum/runs", &json!({"idempotency_key": "k1"}));
    assert_eq!((first_status, again_status), (201, 200));
    assert_eq!(first["id"], again["id"]);

    let (status, _) = service.post("/v1/pipelines/missing/runs", &json!({}));
    assert_eq!(status, 404);
}

#[test]
fn integers_too_large_for_64_bits_are_refused_not_rounded() {
    let mut service = Service::create(false);
    service.start(&[]);

    let (status, body) = service
        .request_text(
            "POST",
            "/v1/pipelines/sum/runs",
            Some(TOKEN),
            r#"{"variables": {"customer": 123456789012345678901234567890}}"#,
        )
        .unwrap();

    assert_eq!(status, 400, "{body}");
    assert!(
        body.to_string().contains("123456789012345678901234567890"),
        "{body}"
    );
    // The largest 64-bit integers pass.
    let (status, _) = service
        .request_text(
            "POST",
            "/v1/pipelines/sum/runs",
            Some(TOKEN),
            r#"{"variables": {"customer": 18446744073709551615}}"#,
        )
        .unwrap();
    assert_eq!(status, 201);
}

#[test]
fn a_run_answers_with_a_blocks_output() {
    let mut service = Service::create(false);
    service.start(&[]);

    let (status, run) = service.post(
        "/v1/pipelines/sum/runs?wait=60&output=total",
        &json!({"variables": {"n": 5}}),
    );
    assert_eq!(status, 201, "{run}");
    assert_eq!(run["output"], json!({"total": 10}), "{run}");
    assert!(run.get("output_url").is_none());

    let id = run["id"].as_str().unwrap();
    assert_eq!(
        service.get(&format!("/v1/runs/{id}/output?block=total")),
        (200, json!({"total": 10}))
    );
    let (status, error) = service.get(&format!("/v1/runs/{id}/output?block=nope"));
    assert_eq!(status, 404);
    assert!(
        error["error"]
            .as_str()
            .unwrap()
            .contains("has no block nope"),
        "{error}"
    );
    let (status, error) = service.get(&format!("/v1/runs/{id}/output?block=total&index=3"));
    assert_eq!(status, 404);
    assert!(
        error["error"].as_str().unwrap().contains("has no output 3"),
        "{error}"
    );

    // A pickled output is not served: the response points at it and the URL says why.
    let (_, run) = service.post("/v1/pipelines/thing/runs?wait=60&output=thing", &json!({}));
    assert!(run.get("output").is_none(), "{run}");
    let url = run["output_url"].as_str().unwrap().to_string();
    let (status, error) = service.get(&url);
    assert_eq!(status, 415);
    assert!(
        error["error"]
            .as_str()
            .unwrap()
            .contains("only Python can read"),
        "{error}"
    );
}

#[test]
fn tokens_separate_reading_from_running() {
    let mut service = Service::create(false);
    service.start(&[]);

    let (status, _) = service.request("GET", "/v1/runs", None, None).unwrap();
    assert_eq!(status, 401);
    let (status, _) = service
        .request("GET", "/v1/runs", Some(READ_TOKEN), None)
        .unwrap();
    assert_eq!(status, 200);
    let (status, body) = service
        .request(
            "POST",
            "/v1/pipelines/sum/runs",
            Some(READ_TOKEN),
            Some(&json!({})),
        )
        .unwrap();
    assert_eq!(status, 403, "{body}");
    let (status, _) = service
        .request("GET", "/v1/runs", Some("wrong-token"), None)
        .unwrap();
    assert_eq!(status, 401);
    // Health and metrics carry no data and need no token.
    let (status, _) = service.request("GET", "/healthz", None, None).unwrap();
    assert_eq!(status, 200);
    let (status, metrics) = service.request("GET", "/metrics", None, None).unwrap();
    assert_eq!(status, 200);
    assert!(metrics.as_str().unwrap().contains("mage_service_up 1"));
}

#[test]
fn retries_recover_and_failures_stop_downstream_blocks() {
    let mut service = Service::create(false);
    service.start(&[]);
    let markers = service.markers();

    let (_, run) = service.post(
        "/v1/pipelines/retry/runs?wait=60",
        &json!({"variables": {"marker_dir": markers}}),
    );
    assert_eq!(run["status"], "completed", "{run}");
    assert_eq!(run["blocks"][1]["attempts"], 3);

    let (_, run) = service.post("/v1/pipelines/fails/runs?wait=60", &json!({}));
    assert_eq!(run["status"], "failed");
    assert!(
        run["error"]
            .as_str()
            .unwrap()
            .contains("Block broken failed"),
        "{run}"
    );
    let statuses: Vec<_> = run["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["status"].clone())
        .collect();
    assert_eq!(statuses, vec!["completed", "failed", "upstream_failed"]);
    assert!(
        run["blocks"][1]["error"]
            .as_str()
            .unwrap()
            .contains("this block always fails")
    );

    let (_, metrics) = service.request("GET", "/metrics", None, None).unwrap();
    assert!(
        metrics
            .as_str()
            .unwrap()
            .contains("mage_service_runs{pipeline=\"fails\",status=\"failed\"} 1")
    );
}

#[test]
fn a_cancelled_run_stops_its_block_process() {
    let mut service = Service::create(false);
    service.start(&[]);
    let markers = service.markers();

    let (_, run) = service.post(
        "/v1/pipelines/slow/runs",
        &json!({"variables": {"marker_dir": markers, "seconds": 60}}),
    );
    let id = run["id"].as_str().unwrap().to_string();
    let pid_file = markers.join("pid");
    let deadline = Instant::now() + Duration::from_secs(60);
    while !pid_file.exists() {
        assert!(Instant::now() < deadline, "the slow block never started");
        std::thread::sleep(Duration::from_millis(100));
    }
    let pid = std::fs::read_to_string(&pid_file).unwrap();

    let (status, body) = service.post(&format!("/v1/runs/{id}/cancel"), &json!({}));
    assert_eq!((status, body["cancelling"].clone()), (200, json!(true)));
    let run = wait_status(&service, &id, "cancelled");
    assert_eq!(run["blocks"][1]["status"], "cancelled", "{run}");
    let alive = Command::new("kill")
        .args(["-0", pid.trim()])
        .status()
        .unwrap()
        .success();
    assert!(!alive, "the block's worker process is still running");

    // The service runs the next run normally.
    let (_, run) = service.post("/v1/pipelines/sum/runs?wait=60", &json!({}));
    assert_eq!(run["status"], "completed");
}

/// The service's open files and resident memory (KB), read with lsof and ps.
fn footprint(pid: u32) -> (usize, u64) {
    let files = Command::new("lsof")
        .args(["-n", "-P", "-p", &pid.to_string()])
        .output()
        .map_or(0, |o| {
            String::from_utf8_lossy(&o.stdout)
                .lines()
                .count()
                .saturating_sub(1)
        });
    let rss = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()
        .ok()
        .and_then(|o| String::from_utf8_lossy(&o.stdout).trim().parse().ok())
        .unwrap_or(0);
    (files, rss)
}

#[test]
fn many_runs_leave_no_files_open_and_memory_steady() {
    let mut service = Service::create(false);
    service.start(&[]);
    let pid = service.child.as_ref().unwrap().id();
    let run = |count: usize| {
        for _ in 0..count {
            let (_, run) = service.post("/v1/pipelines/sum/runs?wait=60", &json!({}));
            assert_eq!(run["status"], "completed", "{run}");
        }
    };
    // Warm: the worker pool, caches and the run history's first pages.
    run(40);
    let (files, rss) = footprint(pid);
    run(300);
    let (files_after, rss_after) = footprint(pid);
    eprintln!("open files {files} -> {files_after}, rss {rss} KB -> {rss_after} KB");
    assert!(
        files_after <= files + 5,
        "open files grew from {files} to {files_after}"
    );
    // Memory may settle a little higher; a leak per run grows with the runs.
    assert!(
        rss_after <= rss + rss / 2 + 20_000,
        "memory grew from {rss} KB to {rss_after} KB"
    );
}

#[test]
fn a_long_stream_leaves_no_files_open_and_memory_steady() {
    let mut service = Service::with_manifest(
        &webhook_manifest(&json!({}), 1 << 20),
        &[("transformers/tag.py", TAG_BLOCK)],
    );
    service.start(&[("MAGE_SERVICE_INGEST_TOKEN", "ingest-secret")]);
    wait_for_stream(&service, "hooks");
    let pid = service.child.as_ref().unwrap().id();
    let body: String = format!(
        "[{}]",
        (0..50)
            .map(|i| format!(r#"{{"id": {i}, "text": "{}"}}"#, "x".repeat(200)))
            .collect::<Vec<_>>()
            .join(",")
    );
    let send = |count: usize| {
        for _ in 0..count {
            let (status, answer) = service
                .request_with(
                    "POST",
                    "/v1/streams/hooks/messages",
                    Some("ingest-secret"),
                    &body,
                    &[],
                )
                .unwrap();
            assert_eq!(status, 200, "{answer}");
        }
    };
    send(40);
    let (files, rss) = footprint(pid);
    send(300);
    let (files_after, rss_after) = footprint(pid);
    eprintln!("open files {files} -> {files_after}, rss {rss} KB -> {rss_after} KB");
    assert!(
        files_after <= files + 5,
        "open files grew from {files} to {files_after}"
    );
    assert!(
        rss_after <= rss + rss / 2 + 20_000,
        "memory grew from {rss} KB to {rss_after} KB"
    );
}

/// A full disk under the run history and outputs (`MAGE_TEST_SMALL_DISK`: a folder on a small
/// volume, as a disk image makes): runs fail and say why instead of hanging, the service keeps
/// answering, and once there is room again runs complete.
#[test]
fn a_full_disk_fails_runs_with_a_reason_and_the_service_recovers() {
    let Ok(disk) = std::env::var("MAGE_TEST_SMALL_DISK") else {
        eprintln!("MAGE_TEST_SMALL_DISK is not set: skipped");
        return;
    };
    let data = PathBuf::from(&disk).join(format!("data_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data);
    let mut service = Service::create(false);
    service.start(&[("MAGE_SERVICE_DATA", data.to_str().unwrap())]);
    let (_, run) = service.post("/v1/pipelines/sum/runs?wait=60", &json!({}));
    assert_eq!(run["status"], "completed", "{run}");
    // Fill the volume, leaving almost nothing.
    let filler = PathBuf::from(&disk).join("filler");
    {
        use std::io::Write;
        let mut file = std::fs::File::create(&filler).unwrap();
        let chunk = vec![0u8; 64 * 1024];
        while file.write_all(&chunk).is_ok() {}
        let _ = file.sync_all();
    }
    // Runs on a full disk: refused with a reason, or run but not recorded as ended.
    let mut stuck = None;
    let mut refused = None;
    for _ in 0..30 {
        let (status, run) = service.post("/v1/pipelines/sum/runs?wait=5", &json!({}));
        if status >= 400 {
            refused = Some(run);
            break;
        }
        if run["status"] != "completed" {
            stuck = run["id"].as_str().map(String::from);
            break;
        }
    }
    eprintln!("on the full disk: stuck {stuck:?}, refused {refused:?}");
    let (status, health) = service.get("/healthz");
    std::fs::remove_file(&filler).unwrap();
    let log = || {
        let text =
            std::fs::read_to_string(service.dir.path().join("service.log")).unwrap_or_default();
        text.lines().rev().take(30).collect::<Vec<_>>().join("\n")
    };
    assert_eq!(status, 200, "{health}\n{}", log());
    assert!(
        stuck.is_some() || refused.is_some(),
        "the disk never filled\n{}",
        log()
    );
    if let Some(answer) = &refused {
        assert!(answer.to_string().contains("full"), "{answer}");
    }
    // Room again: a run that ended on the full disk is recorded as it ended.
    if let Some(id) = stuck {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let (_, run) = service.get(&format!("/v1/runs/{id}"));
            if run["status"] == "completed" {
                break;
            }
            assert!(Instant::now() < deadline, "{run}\n{}", log());
            std::thread::sleep(Duration::from_millis(500));
        }
    }
    let (_, run) = service.post("/v1/pipelines/sum/runs?wait=60", &json!({}));
    assert_eq!(run["status"], "completed", "{run}\n{}", log());
    let _ = std::fs::remove_dir_all(&data);
}

/// A stream sink writing files to a full disk (`MAGE_TEST_SMALL_DISK`): its writes fail and are
/// tried again, the service stays healthy, and once there is room the batch is written whole.
#[test]
fn a_stream_sink_on_a_full_disk_writes_its_batch_once_there_is_room() {
    let Ok(disk) = std::env::var("MAGE_TEST_SMALL_DISK") else {
        eprintln!("MAGE_TEST_SMALL_DISK is not set: skipped");
        return;
    };
    let out = PathBuf::from(&disk).join(format!("files_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&out);
    std::fs::create_dir_all(&out).unwrap();
    let mut manifest = webhook_manifest(&json!({}), 1 << 20);
    manifest["pipelines"][0]["stream"]["sinks"][0] = json!({
        "name": "out", "kind": "object_storage", "after": "tag",
        "config": {"url": format!("file://{}", out.display()), "format": "jsonl"}
    });
    let mut service = Service::with_manifest(&manifest, &[("transformers/tag.py", TAG_BLOCK)]);
    service.start(&[("MAGE_SERVICE_INGEST_TOKEN", "ingest-secret")]);
    wait_for_stream(&service, "hooks");
    let filler = PathBuf::from(&disk).join("filler_stream");
    {
        use std::io::Write;
        let mut file = std::fs::File::create(&filler).unwrap();
        let chunk = vec![0u8; 64 * 1024];
        while file.write_all(&chunk).is_ok() {}
        let _ = file.sync_all();
    }
    let body = format!(
        "[{}]",
        (0..200)
            .map(|i| format!(r#"{{"id": {i}, "text": "{}"}}"#, "y".repeat(500)))
            .collect::<Vec<_>>()
            .join(",")
    );
    // Not delivered while the disk is full; the answer says so or times out.
    let _ = service.request_with(
        "POST",
        "/v1/streams/hooks/messages",
        Some("ingest-secret"),
        &body,
        &[],
    );
    let (status, health) = service.get("/healthz");
    std::fs::remove_file(&filler).unwrap();
    assert_eq!(status, 200, "{health}");
    let ids = || -> Vec<i64> {
        let mut ids = Vec::new();
        for entry in walk(&out) {
            for line in std::fs::read_to_string(entry).unwrap_or_default().lines() {
                if let Ok(value) = serde_json::from_str::<Value>(line) {
                    ids.extend(value["id"].as_i64());
                }
            }
        }
        ids.sort_unstable();
        ids
    };
    let deadline = Instant::now() + Duration::from_secs(90);
    while ids().len() < 200 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(500));
    }
    let log = std::fs::read_to_string(service.dir.path().join("service.log")).unwrap_or_default();
    let found = ids();
    let _ = std::fs::remove_dir_all(&out);
    assert_eq!(
        found,
        (0..200).collect::<Vec<_>>(),
        "{}",
        log.lines().rev().take(20).collect::<Vec<_>>().join("\n")
    );
}

#[test]
fn a_killed_service_leaves_no_block_process_running() {
    let mut service = Service::create(false);
    service.start(&[]);
    let markers = service.markers();
    service.post(
        "/v1/pipelines/slow/runs",
        &json!({"variables": {"marker_dir": markers, "seconds": 120}}),
    );
    let pid_file = markers.join("pid");
    let deadline = Instant::now() + Duration::from_secs(60);
    while !pid_file.exists() {
        assert!(Instant::now() < deadline, "the slow block never started");
        std::thread::sleep(Duration::from_millis(100));
    }
    let pid = std::fs::read_to_string(&pid_file).unwrap();

    // SIGKILL runs nothing of the service's: the worker has to notice on its own.
    service.signal("-KILL");
    let alive = || {
        Command::new("kill")
            .args(["-0", pid.trim()])
            .status()
            .unwrap()
            .success()
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while alive() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(200));
    }
    let orphaned = alive();
    if orphaned {
        let _ = Command::new("kill").args(["-9", pid.trim()]).status();
    }
    assert!(!orphaned, "the block's worker outlived its service");
}

#[test]
fn a_killed_service_marks_its_running_run_failed_when_it_starts_again() {
    let mut service = Service::create(false);
    service.start(&[]);
    let markers = service.markers();
    let (_, run) = service.post(
        "/v1/pipelines/slow/runs",
        &json!({"variables": {"marker_dir": markers, "seconds": 60}}),
    );
    let id = run["id"].as_str().unwrap().to_string();
    wait_status(&service, &id, "running");

    service.signal("-KILL");
    service.start(&[]);

    let (_, run) = service.get(&format!("/v1/runs/{id}"));
    assert_eq!(run["status"], "failed");
    assert!(
        run["error"]
            .as_str()
            .unwrap()
            .contains("stopped while this run was running")
    );
}

#[test]
fn sigterm_lets_a_short_run_finish_and_stops_a_long_one() {
    let mut service = Service::create(false);
    service.start(&[]);
    let markers = service.markers();
    let (_, run) = service.post(
        "/v1/pipelines/slow/runs",
        &json!({"variables": {"marker_dir": markers, "seconds": 0.5}}),
    );
    let id = run["id"].as_str().unwrap().to_string();
    wait_status(&service, &id, "running");
    service.signal("-TERM");
    service.start(&[]);
    let (_, run) = service.get(&format!("/v1/runs/{id}"));
    assert_eq!(run["status"], "completed", "{run}");

    let (_, run) = service.post(
        "/v1/pipelines/slow/runs",
        &json!({"variables": {"marker_dir": markers, "seconds": 60}}),
    );
    let id = run["id"].as_str().unwrap().to_string();
    wait_status(&service, &id, "running");
    let started = Instant::now();
    // MAGE_SERVICE_SHUTDOWN_SECONDS is 2.
    service.signal("-TERM");
    assert!(started.elapsed() < Duration::from_secs(20));
    service.start(&[]);
    let (_, run) = service.get(&format!("/v1/runs/{id}"));
    assert_eq!(run["status"], "cancelled", "{run}");
}

/// A service started by a run that is killed (the scheduler stops a triggered stream so)
/// stops when its starter is gone, as on SIGTERM, instead of running on alone.
#[test]
fn a_service_stops_when_the_process_that_started_it_is_killed() {
    let service = Service::create(false);
    let log_path = service.dir.path().join("service.log");
    // A shell starts the service as its child and names itself the parent to follow.
    let script = format!(
        "MAGE_SERVICE_PARENT_PID=$$ '{}' serve > '{}' 2>&1 & echo $!; wait",
        env!("CARGO_BIN_EXE_mage-service"),
        log_path.display()
    );
    let mut starter = Command::new("sh")
        .arg("-c")
        .arg(script)
        .env("MAGE_SERVICE_DIR", service.dir.path())
        .env("MAGE_SERVICE_WORKER", worker())
        .env("MAGE_SERVICE_PYTHON", python())
        .env("MAGE_SERVICE_PORT", "0")
        .env("MAGE_SERVICE_TOKEN", TOKEN)
        .env("MAGE_SERVICE_READ_TOKEN", READ_TOKEN)
        .env("MAGE_SERVICE_SHUTDOWN_SECONDS", "2")
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    std::io::BufRead::read_line(
        &mut std::io::BufReader::new(starter.stdout.take().unwrap()),
        &mut line,
    )
    .unwrap();
    let pid: libc::pid_t = line.trim().parse().unwrap();
    // SAFETY: signal 0 only checks that the process exists; kill has no memory effects.
    let alive = |pid| unsafe { libc::kill(pid, 0) } == 0;
    let deadline = Instant::now() + Duration::from_secs(60);
    while listening_port(&std::fs::read_to_string(&log_path).unwrap_or_default()).is_none() {
        assert!(Instant::now() < deadline, "the service did not start");
        std::thread::sleep(Duration::from_millis(50));
    }
    // Followed and running: still alive a moment later.
    std::thread::sleep(Duration::from_millis(1500));
    assert!(alive(pid));

    starter.kill().unwrap();
    starter.wait().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while alive(pid) {
        if Instant::now() > deadline {
            // SAFETY: kill of the service's pid, which this test started.
            unsafe { libc::kill(pid, libc::SIGKILL) };
            panic!("the service runs on after its starter was killed");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let log = std::fs::read_to_string(&log_path).unwrap();
    assert!(
        log.contains("the process that started the service has ended"),
        "{log}"
    );
}

#[test]
fn a_condition_skips_its_block_and_the_blocks_after_it() {
    let mut service = Service::create(false);
    service.start(&[]);

    let (_, run) = service.post(
        "/v1/pipelines/gated/runs?wait=60",
        &json!({"variables": {"gate": "closed"}}),
    );
    assert_eq!(run["status"], "completed", "{run}");
    let statuses: Vec<_> = run["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| (b["block"].clone(), b["status"].clone(), b["error"].clone()))
        .collect();
    assert_eq!(
        statuses,
        vec![
            (json!("load"), json!("completed"), Value::Null),
            (
                json!("rusty"),
                json!("condition_failed"),
                json!("Condition gate returned False.")
            ),
            (
                json!("after"),
                json!("condition_failed"),
                json!("Upstream block rusty was skipped by a condition.")
            ),
        ]
    );

    // With the gate open the Rust block's program runs, and this one fails.
    let (_, run) = service.post(
        "/v1/pipelines/gated/runs?wait=60",
        &json!({"variables": {"gate": "open"}}),
    );
    assert_eq!(run["status"], "failed", "{run}");
    assert_eq!(run["blocks"][1]["status"], "failed", "{run}");
}

fn runs_of(service: &Service, query: &str) -> Vec<Value> {
    let (_, runs) = service.get(&format!("/v1/runs?{query}"));
    runs["runs"].as_array().cloned().unwrap_or_default()
}

fn wait_for_runs(service: &Service, query: &str, count: usize) -> Vec<Value> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let runs = runs_of(service, query);
        if runs.len() >= count {
            return runs;
        }
        assert!(
            Instant::now() < deadline,
            "no {count} run(s) for {query}: {runs:?}"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

#[test]
fn a_finished_run_starts_the_pipelines_that_follow_it() {
    let mut service = Service::create(false);
    service.start(&[]);

    let (status, run) = service.post("/v1/pipelines/thing/runs?wait=60", &json!({}));
    assert_eq!(status, 201, "{run}");
    assert_eq!(run["status"], "completed");
    let followed = wait_for_runs(&service, "pipeline=follow&status=completed", 1);
    assert_eq!(followed[0]["source"], "after:thing");
    let (_, detail) = service.get(&format!("/v1/runs/{}", followed[0]["id"].as_str().unwrap()));
    assert_eq!(detail["variables"]["n"], 2, "{detail}");
    // As in MageML, the run knows which run started it.
    assert_eq!(
        detail["variables"]["upstream_pipeline"], "thing",
        "{detail}"
    );
    assert_eq!(
        detail["variables"]["upstream_pipeline_run_id"], run["id"],
        "{detail}"
    );
    assert_eq!(
        detail["variables"]["upstream_status"], "completed",
        "{detail}"
    );

    // A failed run starts only the pipeline that follows failures.
    let (_, failed) = service.post("/v1/pipelines/fails/runs?wait=60", &json!({}));
    assert_eq!(failed["status"], "failed");
    let after_failure = wait_for_runs(&service, "pipeline=on_failure", 1);
    assert_eq!(after_failure[0]["source"], "after:fails");
    let (_, detail) = service.get(&format!(
        "/v1/runs/{}",
        after_failure[0]["id"].as_str().unwrap()
    ));
    assert_eq!(detail["variables"]["upstream_status"], "failed", "{detail}");
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(
        runs_of(&service, "pipeline=follow").len(),
        1,
        "a failure started follow"
    );

    let (_, pipelines) = service.get("/v1/pipelines");
    let follow = pipelines["pipelines"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == "follow")
        .unwrap()
        .clone();
    assert_eq!(follow["triggers"][0]["kind"], "after_run", "{follow}");
    assert_eq!(follow["triggers"][0]["schedule"], "after thing completes");
}

#[test]
fn a_once_trigger_runs_once_when_schedules_are_on() {
    let mut service = Service::create(true);
    service.start(&[]);
    std::thread::sleep(Duration::from_secs(2));
    let (_, runs) = service.get("/v1/runs?pipeline=sum");
    assert_eq!(
        runs["runs"].as_array().unwrap().len(),
        0,
        "schedules are off by default"
    );
    service.signal("-TERM");

    service.start(&[("MAGE_SERVICE_SCHEDULES", "on")]);
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (_, runs) = service.get("/v1/runs?pipeline=sum&status=completed");
        if runs["runs"].as_array().unwrap().len() == 1 {
            assert_eq!(runs["runs"][0]["source"], "once:first");
            break;
        }
        assert!(Instant::now() < deadline, "the once trigger did not run");
        std::thread::sleep(Duration::from_millis(200));
    }
    service.signal("-TERM");
    service.start(&[("MAGE_SERVICE_SCHEDULES", "on")]);
    std::thread::sleep(Duration::from_secs(3));
    let (_, runs) = service.get("/v1/runs?pipeline=sum");
    assert_eq!(
        runs["runs"].as_array().unwrap().len(),
        1,
        "a once trigger ran twice"
    );
}

fn block_environment(service: &Service) -> Vec<String> {
    let (status, run) = service.post(
        "/v1/pipelines/environ/runs?wait=60&output=environ",
        &json!({}),
    );
    assert_eq!(status, 201, "{run}");
    serde_json::from_value(run["output"]["names"].clone()).expect("a list of names")
}

#[test]
fn block_code_never_sees_the_services_credentials() {
    let mut service = Service::create(false);
    service.start(&[
        ("IBM_CLOUD_API_KEY", "ibm-secret"),
        ("USER_SETTING", "kept"),
        ("MAGE_SERVICE_AUDIT_KEY", "audit-secret"),
    ]);

    let names = block_environment(&service);

    for hidden in [
        "MAGE_SERVICE_TOKEN",
        "MAGE_SERVICE_READ_TOKEN",
        "IBM_CLOUD_API_KEY",
        "MAGE_SERVICE_DIR",
    ] {
        assert!(
            !names.iter().any(|n| n == hidden),
            "{hidden} reached the block: {names:?}"
        );
    }
    for kept in [
        "USER_SETTING",
        "PATH",
        "MAGE_SERVICE_MODELS_DIR",
        "MAGE_REPO_PATH",
        // models.predict hashes audited columns with it; it never reached the workers.
        "MAGE_SERVICE_AUDIT_KEY",
        "MAGE_SERVICE_AUDIT_DIR",
    ] {
        assert!(
            names.iter().any(|n| n == kept),
            "{kept} is missing: {names:?}"
        );
    }
}

#[test]
fn strict_mode_passes_only_system_declared_and_listed_variables() {
    let mut service = Service::create(false);
    service.start(&[
        ("MAGE_SERVICE_WORKER_ENV", "strict"),
        ("MAGE_SERVICE_PASS_ENV", "USER_*"),
        ("USER_SETTING", "kept"),
        ("UNLISTED_SETTING", "dropped"),
    ]);

    let names = block_environment(&service);

    assert!(names.iter().any(|n| n == "USER_SETTING"), "{names:?}");
    assert!(names.iter().any(|n| n == "PATH"), "{names:?}");
    assert!(!names.iter().any(|n| n == "UNLISTED_SETTING"), "{names:?}");
    assert!(
        !names.iter().any(|n| n == "MAGE_SERVICE_TOKEN"),
        "{names:?}"
    );
}

#[test]
fn a_block_cannot_read_or_reach_the_worker_protocol() {
    // Requests came on stdin, so a block calling input() read the next request; the reply
    // descriptor reached programs the block started.
    let mut service = Service::create(false);
    service.start(&[]);

    let (status, run) = service.post("/v1/pipelines/probe/runs?wait=60&output=probe", &json!({}));

    assert_eq!(status, 201, "{run}");
    assert_eq!(run["output"], json!({"stdin": "eof", "child": 0}), "{run}");
    // The worker still serves the next run.
    let (status, run) = service.post("/v1/pipelines/sum/runs?wait=60&output=total", &json!({}));
    assert_eq!(status, 201, "{run}");
}

const TAG_BLOCK: &str = "@transformer\ndef tag(messages, *args, **kwargs):\n    return [dict(m, tagged=True) for m in messages]\n";

fn webhook_manifest(source_config: &Value, max_bytes: usize) -> Value {
    json!({
        "schema_version": 2,
        "service": {"name": "hooks", "project": "proj", "exported_at": "2026-10-13T00:00:00Z",
                    "mage_version": "test", "source_sha256": "abc"},
        "pipelines": [{
            "uuid": "hooks", "name": "hooks", "max_concurrent_runs": 1, "variables": {},
            "blocks": [{"uuid": "tag", "type": "transformer", "language": "python",
                        "file": "transformers/tag.py", "sha256": "0", "upstream": []}],
            "triggers": [],
            "stream": {
                "source": {"name": "hook", "kind": "http", "config": source_config},
                "sinks": [{"name": "out", "kind": "stdout", "after": "tag"}],
                "batch": {"max_records": 100, "max_wait_ms": 100, "max_bytes": max_bytes}
            }
        }]
    })
}

fn wait_for_stream(service: &Service, pipeline: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        let (_, streams) = service.get("/v1/streams");
        if streams["streams"].as_array().is_some_and(|list| {
            list.iter()
                .any(|s| s["pipeline"] == pipeline && s["state"] == "running")
        }) {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("stream {pipeline} did not start");
}

/// A stream whose sink cannot be made (a PostgreSQL sink without settings).
fn broken_stream_manifest() -> Value {
    let mut manifest = webhook_manifest(&json!({}), 1 << 20);
    manifest["pipelines"][0]["stream"]["sinks"][0] =
        json!({"name": "out", "kind": "postgres", "after": "tag", "config": {}});
    manifest
}

/// The service's child and log for a service that may not become healthy.
fn spawn_service(service: &Service, extra: &[(&str, &str)]) -> (std::process::Child, PathBuf) {
    let log_path = service.dir.path().join("service.log");
    let log = std::fs::File::create(&log_path).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_mage-service"));
    command
        .arg("serve")
        .env("MAGE_SERVICE_DIR", service.dir.path())
        .env("MAGE_SERVICE_WORKER", worker())
        .env("MAGE_SERVICE_PYTHON", python())
        .env("MAGE_SERVICE_PORT", "0")
        .env("MAGE_SERVICE_TOKEN", TOKEN)
        .env("MAGE_SERVICE_SHUTDOWN_SECONDS", "2")
        .stdout(log.try_clone().unwrap())
        .stderr(log);
    for (key, value) in extra {
        command.env(key, value);
    }
    (command.spawn().unwrap(), log_path)
}

#[test]
fn a_stopped_stream_makes_the_service_unhealthy() {
    let mut service = Service::with_manifest(
        &broken_stream_manifest(),
        &[("transformers/tag.py", TAG_BLOCK)],
    );
    let (mut child, log_path) = spawn_service(&service, &[]);
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut answer = None;
    while Instant::now() < deadline && answer.is_none() {
        let text = std::fs::read_to_string(&log_path).unwrap_or_default();
        if let Some(port) = listening_port(&text) {
            service.port = port;
            if let Ok((503, body)) = service.request("GET", "/healthz", None, None) {
                answer = Some(body);
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let _ = child.kill();
    let _ = child.wait();
    let body = answer.unwrap_or_else(|| {
        panic!(
            "never unhealthy:\n{}",
            std::fs::read_to_string(&log_path).unwrap_or_default()
        )
    });
    assert_eq!(body["status"], "stream stopped", "{body}");
    assert!(body["stopped_streams"]["hooks"].is_string(), "{body}");
}

#[test]
fn a_service_asked_to_stop_with_its_stopped_stream_exits_1_and_says_why() {
    let service = Service::with_manifest(
        &broken_stream_manifest(),
        &[("transformers/tag.py", TAG_BLOCK)],
    );
    let (mut child, log_path) =
        spawn_service(&service, &[("MAGE_SERVICE_EXIT_ON_STREAM_FAILURE", "on")]);
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            panic!("the service kept running");
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    let log = std::fs::read_to_string(&log_path).unwrap();
    assert_eq!(status.code(), Some(1), "{log}");
    assert!(log.contains("Stopping: stream hooks stopped"), "{log}");
}

#[test]
fn a_webhook_is_answered_once_its_messages_are_delivered_and_a_retry_writes_nothing() {
    let mut service = Service::with_manifest(
        &webhook_manifest(&json!({}), 1 << 20),
        &[("transformers/tag.py", TAG_BLOCK)],
    );
    service.start(&[("MAGE_SERVICE_INGEST_TOKEN", "ingest-secret")]);
    wait_for_stream(&service, "hooks");
    let send = |token: Option<&str>, key: &str| {
        service
            .request_with(
                "POST",
                "/v1/streams/hooks/messages",
                token,
                r#"[{"id": 1, "big": 123456789012345678901234567890}, {"id": 2}]"#,
                &[("Idempotency-Key", key)],
            )
            .unwrap()
    };

    let (status, body) = send(Some("ingest-secret"), "k1");
    assert_eq!((status, &body["accepted"]), (200, &json!(2)), "{body}");
    let (status, body) = send(Some("ingest-secret"), "k1");
    assert_eq!((status, &body["duplicate"]), (200, &json!(true)), "{body}");

    // The sink wrote each message once, the big integer whole.
    let log = std::fs::read_to_string(service.dir.path().join("service.log")).unwrap();
    assert_eq!(
        log.matches(r#""tagged": true"#).count() + log.matches(r#""tagged":true"#).count(),
        2,
        "{log}"
    );
    assert!(log.contains("123456789012345678901234567890"), "{log}");

    // The ingest token only sends messages; nothing without a token.
    assert_eq!(send(None, "k2").0, 401);
    let (status, _) = service
        .request_text(
            "POST",
            "/v1/pipelines/hooks/runs",
            Some("ingest-secret"),
            "{}",
        )
        .unwrap();
    assert_eq!(status, 403);
}

#[test]
fn a_webhook_checks_its_signature_and_size() {
    let config = json!({"signature": {
        "header": "X-Hub-Signature-256",
        "prefix": "sha256=",
        "secret": {"$parts": [{"env": "WEBHOOK_SECRET"}]}
    }});
    let mut service = Service::with_manifest(
        &webhook_manifest(&config, 2048),
        &[("transformers/tag.py", TAG_BLOCK)],
    );
    service.start(&[("WEBHOOK_SECRET", "shh")]);
    wait_for_stream(&service, "hooks");
    let body = r#"{"event": "opened"}"#;
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, b"shh");
    let signature: String = mage_num::hex(ring::hmac::sign(&key, body.as_bytes()).as_ref());
    let post = |body: &str, signature: &str| {
        service
            .request_with(
                "POST",
                "/v1/streams/hooks/messages",
                Some(TOKEN),
                body,
                &[("X-Hub-Signature-256", signature)],
            )
            .unwrap()
    };

    assert_eq!(post(body, &format!("sha256={signature}")).0, 200);
    let (status, error) = post(body, "sha256=00");
    assert_eq!(status, 401, "{error}");
    let large = format!("[{}]", vec![r#"{"x": 1}"#; 400].join(","));
    assert_eq!(post(&large, &format!("sha256={signature}")).0, 413);
}

/// Two services on one PostgreSQL run history (`MAGE_TEST_POSTGRES_URL`): each sees the
/// other's runs, a cancel sent to either reaches the run, and the run of an instance that
/// was killed is failed by the other one.
#[test]
fn two_services_share_a_postgresql_run_history() {
    let Ok(url) = std::env::var("MAGE_TEST_POSTGRES_URL") else {
        eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
        return;
    };
    let schema = format!(
        "service_test_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    );
    let env = [
        ("MAGE_SERVICE_LEDGER_URL", url.as_str()),
        ("MAGE_SERVICE_LEDGER_SCHEMA", schema.as_str()),
    ];
    let mut a = Service::create(false);
    a.start(&env);
    let mut b = Service::create(false);
    b.start(&env);

    let (_, run) = a.post("/v1/pipelines/sum/runs?wait=60", &json!({}));
    assert_eq!(run["status"], "completed", "{run}");
    let id = run["id"].as_str().unwrap().to_string();
    let (_, seen) = b.get(&format!("/v1/runs/{id}"));
    assert_eq!(seen["status"], "completed", "{seen}");
    // Whichever instance ran it, both serve its whole log: the run history keeps the lines.
    for service in [&a, &b] {
        let (status, body) = service.get(&format!("/v1/runs/{id}/logs"));
        assert_eq!(status, 200, "{body}");
        let messages: Vec<&str> = body["lines"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|line| line["message"].as_str())
            .collect();
        assert!(
            messages.contains(&format!("Run {id} completed.").as_str()),
            "{body}"
        );
        assert!(
            body["lines"]
                .as_array()
                .unwrap()
                .iter()
                .any(|line| line["block"] == "load"),
            "{body}"
        );
        // And its outputs: one instance reads its file, the other the run history's copy.
        let (status, total) = service.get(&format!("/v1/runs/{id}/output?block=total"));
        assert_eq!(status, 200, "{total}");
        assert_eq!(total, json!({"total": 6}), "{total}");
    }

    // Whichever instance claimed it, a cancel sent to b stops it.
    let markers = a.markers();
    let (_, run) = a.post(
        "/v1/pipelines/slow/runs",
        &json!({"variables": {"marker_dir": markers, "seconds": 60}}),
    );
    let id = run["id"].as_str().unwrap().to_string();
    wait_status(&a, &id, "running");
    let (status, body) = b.post(&format!("/v1/runs/{id}/cancel"), &json!({}));
    assert_eq!((status, body["cancelling"].clone()), (200, json!(true)));
    wait_status(&a, &id, "cancelled");

    // A run on a, which is then killed: b fails it once it sees a's process gone.
    b.signal("-TERM");
    let (_, run) = a.post(
        "/v1/pipelines/slow/runs",
        &json!({"variables": {"marker_dir": markers, "seconds": 60}}),
    );
    let id = run["id"].as_str().unwrap().to_string();
    wait_status(&a, &id, "running");
    b.start(&env);
    // b follows the running log from the run history (a writes it every quarter second).
    let started = format!("Run {id} of slow started");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (status, body) = b.get(&format!("/v1/runs/{id}/logs"));
        let found = status == 200
            && body["lines"].as_array().is_some_and(|lines| {
                lines.iter().any(|line| {
                    line["message"]
                        .as_str()
                        .is_some_and(|m| m.starts_with(&started))
                })
            });
        if found {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "b never served the running log: {body}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    a.signal("-KILL");
    let run = wait_status(&b, &id, "failed");
    // a's lines up to its last write are kept, though a is gone.
    let (status, body) = b.get(&format!("/v1/runs/{id}/logs"));
    assert_eq!(status, 200, "{body}");
    assert!(
        body["lines"]
            .as_array()
            .unwrap()
            .iter()
            .any(|line| line["message"]
                .as_str()
                .is_some_and(|m| m.starts_with(&format!("Run {id} of slow started")))),
        "{body}"
    );
    assert!(
        run["error"]
            .as_str()
            .unwrap()
            .contains("stopped while this run was running"),
        "{run}"
    );

    // Outputs over MAGE_SERVICE_SHARED_OUTPUT_MB stay with the instance that ran the run;
    // the other names it.
    b.signal("-TERM");
    let small = [env[0], env[1], ("MAGE_SERVICE_SHARED_OUTPUT_MB", "0")];
    let mut c = Service::create(false);
    c.start(&small);
    let mut d = Service::create(false);
    d.start(&small);
    let (_, run) = c.post("/v1/pipelines/sum/runs?wait=60", &json!({}));
    let id = run["id"].as_str().unwrap().to_string();
    let mut answers: Vec<(u16, Value)> = [&c, &d]
        .iter()
        .map(|service| service.get(&format!("/v1/runs/{id}/output?block=total")))
        .collect();
    answers.sort_by_key(|(status, _)| *status);
    assert_eq!(answers[0], (200, json!({"total": 6})), "{answers:?}");
    assert_eq!(answers[1].0, 409, "{answers:?}");
    assert!(
        answers[1]
            .1
            .to_string()
            .contains("MAGE_SERVICE_SHARED_OUTPUT_MB"),
        "{answers:?}"
    );
}

/// A run waited on with its output inline (`?wait=60&output=`) that another instance on the
/// run history ran: the instance asked answers with the output from the history's copy. It
/// answered 403, the output being outside its data (I-920).
#[test]
fn a_waited_run_answers_its_output_whichever_instance_ran_it() {
    let Ok(url) = std::env::var("MAGE_TEST_POSTGRES_URL") else {
        eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
        return;
    };
    let schema = format!(
        "service_waited_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    );
    let env = [
        ("MAGE_SERVICE_LEDGER_URL", url.as_str()),
        ("MAGE_SERVICE_LEDGER_SCHEMA", schema.as_str()),
        ("MAGE_SERVICE_MAX_RUNS", "1"),
    ];
    // a alone, its one run slot taken by a slow run; then b.
    let mut a = Service::create(false);
    a.start(&env);
    let markers = a.markers();
    let (_, slow) = a.post(
        "/v1/pipelines/slow/runs",
        &json!({"variables": {"marker_dir": markers, "seconds": 60}}),
    );
    let slow_id = slow["id"].as_str().unwrap().to_string();
    wait_status(&a, &slow_id, "running");
    let mut b = Service::create(false);
    b.start(&env);

    // Asked of a, run by b.
    let (status, run) = a.post("/v1/pipelines/sum/runs?wait=60&output=total", &json!({}));
    assert_eq!(status, 201, "{run}");
    assert_eq!(run["status"], "completed", "{run}");
    assert_eq!(run["output"], json!({"total": 6}), "{run}");

    let (status, _) = a.post(&format!("/v1/runs/{slow_id}/cancel"), &json!({}));
    assert_eq!(status, 200);
    wait_status(&a, &slow_id, "cancelled");
}

/// `mage-service ledger migrate` and `ledger import`: a service moves its SQLite run
/// history into PostgreSQL (`MAGE_TEST_POSTGRES_URL`).
#[test]
fn the_ledger_command_migrates_postgresql_and_imports_a_sqlite_history() {
    let Ok(url) = std::env::var("MAGE_TEST_POSTGRES_URL") else {
        eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
        return;
    };
    let schema = format!(
        "ledger_command_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    );
    let mut service = Service::create(false);
    service.start(&[]);
    let (_, run) = service.post("/v1/pipelines/sum/runs?wait=60", &json!({}));
    assert_eq!(run["status"], "completed");
    service.signal("-TERM");

    let ledger = |args: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_mage-service"))
            .arg("ledger")
            .args(args)
            .env("MAGE_SERVICE_DIR", service.dir.path())
            .env("MAGE_SERVICE_LEDGER_URL", &url)
            .env("MAGE_SERVICE_LEDGER_SCHEMA", &schema)
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&output.stdout).to_string()
            + &String::from_utf8_lossy(&output.stderr);
        (output.status.success(), text)
    };
    let (ok, text) = ledger(&["migrate"]);
    assert!(ok && text.contains("from version 0 to 4"), "{text}");
    let (ok, text) = ledger(&["migrate"]);
    assert!(ok && text.contains("is at version 4"), "{text}");
    let history = service.dir.path().join("data/runs.db");
    let history = history.to_str().unwrap();
    let (ok, text) = ledger(&["import", history]);
    assert!(ok && text.contains("Copied 1 run(s)"), "{text}");
    let (ok, text) = ledger(&["import", history]);
    assert!(ok && text.contains("Copied 0 run(s)"), "{text}");

    // Served from PostgreSQL, the service has the run it made on SQLite.
    service.start(&[
        ("MAGE_SERVICE_LEDGER_URL", url.as_str()),
        ("MAGE_SERVICE_LEDGER_SCHEMA", schema.as_str()),
    ]);
    let (_, seen) = service.get(&format!("/v1/runs/{}", run["id"].as_str().unwrap()));
    assert_eq!(seen["status"], "completed", "{seen}");
}

/// `mage-service check-connections`: each connector of a stream, read-only; exit 1 when one
/// failed. A PostgreSQL sink with a wrong password fails (with `MAGE_TEST_POSTGRES_URL`).
#[test]
fn check_connections_reports_each_connector_of_a_stream() {
    let mut manifest = webhook_manifest(&json!({}), 1 << 20);
    let sinks = &mut manifest["pipelines"][0]["stream"]["sinks"];
    sinks
        .as_array_mut()
        .unwrap()
        .push(json!({"name": "search", "kind": "search", "after": "tag",
                     "config": {"url": "http://localhost:1"}}));
    let service = Service::with_manifest(&manifest, &[("transformers/tag.py", TAG_BLOCK)]);
    let check = |manifest_dir: &Path| {
        let output = Command::new(env!("CARGO_BIN_EXE_mage-service"))
            .args(["check-connections", "--json"])
            .env("MAGE_SERVICE_DIR", manifest_dir)
            .output()
            .unwrap();
        let rows: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| {
            panic!("{}", String::from_utf8_lossy(&output.stderr));
        });
        (output.status.success(), rows)
    };
    let (ok, rows) = check(service.dir.path());
    assert!(ok, "{rows}");
    let results: Vec<(String, String, String)> = rows
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r["role"].as_str().unwrap().to_string(),
                r["kind"].as_str().unwrap().to_string(),
                r["result"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(
        results,
        vec![
            ("source".into(), "http".into(), "passed".into()),
            ("sink 1".into(), "stdout".into(), "passed".into()),
            ("sink 2".into(), "search".into(), "not_checked".into()),
        ]
    );

    let Ok(url) = std::env::var("MAGE_TEST_POSTGRES_URL") else {
        eprintln!("MAGE_TEST_POSTGRES_URL is not set: the PostgreSQL part is skipped");
        return;
    };
    let config: tokio_postgres::Config = url.split('?').next().unwrap().parse().unwrap();
    let host = match &config.get_hosts()[0] {
        tokio_postgres::config::Host::Tcp(host) => host.clone(),
        tokio_postgres::config::Host::Unix(path) => path.display().to_string(),
    };
    manifest["pipelines"][0]["stream"]["sinks"]
        .as_array_mut()
        .unwrap()
        .push(
            json!({"name": "pg", "kind": "postgres", "after": "tag", "config": {
            "host": host, "port": config.get_ports()[0], "database": config.get_dbname(),
            "username": config.get_user(), "password": "wrong", "schema": "public",
            "table": "orders", "sslmode": "disable"}}),
        );
    let service = Service::with_manifest(&manifest, &[("transformers/tag.py", TAG_BLOCK)]);
    let (ok, rows) = check(service.dir.path());
    assert!(!ok, "{rows}");
    let pg = &rows[3];
    assert_eq!(
        (pg["kind"].as_str(), pg["result"].as_str()),
        (Some("postgres"), Some("failed"))
    );
    assert!(
        pg["summary"]
            .as_str()
            .unwrap()
            .contains("Could not connect"),
        "{pg}"
    );
}

/// A program that speaks the resident protocol (`mage::serve_jobs`) as the SDK does: it
/// counts the jobs it served, and fails, panics or sleeps when the run asks.
const RESIDENT_PROGRAM: &str = r"#!/usr/bin/env python3
import json, os, sys, time

served = 0

def run(job_dir):
    global served
    served += 1
    job = json.load(open(os.path.join(job_dir, 'job.json')))
    variables = job.get('variables', {})
    print(f'job {served} in {os.getpid()}', flush=True)
    if variables.get('sleep'):
        time.sleep(float(variables['sleep']))
    if variables.get('fail') or variables.get('panic'):
        kind = 'panic' if variables.get('panic') else 'error'
        json.dump({'kind': kind, 'message': f'asked to {kind}'},
                  open(os.path.join(job_dir, 'error.json'), 'w'))
        return kind
    json.dump({'served': served, 'pid': os.getpid()}, open(os.path.join(job_dir, 'out.json'), 'w'))
    json.dump({'api_version': 1, 'outputs': [{'kind': 'json', 'path': 'out.json'}], 'tests': []},
              open(os.path.join(job_dir, 'result.json'), 'w'))
    return 'ok'

if len(sys.argv) > 1:
    sys.exit(0 if run(sys.argv[1]) == 'ok' else 1)
for line in sys.stdin:
    outcome = run(json.loads(line)['job_dir'])
    print('\x1emage-job-done', flush=True)
    print('\x1emage-job-done', file=sys.stderr, flush=True)
    if outcome == 'panic':
        # A program that is slow to exit after its markers: the next job must not get it
        # (I-637).
        time.sleep(0.5)
        sys.exit(1)
";

fn resident_service() -> Service {
    let manifest = json!({
        "schema_version": 1,
        "service": {"name": "resident", "project": "proj", "exported_at": "2026-10-21T00:00:00Z",
                    "mage_version": "test", "source_sha256": "abc"},
        "pipelines": [{
            "uuid": "score", "name": "score", "max_concurrent_runs": 2, "variables": {},
            "blocks": [{"uuid": "score", "type": "transformer", "language": "rust",
                        "file": "transformers/score.rs", "sha256": "0", "upstream": [],
                        "binary": "bin/mage-blocks", "entry": "score"}],
            "triggers": []
        }]
    });
    let service = Service::with_manifest(&manifest, &[("transformers/score.rs", "")]);
    let program = service.dir.path().join("bin/mage-blocks");
    std::fs::create_dir_all(program.parent().unwrap()).unwrap();
    std::fs::write(&program, RESIDENT_PROGRAM.replace("python3", &python())).unwrap();
    std::fs::set_permissions(
        &program,
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    service
}

fn score(service: &Service, variables: &Value) -> Value {
    let (_, run) = service.post(
        "/v1/pipelines/score/runs?wait=60&output=score",
        &json!({"variables": variables}),
    );
    run
}

#[test]
fn a_rust_program_stays_resident_between_runs_until_it_panics_or_is_stopped() {
    let mut service = resident_service();
    service.start(&[]);

    let first = score(&service, &json!({}));
    let second = score(&service, &json!({}));
    assert_eq!(first["status"], "completed", "{first}");
    let pid = first["output"]["pid"].clone();
    assert_eq!(
        (
            second["output"]["served"].clone(),
            second["output"]["pid"].clone()
        ),
        (json!(2), pid.clone())
    );

    // An error fails the run and keeps the program; a panic ends it.
    let failed = score(&service, &json!({"fail": true}));
    assert_eq!(failed["status"], "failed");
    assert!(
        failed["error"].as_str().unwrap().contains("asked to error"),
        "{failed}"
    );
    assert_eq!(score(&service, &json!({}))["output"]["pid"], pid);
    let panicked = score(&service, &json!({"panic": true}));
    assert!(
        panicked["error"]
            .as_str()
            .unwrap()
            .contains("asked to panic"),
        "{panicked}"
    );
    let after = score(&service, &json!({}));
    assert_ne!(after["output"]["pid"], pid);
    assert_eq!(after["output"]["served"], 1);

    // Each job's lines are in its own run's log.
    let (_, logs) = service.get(&format!("/v1/runs/{}/logs", after["id"].as_str().unwrap()));
    let text = logs.to_string();
    assert!(text.contains("job 1 in"), "{text}");
    assert!(!text.contains("job 2 in"), "{text}");

    // A cancelled job takes its program with it.
    let (_, slow) = service.post(
        "/v1/pipelines/score/runs",
        &json!({"variables": {"sleep": 30}}),
    );
    let id = slow["id"].as_str().unwrap().to_string();
    wait_status(&service, &id, "running");
    std::thread::sleep(Duration::from_millis(300));
    service.post(&format!("/v1/runs/{id}/cancel"), &json!({}));
    wait_status(&service, &id, "cancelled");
    let fresh = score(&service, &json!({}));
    assert_eq!(fresh["output"]["served"], 1, "{fresh}");
}

#[test]
fn without_resident_programs_each_run_starts_its_own() {
    let mut service = resident_service();
    service.start(&[("MAGE_SERVICE_RUST_RESIDENT", "off")]);
    let first = score(&service, &json!({}));
    let second = score(&service, &json!({}));
    assert_eq!(first["status"], "completed", "{first}");
    assert_ne!(first["output"]["pid"], second["output"]["pid"]);
    assert_eq!(second["output"]["served"], 1);
}

/// A webhook that records each request's body; answers 200.
fn webhook_receiver() -> (u16, std::sync::Arc<std::sync::Mutex<Vec<Value>>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let received = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let store = received.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut request = Vec::new();
            let mut buffer = [0u8; 8192];
            while let Ok(n) = stream.read(&mut buffer) {
                if n == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..n]);
                let text = String::from_utf8_lossy(&request);
                if let Some((head, body)) = text.split_once("\r\n\r\n") {
                    let length = head
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                        })
                        .unwrap_or(0);
                    if body.len() >= length {
                        if let Ok(value) = serde_json::from_str(&body[..length]) {
                            store.lock().unwrap().push(value);
                        }
                        let _ = stream.write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        );
                        break;
                    }
                }
            }
        }
    });
    (port, received)
}

fn wait_for_alerts(received: &std::sync::Mutex<Vec<Value>>, count: usize) -> Vec<Value> {
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        let alerts = received.lock().unwrap().clone();
        if alerts.len() >= count {
            return alerts;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    received.lock().unwrap().clone()
}

#[test]
fn a_failed_run_and_a_late_one_send_alerts_once_per_cooldown() {
    let (port, received) = webhook_receiver();
    let mut manifest = manifest(false);
    manifest["alerts"] = json!({
        "on": ["run_failed", "run_late"],
        "channels": [{"kind": "webhook", "url_env": "TEST_ALERT_URL"}],
        "cooldown_minutes": 10,
        "run_minutes": 0.02,
    });
    let mut service = Service::create(false);
    std::fs::write(
        service.dir.path().join("service.json"),
        manifest.to_string(),
    )
    .unwrap();
    let url = format!("http://127.0.0.1:{port}/hook");
    service.start(&[
        ("TEST_ALERT_URL", url.as_str()),
        ("MAGE_SERVICE_PUBLIC_URL", "https://scoring.example.org"),
        ("MAGE_SERVICE_ALERT_CHECK_SECONDS", "0.2"),
    ]);

    let (_, run) = service.post("/v1/pipelines/fails/runs?wait=60", &json!({}));
    assert_eq!(run["status"], "failed");
    let alerts = wait_for_alerts(&received, 1);
    let alert = &alerts[0];
    assert_eq!(
        (
            alert["kind"].as_str(),
            alert["pipeline"].as_str(),
            alert["block"].as_str()
        ),
        (Some("run_failed"), Some("fails"), Some("broken")),
        "{alert}"
    );
    let text = alert["text"].as_str().unwrap();
    assert!(text.contains("this block always fails"), "{text}");
    let link = format!(
        "https://scoring.example.org/v1/runs/{}",
        run["id"].as_str().unwrap()
    );
    assert_eq!(alert["link"], json!(link));
    assert!(text.contains("What to do:"), "{text}");

    // The same failure again within the cooldown is held.
    service.post("/v1/pipelines/fails/runs?wait=60", &json!({}));
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(
        received
            .lock()
            .unwrap()
            .iter()
            .filter(|a| a["kind"] == "run_failed")
            .count(),
        1
    );

    // A run past run_minutes (1.2 s) is reported late, once.
    let markers = service.markers();
    let (_, slow) = service.post(
        "/v1/pipelines/slow/runs",
        &json!({"variables": {"marker_dir": markers, "seconds": 6}}),
    );
    let alerts = wait_for_alerts(&received, 2);
    let late = alerts
        .iter()
        .find(|a| a["kind"] == "run_late")
        .expect("a late alert");
    assert_eq!(late["run_id"], slow["id"]);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(
        received
            .lock()
            .unwrap()
            .iter()
            .filter(|a| a["kind"] == "run_late")
            .count(),
        1
    );
}

#[test]
fn a_stream_with_event_time_counts_late_messages_and_shows_its_watermark() {
    let mut manifest = webhook_manifest(&json!({}), 1 << 20);
    manifest["pipelines"][0]["stream"]["time"] =
        json!({"field": "at", "format": "epoch_s", "lateness_ms": 1000, "on_late": "pass"});
    let mut service = Service::with_manifest(&manifest, &[("transformers/tag.py", TAG_BLOCK)]);
    service.start(&[("MAGE_SERVICE_INGEST_TOKEN", "ingest-secret")]);
    wait_for_stream(&service, "hooks");
    for (key, body) in [
        ("a", r#"[{"at": 100}, {"at": 105}]"#),
        ("b", r#"[{"at": 101}, {"x": 1}]"#),
    ] {
        let (status, reply) = service
            .request_with(
                "POST",
                "/v1/streams/hooks/messages",
                Some("ingest-secret"),
                body,
                &[("Idempotency-Key", key)],
            )
            .unwrap();
        assert_eq!(status, 200, "{reply}");
    }
    let (_, detail) = service.get("/v1/streams/hooks");
    assert_eq!(
        (detail["late"].clone(), detail["untimed"].clone()),
        (json!(1), json!(1)),
        "{detail}"
    );
    // A stream that does not run here, and the tap (off outside development runs): 404.
    let (status, missing) = service.get("/v1/streams/nowhere");
    assert_eq!(status, 404, "{missing}");
    assert!(
        missing.to_string().contains("no stream nowhere"),
        "{missing}"
    );
    let (status, tap) = service.get("/v1/streams/hooks/tap");
    assert_eq!(status, 404, "{tap}");
    assert!(tap.to_string().contains("The tap is off"), "{tap}");
    // With pass, every message went on to the sink.
    let log = std::fs::read_to_string(service.dir.path().join("service.log")).unwrap();
    assert_eq!(log.matches("tagged").count(), 4, "{log}");
    let (_, metrics) = service
        .request("GET", "/metrics", Some(TOKEN), None)
        .unwrap();
    let text = metrics.as_str().unwrap_or_default().to_string();
    assert!(
        text.contains(r#"mage_service_stream_late_total{pipeline="hooks"} 1"#),
        "{text}"
    );
    assert!(
        text.contains(
            r#"mage_service_stream_watermark_seconds{pipeline="hooks",partition="0"} 104.000"#
        ),
        "{text}"
    );
}

fn window_manifest() -> Value {
    json!({
        "schema_version": 2,
        "service": {"name": "windows", "project": "proj", "exported_at": "2026-10-21T00:00:00Z",
                    "mage_version": "test", "source_sha256": "abc"},
        "pipelines": [{
            "uuid": "spend", "name": "spend", "max_concurrent_runs": 1, "variables": {},
            "blocks": [{"uuid": "per_card", "type": "transformer", "language": "window",
                        "file": "transformers/per_card.yaml", "sha256": "0", "upstream": [],
                        "window": {"key": "card", "kind": {"type": "tumbling", "size_ms": 60000},
                                   "aggregates": [["payments", "count"],
                                                  ["total", {"sum": "amount"}]]}}],
            "triggers": [],
            "stream": {
                "source": {"name": "hook", "kind": "http", "config": {}},
                "sinks": [{"name": "out", "kind": "stdout", "after": "per_card"}],
                "batch": {"max_records": 100, "max_wait_ms": 50, "max_bytes": 1 << 20},
                "time": {"field": "at", "format": "epoch_s", "on_late": "pass"}
            }
        }]
    })
}

#[test]
fn a_window_block_emits_each_window_once_and_keeps_its_windows_over_a_restart() {
    let mut service = Service::with_manifest(
        &window_manifest(),
        &[("transformers/per_card.yaml", "window: {}\n")],
    );
    let env = [("MAGE_SERVICE_INGEST_TOKEN", "ingest-secret")];
    service.start(&env);
    wait_for_stream(&service, "spend");
    let send = |service: &Service, key: &str, body: &str| {
        let (status, reply) = service
            .request_with(
                "POST",
                "/v1/streams/spend/messages",
                Some("ingest-secret"),
                body,
                &[("Idempotency-Key", key)],
            )
            .unwrap();
        assert_eq!(status, 200, "{reply}");
    };
    let results = |service: &Service| -> Vec<Value> {
        std::fs::read_to_string(service.dir.path().join("service.log"))
            .unwrap()
            .lines()
            .filter(|l| l.contains("window_start"))
            .filter_map(|l| serde_json::from_str::<Value>(&l[l.find('{').unwrap()..]).ok())
            .collect()
    };
    send(
        &service,
        "1",
        r#"[{"card": "a", "at": 0, "amount": 5}, {"card": "a", "at": 30, "amount": 7},
                           {"card": "b", "at": 59, "amount": 1}]"#,
    );
    assert!(results(&service).is_empty());
    // 70 moves the watermark past 60: the first minute closes, once per card.
    send(&service, "2", r#"[{"card": "a", "at": 70, "amount": 2}]"#);
    let deadline = Instant::now() + Duration::from_secs(20);
    while results(&service).len() < 2 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    let closed = results(&service);
    let summary: Vec<(String, u64, f64)> = closed
        .iter()
        .map(|r| {
            let value = r.get("value").unwrap_or(r);
            (
                value["key"].as_str().unwrap().to_string(),
                value["payments"].as_u64().unwrap(),
                value["total"].as_f64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        summary,
        [("a".into(), 2, 12.0), ("b".into(), 1, 1.0)],
        "{closed:?}"
    );
    assert!(
        service
            .dir
            .path()
            .join("data/state/spend/per_card/partition-0.json")
            .is_file()
    );

    // Restarted, the open window of the second minute comes back with its event at 70.
    service.signal("-TERM");
    std::fs::write(service.dir.path().join("service.log"), "").unwrap();
    service.start(&env);
    wait_for_stream(&service, "spend");
    send(&service, "3", r#"[{"card": "a", "at": 130, "amount": 1}]"#);
    let deadline = Instant::now() + Duration::from_secs(20);
    while results(&service).is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    let [second] = &results(&service)[..] else {
        panic!("{:?}", results(&service))
    };
    let value = second.get("value").unwrap_or(second);
    assert_eq!(
        (value["payments"].clone(), value["window_start"].clone()),
        (json!(1), json!("1970-01-01T00:01:00.000Z")),
        "{second}"
    );
}

#[test]
fn a_quiet_partition_closes_its_last_window_after_the_idle_limit_without_a_next_message() {
    let mut manifest = window_manifest();
    manifest["pipelines"][0]["stream"]["time"]["idle_ms"] = json!(2000);
    let mut service =
        Service::with_manifest(&manifest, &[("transformers/per_card.yaml", "window: {}\n")]);
    service.start(&[("MAGE_SERVICE_INGEST_TOKEN", "ingest-secret")]);
    wait_for_stream(&service, "spend");
    let (status, reply) = service
        .request_with(
            "POST",
            "/v1/streams/spend/messages",
            Some("ingest-secret"),
            r#"[{"card": "a", "at": 0, "amount": 5}, {"card": "a", "at": 59, "amount": 7}]"#,
            &[("Idempotency-Key", "1")],
        )
        .unwrap();
    assert_eq!(status, 200, "{reply}");
    // No message follows: 2 s of quiet move event time from 59 s past the minute's end.
    let closed = || -> Vec<Value> {
        std::fs::read_to_string(service.dir.path().join("service.log"))
            .unwrap()
            .lines()
            .filter(|l| l.contains("window_start"))
            .filter_map(|l| serde_json::from_str::<Value>(&l[l.find('{').unwrap()..]).ok())
            .collect()
    };
    let deadline = Instant::now() + Duration::from_secs(20);
    while closed().is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    let [window] = &closed()[..] else {
        panic!("{:?}", closed())
    };
    let value = window.get("value").unwrap_or(window);
    assert_eq!(
        (value["payments"].clone(), value["total"].clone()),
        (json!(2), json!(12.0)),
        "{window}"
    );
}

fn pattern_manifest() -> Value {
    let mut manifest = window_manifest();
    manifest["service"]["name"] = json!("patterns");
    manifest["pipelines"][0]["blocks"] = json!([{
        "uuid": "small_then_large", "type": "transformer", "language": "pattern",
        "file": "transformers/small_then_large.yaml", "sha256": "0", "upstream": [],
        "pattern": {
            "key": "card", "within_ms": 600_000,
            "steps": [
                {"name": "small", "when": [{"field": "amount", "op": "lt", "value": 1}]},
                {"name": "large", "when": [{"field": "amount", "op": "gt", "value": 500}]}
            ],
            "without": [{"field": "type", "op": "eq", "value": "reset"}]
        }
    }]);
    manifest["pipelines"][0]["stream"]["sinks"][0]["after"] = json!("small_then_large");
    manifest
}

#[test]
fn a_pattern_block_emits_each_match_once_and_keeps_its_matches_over_a_restart() {
    let mut service = Service::with_manifest(
        &pattern_manifest(),
        &[("transformers/small_then_large.yaml", "pattern: {}\n")],
    );
    let env = [("MAGE_SERVICE_INGEST_TOKEN", "ingest-secret")];
    service.start(&env);
    wait_for_stream(&service, "spend");
    let send = |service: &Service, key: &str, body: &str| {
        let (status, reply) = service
            .request_with(
                "POST",
                "/v1/streams/spend/messages",
                Some("ingest-secret"),
                body,
                &[("Idempotency-Key", key)],
            )
            .unwrap();
        assert_eq!(status, 200, "{reply}");
    };
    let found = |service: &Service| -> Vec<Value> {
        std::fs::read_to_string(service.dir.path().join("service.log"))
            .unwrap()
            .lines()
            .filter(|l| l.contains("pattern_start"))
            .filter_map(|l| serde_json::from_str::<Value>(&l[l.find('{').unwrap()..]).ok())
            .map(|r| r.get("value").cloned().unwrap_or(r))
            .collect()
    };
    let wait = |service: &Service, count: usize| {
        let deadline = Instant::now() + Duration::from_secs(20);
        while found(service).len() < count && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(100));
        }
        found(service)
    };
    // Card a: a small payment, another, then a large one. Card b: reset in between.
    send(
        &service,
        "1",
        r#"[{"card": "a", "at": 0, "amount": 0.5}, {"card": "b", "at": 1, "amount": 0.2},
            {"card": "a", "at": 10, "amount": 20}, {"card": "b", "at": 2, "type": "reset"}]"#,
    );
    send(
        &service,
        "2",
        r#"[{"card": "a", "at": 60, "amount": 900}, {"card": "b", "at": 61, "amount": 900},
            {"card": "c", "at": 62, "amount": 0.1}]"#,
    );
    let [matched] = &wait(&service, 1)[..] else {
        panic!("{:?}", found(&service))
    };
    assert_eq!(
        (
            matched["key"].clone(),
            matched["pattern_start"].clone(),
            matched["pattern_end"].clone(),
            matched["small"]["amount"].clone(),
            matched["large"]["amount"].clone(),
        ),
        (
            json!("a"),
            json!("1970-01-01T00:00:00.000Z"),
            json!("1970-01-01T00:01:00.000Z"),
            json!(0.5),
            json!(900),
        ),
        "{matched}"
    );
    assert!(
        service
            .dir
            .path()
            .join("data/state/spend/small_then_large/partition-0.json")
            .is_file()
    );

    // Restarted, card c's small payment at 62 is still waiting for its large one.
    service.signal("-TERM");
    std::fs::write(service.dir.path().join("service.log"), "").unwrap();
    service.start(&env);
    wait_for_stream(&service, "spend");
    send(
        &service,
        "3",
        r#"[{"card": "c", "at": 300, "amount": 700}]"#,
    );
    let [after] = &wait(&service, 1)[..] else {
        panic!("{:?}", found(&service))
    };
    assert_eq!(
        (after["key"].clone(), after["small"]["at"].clone()),
        (json!("c"), json!(62)),
        "{after}"
    );
}

const COUNT_BLOCK: &str = "@transformer\ndef count(messages, *args, **kwargs):\n    state = kwargs['state']\n    out = []\n    for m in messages:\n        state[m['card']] = state.get(m['card'], 0) + 1\n        out.append(dict(m, seen=state[m['card']]))\n    return out\n";

/// Keyed state saved on a full disk (`MAGE_TEST_SMALL_DISK`): the commit waits for the state,
/// so once there is room again, and after a restart, each message is counted once.
#[test]
fn keyed_state_on_a_full_disk_counts_each_message_once() {
    let Ok(disk) = std::env::var("MAGE_TEST_SMALL_DISK") else {
        eprintln!("MAGE_TEST_SMALL_DISK is not set: skipped");
        return;
    };
    let data = PathBuf::from(&disk).join(format!("state_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data);
    let mut manifest = webhook_manifest(&json!({}), 1 << 20);
    manifest["pipelines"][0]["blocks"][0]["configuration"] = json!({"state_key": "card"});
    let mut service = Service::with_manifest(&manifest, &[("transformers/tag.py", COUNT_BLOCK)]);
    let env = [
        ("MAGE_SERVICE_INGEST_TOKEN", "ingest-secret"),
        ("MAGE_SERVICE_DATA", data.to_str().unwrap()),
    ];
    service.start(&env);
    wait_for_stream(&service, "hooks");
    let send = |service: &Service, key: &str| {
        service
            .request_with(
                "POST",
                "/v1/streams/hooks/messages",
                Some("ingest-secret"),
                r#"[{"card": "a"}]"#,
                &[("Idempotency-Key", key)],
            )
            .map_or(0, |(status, _)| status)
    };
    assert_eq!(send(&service, "1"), 200);
    let filler = PathBuf::from(&disk).join("filler_state");
    {
        use std::io::Write;
        let mut file = std::fs::File::create(&filler).unwrap();
        let chunk = vec![0u8; 64 * 1024];
        while file.write_all(&chunk).is_ok() {}
        let _ = file.sync_all();
    }
    let on_full = send(&service, "2");
    std::fs::remove_file(&filler).unwrap();
    // The sender tries again with the same key until the message is taken.
    let deadline = Instant::now() + Duration::from_secs(90);
    while send(&service, "2") != 200 {
        assert!(
            Instant::now() < deadline,
            "the stream did not take the message again"
        );
        std::thread::sleep(Duration::from_millis(500));
    }
    service.signal("-TERM");
    service.start(&env);
    wait_for_stream(&service, "hooks");
    assert_eq!(send(&service, "3"), 200);
    let (status, found) = service.get("/v1/streams/hooks/state/tag?key=a");
    let log = std::fs::read_to_string(service.dir.path().join("service.log")).unwrap_or_default();
    let _ = std::fs::remove_dir_all(&data);
    assert_eq!(status, 200, "{found}");
    assert_eq!(
        found["value"],
        json!(3),
        "on the full disk: {on_full}; {found}\n{log}"
    );
}

#[test]
fn a_python_block_keeps_keyed_state_over_a_restart() {
    let mut manifest = webhook_manifest(&json!({}), 1 << 20);
    let block = &mut manifest["pipelines"][0]["blocks"][0];
    block["configuration"] = json!({"state_key": "card"});
    let mut service = Service::with_manifest(&manifest, &[("transformers/tag.py", COUNT_BLOCK)]);
    let env = [("MAGE_SERVICE_INGEST_TOKEN", "ingest-secret")];
    service.start(&env);
    wait_for_stream(&service, "hooks");
    let send = |service: &Service, key: &str, body: &str| {
        let (status, reply) = service
            .request_with(
                "POST",
                "/v1/streams/hooks/messages",
                Some("ingest-secret"),
                body,
                &[("Idempotency-Key", key)],
            )
            .unwrap();
        assert_eq!(status, 200, "{reply}");
    };
    let seen = |service: &Service| -> Vec<(String, u64)> {
        std::fs::read_to_string(service.dir.path().join("service.log"))
            .unwrap()
            .lines()
            .filter(|l| l.contains("\"seen\""))
            .filter_map(|l| serde_json::from_str::<Value>(&l[l.find('{').unwrap()..]).ok())
            .map(|r| {
                let value = r.get("value").cloned().unwrap_or(r);
                (
                    value["card"].as_str().unwrap().to_string(),
                    value["seen"].as_u64().unwrap(),
                )
            })
            .collect()
    };
    send(
        &service,
        "1",
        r#"[{"card": "a"}, {"card": "a"}, {"card": "b"}]"#,
    );
    send(&service, "2", r#"[{"card": "a"}]"#);
    assert_eq!(
        seen(&service),
        [
            ("a".into(), 1),
            ("a".into(), 2),
            ("b".into(), 1),
            ("a".into(), 3)
        ]
    );
    // The state is served by key, as online features.
    let (status, found) = service.get("/v1/streams/hooks/state/tag?key=a");
    assert_eq!(status, 200, "{found}");
    assert_eq!(
        (found["value"].clone(), found["partition"].clone()),
        (json!(3), json!(0))
    );
    let (status, missing) = service.get("/v1/streams/hooks/state/tag?key=zzz");
    assert_eq!(status, 404, "{missing}");
    assert!(
        missing["error"]
            .as_str()
            .is_some_and(|e| e.contains("card zzz")),
        "{missing}"
    );
    let (_, summary) = service.get("/v1/streams/hooks/state/tag");
    assert_eq!(
        summary["partitions"],
        json!([{"partition": 0, "keys": 2, "timers": 0}])
    );
    assert_eq!(service.get("/v1/streams/hooks/state/nothing").0, 404);
    // Stopped cleanly, its positions committed with the state saved first.
    service.signal("-TERM");
    assert!(
        service
            .dir
            .path()
            .join("data/state/hooks/tag/partition-0.json")
            .is_file()
    );
    std::fs::write(service.dir.path().join("service.log"), "").unwrap();
    service.start(&env);
    wait_for_stream(&service, "hooks");
    send(&service, "3", r#"[{"card": "a"}, {"card": "b"}]"#);
    assert_eq!(seen(&service), [("a".into(), 4), ("b".into(), 2)]);
}

#[cfg(feature = "sql")]
const SQL_BLOCK: &str = "-- High amounts, by the stream's threshold.\nSELECT card, amount, amount > threshold AS high\nFROM {{ df_1 }} CROSS JOIN broadcast\nWHERE country <> 'XX';\n";

#[test]
#[cfg(feature = "sql")]
fn a_sql_block_runs_in_the_engine_with_the_broadcast_values() {
    let mut manifest = webhook_manifest(&json!({}), 1 << 20);
    manifest["pipelines"][0]["blocks"][0] = json!({
        "uuid": "tag", "type": "transformer", "language": "sql",
        "file": "transformers/tag.sql", "sha256": "0", "upstream": []
    });
    let mut service = Service::with_manifest(&manifest, &[("transformers/tag.sql", SQL_BLOCK)]);
    let env = [("MAGE_SERVICE_INGEST_TOKEN", "ingest-secret")];
    service.start(&env);
    wait_for_stream(&service, "hooks");
    let (status, set) = service
        .request_text(
            "PUT",
            "/v1/streams/hooks/broadcast/threshold",
            Some(TOKEN),
            r#"{"value": 100}"#,
        )
        .unwrap();
    assert_eq!(status, 200, "{set}");
    let (status, reply) = service
        .request_with(
            "POST",
            "/v1/streams/hooks/messages",
            Some("ingest-secret"),
            r#"[{"card": "a", "amount": 50, "country": "CR"},
                {"card": "b", "amount": 150, "country": "US"},
                {"card": "c", "amount": 500, "country": "XX"}]"#,
            &[("Idempotency-Key", "1")],
        )
        .unwrap();
    assert_eq!(status, 200, "{reply}");
    let log = std::fs::read_to_string(service.dir.path().join("service.log")).unwrap();
    let rows: Vec<Value> = log
        .lines()
        .filter(|l| l.contains("\"high\""))
        .filter_map(|l| serde_json::from_str::<Value>(&l[l.find('{').unwrap()..]).ok())
        .map(|r| r.get("value").cloned().unwrap_or(r))
        .collect();
    assert_eq!(
        rows,
        [
            json!({"card": "a", "amount": 50, "high": false}),
            json!({"card": "b", "amount": 150, "high": true}),
        ]
    );
    // SQL needs no Python: the service started no worker for it.
    assert_eq!(python_workers(&service), 0);
}

/// The Python workers the service runs: its children running worker.py.
fn python_workers(service: &Service) -> usize {
    let pid = service.child.as_ref().unwrap().id().to_string();
    let out = Command::new("pgrep")
        .args(["-P", &pid, "-f", "worker.py"])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).lines().count()
}

const THRESHOLD_BLOCK: &str = "@transformer\ndef tag(messages, *args, **kwargs):\n    threshold = kwargs['broadcast'].get('threshold', 0)\n    return [dict(m, high=m['amount'] > threshold, threshold=threshold) for m in messages]\n";

#[test]
fn a_broadcast_value_changed_through_the_api_applies_from_the_next_batch_on() {
    let manifest = webhook_manifest(&json!({}), 1 << 20);
    let mut service =
        Service::with_manifest(&manifest, &[("transformers/tag.py", THRESHOLD_BLOCK)]);
    let env = [("MAGE_SERVICE_INGEST_TOKEN", "ingest-secret")];
    service.start(&env);
    wait_for_stream(&service, "hooks");
    let send = |service: &Service, key: &str, body: &str| {
        let (status, reply) = service
            .request_with(
                "POST",
                "/v1/streams/hooks/messages",
                Some("ingest-secret"),
                body,
                &[("Idempotency-Key", key)],
            )
            .unwrap();
        assert_eq!(status, 200, "{reply}");
    };
    let tagged = |service: &Service| -> Vec<(u64, bool, Value)> {
        std::fs::read_to_string(service.dir.path().join("service.log"))
            .unwrap()
            .lines()
            .filter(|l| l.contains("\"high\""))
            .filter_map(|l| serde_json::from_str::<Value>(&l[l.find('{').unwrap()..]).ok())
            .map(|r| {
                let value = r.get("value").cloned().unwrap_or(r);
                (
                    value["amount"].as_u64().unwrap(),
                    value["high"].as_bool().unwrap(),
                    value["threshold"].clone(),
                )
            })
            .collect()
    };
    let put = |service: &Service, token: &str, body: &str| {
        service
            .request_text(
                "PUT",
                "/v1/streams/hooks/broadcast/threshold",
                Some(token),
                body,
            )
            .unwrap()
    };

    send(&service, "1", r#"[{"amount": 50}]"#);
    // The control for the SQL stream's check: a Python block's stream runs a worker.
    assert!(python_workers(&service) > 0);
    let (status, set) = put(
        &service,
        TOKEN,
        r#"{"value": 100, "by": "ana", "reason": "fewer alerts"}"#,
    );
    assert_eq!(status, 200, "{set}");
    assert_eq!(set["entry"]["version"], 1);
    send(&service, "2", r#"[{"amount": 50}, {"amount": 150}]"#);
    let (_, set) = put(&service, TOKEN, r#"{"value": 40}"#);
    assert_eq!(set["entry"]["version"], 2);
    send(&service, "3", r#"[{"amount": 50}]"#);
    assert_eq!(
        tagged(&service),
        [
            (50, true, json!(0)),
            (50, false, json!(100)),
            (150, true, json!(100)),
            (50, true, json!(40)),
        ]
    );

    let (_, values) = service.get("/v1/streams/hooks/broadcast");
    assert_eq!(values["values"]["threshold"]["value"], 40);
    assert_eq!(values["values"]["threshold"]["version"], 2);
    let (_, history) = service.get("/v1/streams/hooks/broadcast/threshold/history");
    let versions: Vec<(Value, Value)> = history["history"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| (c["value"].clone(), c["by"].clone()))
        .collect();
    assert_eq!(
        versions,
        [(json!(100), json!("ana")), (json!(40), Value::Null)]
    );

    // Only the service token changes values; requests that are wrong say why.
    assert_eq!(put(&service, READ_TOKEN, r#"{"value": 1}"#).0, 403);
    let (status, error) = put(&service, TOKEN, r#"{"amount": 1}"#);
    assert_eq!(status, 400, "{error}");
    assert!(
        error["error"].as_str().unwrap().contains("value"),
        "{error}"
    );
    let (status, _) = service
        .request_text(
            "PUT",
            "/v1/streams/hooks/broadcast/Bad.Name",
            Some(TOKEN),
            r#"{"value": 1}"#,
        )
        .unwrap();
    assert_eq!(status, 400);
    assert_eq!(
        service
            .request_text(
                "PUT",
                "/v1/streams/nope/broadcast/threshold",
                Some(TOKEN),
                r#"{"value": 1}"#
            )
            .unwrap()
            .0,
        404
    );

    // A restart keeps the last version.
    service.signal("-TERM");
    std::fs::write(service.dir.path().join("service.log"), "").unwrap();
    service.start(&env);
    wait_for_stream(&service, "hooks");
    send(&service, "4", r#"[{"amount": 50}]"#);
    assert_eq!(tagged(&service), [(50, true, json!(40))]);

    let (status, removed) = service
        .request(
            "DELETE",
            "/v1/streams/hooks/broadcast/threshold?by=ana",
            Some(TOKEN),
            None,
        )
        .unwrap();
    assert_eq!(status, 200, "{removed}");
    assert_eq!(removed["entry"]["version"], 3);
    let (_, values) = service.get("/v1/streams/hooks/broadcast");
    assert_eq!(values["values"], json!({}));
}

/// A program that speaks the stream protocol (`mage::serve_stream`) as the SDK does, with a
/// block that counts messages per key in its keyed state.
const STATE_STREAM_PROGRAM: &str = r"#!/usr/bin/env python3
import json, os, socket, struct, sys

job = json.load(open(os.path.join(sys.argv[1], 'stream.json')))
[step] = job['chain']
key_field = step['state_key']
connection = socket.socket(socket.AF_UNIX)
connection.connect(job['socket'])
stream = connection.makefile('rwb')

def frame(data):
    stream.write(struct.pack('<I', len(data)) + data)

def read():
    head = stream.read(4)
    if len(head) < 4:
        return None
    return stream.read(struct.unpack('<I', head)[0])

frame(json.dumps({'type': 'ready', 'protocol': 1}).encode())
stream.flush()
while True:
    header = read()
    if header is None:
        break
    header = json.loads(header)
    state = header.get('state', {}).get(step['block_uuid'], {})
    before = dict(state)
    out = []
    for _ in range(header['count']):
        message = json.loads(read())
        key = message[key_field]
        state[key] = state.get(key, 0) + 1
        out.append(json.dumps(dict(message, seen=state[key])).encode())
    changed = {k: v for k, v in state.items() if before.get(k) != v}
    frame(json.dumps({'id': header['id'], 'ok': True,
                      'outputs': [{'block_uuid': step['block_uuid'], 'count': len(out)}],
                      'state_updates': {step['block_uuid']: changed}}).encode())
    for message in out:
        frame(message)
    stream.flush()
";

#[test]
fn a_rust_block_keeps_keyed_state_over_a_restart() {
    let mut manifest = webhook_manifest(&json!({}), 1 << 20);
    manifest["pipelines"][0]["blocks"][0] = json!({
        "uuid": "tag", "type": "transformer", "language": "rust",
        "file": "transformers/tag.rs", "sha256": "0", "upstream": [],
        "binary": "bin/mage-blocks", "entry": "tag",
        "configuration": {"state_key": "card"}
    });
    let mut service = Service::with_manifest(&manifest, &[("transformers/tag.rs", "")]);
    let program = service.dir.path().join("bin/mage-blocks");
    std::fs::create_dir_all(program.parent().unwrap()).unwrap();
    std::fs::write(&program, STATE_STREAM_PROGRAM.replace("python3", &python())).unwrap();
    std::fs::set_permissions(
        &program,
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    let env = [("MAGE_SERVICE_INGEST_TOKEN", "ingest-secret")];
    service.start(&env);
    wait_for_stream(&service, "hooks");
    let send = |service: &Service, key: &str, body: &str| {
        let (status, reply) = service
            .request_with(
                "POST",
                "/v1/streams/hooks/messages",
                Some("ingest-secret"),
                body,
                &[("Idempotency-Key", key)],
            )
            .unwrap();
        assert_eq!(status, 200, "{reply}");
    };
    let seen = |service: &Service| -> Vec<(String, u64)> {
        std::fs::read_to_string(service.dir.path().join("service.log"))
            .unwrap()
            .lines()
            .filter(|l| l.contains("\"seen\""))
            .filter_map(|l| serde_json::from_str::<Value>(&l[l.find('{').unwrap()..]).ok())
            .map(|r| {
                let value = r.get("value").cloned().unwrap_or(r);
                (
                    value["card"].as_str().unwrap().to_string(),
                    value["seen"].as_u64().unwrap(),
                )
            })
            .collect()
    };
    send(
        &service,
        "1",
        r#"[{"card": "a"}, {"card": "a"}, {"card": "b"}]"#,
    );
    send(&service, "2", r#"[{"card": "a"}]"#);
    assert_eq!(
        seen(&service),
        [
            ("a".into(), 1),
            ("a".into(), 2),
            ("b".into(), 1),
            ("a".into(), 3)
        ]
    );
    service.signal("-TERM");
    assert!(
        service
            .dir
            .path()
            .join("data/state/hooks/tag/partition-0.json")
            .is_file()
    );
    std::fs::write(service.dir.path().join("service.log"), "").unwrap();
    service.start(&env);
    wait_for_stream(&service, "hooks");
    send(&service, "3", r#"[{"card": "a"}, {"card": "b"}]"#);
    assert_eq!(seen(&service), [("a".into(), 4), ("b".into(), 2)]);
}

const WATCH_BLOCK: &str = "@transformer\ndef watch(messages, *args, **kwargs):\n    state, timers = kwargs['state'], kwargs['timers']\n    out = [dict(silent=key, since=state[key]) for key in kwargs['fired']]\n    for m in messages:\n        state[m['device']] = m['at']\n        timers[m['device']] = m['at'] + 60000\n        out.append(m)\n    return out\n";

#[test]
fn a_timer_fires_once_when_the_watermark_passes_it_and_survives_a_restart() {
    let mut manifest = webhook_manifest(&json!({}), 1 << 20);
    manifest["pipelines"][0]["blocks"][0]["configuration"] = json!({"state_key": "device"});
    manifest["pipelines"][0]["stream"]["time"] =
        json!({"field": "at", "format": "epoch_ms", "on_late": "pass"});
    let mut service = Service::with_manifest(&manifest, &[("transformers/tag.py", WATCH_BLOCK)]);
    let env = [("MAGE_SERVICE_INGEST_TOKEN", "ingest-secret")];
    service.start(&env);
    wait_for_stream(&service, "hooks");
    let send = |service: &Service, key: &str, body: &str| {
        let (status, reply) = service
            .request_with(
                "POST",
                "/v1/streams/hooks/messages",
                Some("ingest-secret"),
                body,
                &[("Idempotency-Key", key)],
            )
            .unwrap();
        assert_eq!(status, 200, "{reply}");
    };
    let alerts = |service: &Service| -> Vec<(String, i64)> {
        std::fs::read_to_string(service.dir.path().join("service.log"))
            .unwrap()
            .lines()
            .filter(|l| l.contains("\"silent\""))
            .filter_map(|l| serde_json::from_str::<Value>(&l[l.find('{').unwrap()..]).ok())
            .map(|r| {
                let value = r.get("value").cloned().unwrap_or(r);
                (
                    value["silent"].as_str().unwrap().to_string(),
                    value["since"].as_i64().unwrap(),
                )
            })
            .collect()
    };
    send(
        &service,
        "1",
        r#"[{"device": "d1", "at": 0}, {"device": "d2", "at": 30000}]"#,
    );
    assert!(alerts(&service).is_empty());
    // 70 s moves the watermark past d1's timer (60 s), not d2's, which moves to 130 s.
    send(&service, "2", r#"[{"device": "d2", "at": 70000}]"#);
    assert_eq!(alerts(&service), [("d1".into(), 0)]);
    send(&service, "3", r#"[{"device": "d2", "at": 71000}]"#);
    assert_eq!(alerts(&service).len(), 1, "a timer fires once");

    service.signal("-TERM");
    std::fs::write(service.dir.path().join("service.log"), "").unwrap();
    service.start(&env);
    wait_for_stream(&service, "hooks");
    // d2's timer, saved at 131 s, fires after the restart.
    send(&service, "4", r#"[{"device": "d3", "at": 200000}]"#);
    assert_eq!(alerts(&service), [("d2".into(), 71000)]);
}

const IDLE_WATCH_BLOCK: &str = "@transformer\ndef watch(messages, *args, **kwargs):\n    state, timers = kwargs['state'], kwargs['timers']\n    out = [dict(silent=key, since=state[key]) for key in kwargs['fired']]\n    for m in messages:\n        state[m['device']] = m['n']\n        timers[m['device']] = kwargs['watermark'] + 1500\n        out.append(m)\n    return out\n";

/// Arrival-time timers fire on an idle stream: a device that sends once and goes silent is
/// reported about 1.5 s later without another message, once, and not again after a restart.
#[test]
fn a_timer_fires_on_an_idle_stream_once_and_not_again_after_a_restart() {
    let mut manifest = webhook_manifest(&json!({}), 1 << 20);
    manifest["pipelines"][0]["blocks"][0]["configuration"] = json!({"state_key": "device"});
    let mut service =
        Service::with_manifest(&manifest, &[("transformers/tag.py", IDLE_WATCH_BLOCK)]);
    let env = [("MAGE_SERVICE_INGEST_TOKEN", "ingest-secret")];
    service.start(&env);
    wait_for_stream(&service, "hooks");
    let alerts = |service: &Service| -> Vec<(String, i64)> {
        std::fs::read_to_string(service.dir.path().join("service.log"))
            .unwrap()
            .lines()
            .filter(|l| l.contains("\"silent\""))
            .filter_map(|l| serde_json::from_str::<Value>(&l[l.find('{').unwrap()..]).ok())
            .map(|r| {
                let value = r.get("value").cloned().unwrap_or(r);
                (
                    value["silent"].as_str().unwrap().to_string(),
                    value["since"].as_i64().unwrap(),
                )
            })
            .collect()
    };
    let (status, reply) = service
        .request_with(
            "POST",
            "/v1/streams/hooks/messages",
            Some("ingest-secret"),
            r#"[{"device": "d1", "n": 7}]"#,
            &[("Idempotency-Key", "1")],
        )
        .unwrap();
    assert_eq!(status, 200, "{reply}");
    assert!(alerts(&service).is_empty());
    let deadline = Instant::now() + Duration::from_secs(10);
    while alerts(&service).is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(alerts(&service), [("d1".into(), 7)]);
    // The next ticks find nothing due.
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(alerts(&service).len(), 1, "a timer fires once");

    service.signal("-TERM");
    std::fs::write(service.dir.path().join("service.log"), "").unwrap();
    service.start(&env);
    wait_for_stream(&service, "hooks");
    std::thread::sleep(Duration::from_secs(3));
    assert!(alerts(&service).is_empty(), "fired before the restart");
}

/// With `MAGE_SERVICE_STATE_URL`, keyed state lives in the object store, not the data
/// directory: another instance (here a second service with its own data directory) picks a
/// key up where the first left it, as after a rebalance.
#[cfg(feature = "object-store")]
#[test]
fn keyed_state_in_an_object_store_follows_the_stream_to_another_instance() {
    let shared = tempfile::tempdir().unwrap();
    let url = format!("file://{}/state", shared.path().display());
    let mut manifest = webhook_manifest(&json!({}), 1 << 20);
    manifest["pipelines"][0]["blocks"][0]["configuration"] = json!({"state_key": "card"});
    let env = [
        ("MAGE_SERVICE_INGEST_TOKEN", "ingest-secret"),
        ("MAGE_SERVICE_STATE_URL", url.as_str()),
    ];
    let send = |service: &Service, key: &str, body: &str| {
        let (status, reply) = service
            .request_with(
                "POST",
                "/v1/streams/hooks/messages",
                Some("ingest-secret"),
                body,
                &[("Idempotency-Key", key)],
            )
            .unwrap();
        assert_eq!(status, 200, "{reply}");
    };
    let seen = |service: &Service| -> Vec<u64> {
        std::fs::read_to_string(service.dir.path().join("service.log"))
            .unwrap()
            .lines()
            .filter(|l| l.contains("\"seen\""))
            .filter_map(|l| serde_json::from_str::<Value>(&l[l.find('{').unwrap()..]).ok())
            .map(|r| {
                r.get("value").cloned().unwrap_or(r)["seen"]
                    .as_u64()
                    .unwrap()
            })
            .collect()
    };

    let mut first = Service::with_manifest(&manifest, &[("transformers/tag.py", COUNT_BLOCK)]);
    first.start(&env);
    wait_for_stream(&first, "hooks");
    send(&first, "1", r#"[{"card": "a"}, {"card": "a"}]"#);
    assert_eq!(seen(&first), [1, 2]);
    // <service>/<pipeline>/<block>/partition-<n>.json in the store.
    let saved = shared.path().join("state/hooks/hooks/tag/partition-0.json");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !saved.is_file() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        saved.is_file(),
        "no state in the store at {}",
        saved.display()
    );
    first.signal("-TERM");
    // Nothing in the first instance's data directory.
    assert!(!first.dir.path().join("data/state").exists());

    let mut second = Service::with_manifest(&manifest, &[("transformers/tag.py", COUNT_BLOCK)]);
    second.start(&env);
    wait_for_stream(&second, "hooks");
    send(&second, "2", r#"[{"card": "a"}]"#);
    assert_eq!(seen(&second), [3]);
}

/// Resident set of a process in KiB, from ps (Linux and macOS).
fn rss_kib(pid: u32) -> u64 {
    let output = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()
        .unwrap();
    String::from_utf8_lossy(&output.stdout)
        .trim()
        .parse()
        .unwrap()
}

// The idle memory budget (QUALITY.md, performance): the service process with its
// pipelines loaded and nothing running, under 60 MiB in a release build; with every feature
// it holds 24 MiB on macOS arm64 (2026-12-02). A test build is unoptimized and much larger
// (988 MB with every feature since delta-rs), and holds more of itself: 42 MiB on macOS
// arm64 and 100 MiB on Linux x86-64 (CI, 74 before delta-rs), so its bound is looser.
// Worker processes are their own budget.
const IDLE_RSS_BUDGET_KIB: u64 = if cfg!(debug_assertions) { 140 } else { 60 } * 1024;

#[test]
fn an_idle_service_stays_within_its_memory_budget() {
    let mut service = Service::create(false);
    service.start(&[]);
    let pid = service.child.as_ref().unwrap().id();
    std::thread::sleep(Duration::from_secs(2));
    let (status, _) = service.get("/v1/runs");
    assert_eq!(status, 200);
    let rss = rss_kib(pid);
    println!("idle service RSS: {rss} KiB");
    assert!(
        rss < IDLE_RSS_BUDGET_KIB,
        "the idle service holds {} MiB; the budget is {} MiB",
        rss / 1024,
        IDLE_RSS_BUDGET_KIB / 1024
    );
}

const WORKER_FIRST: &str = "import os\n\n@data_loader\ndef first(*args, **kwargs):\n    return {'first': os.environ.get('MAGE_TEST_WORKER', 'image')}\n";
const WORKER_MIDDLE: &str = "import os\n\n@transformer\ndef middle(data, *args, **kwargs):\n    return dict(data, middle=os.environ.get('MAGE_TEST_WORKER', 'image'))\n";
const WORKER_LAST: &str = "import os\n\n@transformer\ndef last(data, *args, **kwargs):\n    return dict(data, last=os.environ.get('MAGE_TEST_WORKER', 'image'))\n";

/// A pipeline whose middle block selects another Python worker: each block runs in its own
/// interpreter, and the chain of three Python blocks splits where the worker changes.
#[test]
fn a_block_runs_in_the_python_worker_it_selects() {
    let block = |uuid: &str, kind: &str, file: &str, upstream: &[&str]| {
        json!({"uuid": uuid, "type": kind, "language": "python", "file": file, "sha256": "0",
               "upstream": upstream})
    };
    let mut middle = block(
        "middle",
        "transformer",
        "transformers/middle.py",
        &["first"],
    );
    middle["python_worker"] = json!("other");
    let manifest = json!({
        "schema_version": 1,
        "service": {"name": "workers", "project": "proj", "exported_at": "2026-10-21T00:00:00Z",
                    "mage_version": "test", "source_sha256": "abc"},
        "python_workers": {"other": "workers/other/python"},
        "pipelines": [{
            "uuid": "mixed", "name": "mixed", "max_concurrent_runs": 1,
            "blocks": [block("first", "data_loader", "data_loaders/first.py", &[]), middle,
                       block("last", "transformer", "transformers/last.py", &["middle"])],
            "triggers": []
        }]
    });
    let mut service = Service::with_manifest(
        &manifest,
        &[
            ("data_loaders/first.py", WORKER_FIRST),
            ("transformers/middle.py", WORKER_MIDDLE),
            ("transformers/last.py", WORKER_LAST),
        ],
    );
    // The worker's interpreter: the same Python, marked, as a virtual environment would be.
    let interpreter = service.dir.path().join("workers/other/python");
    std::fs::create_dir_all(interpreter.parent().unwrap()).unwrap();
    std::fs::write(
        &interpreter,
        format!(
            "#!/bin/sh\nMAGE_TEST_WORKER=other exec \"{}\" \"$@\"\n",
            python()
        ),
    )
    .unwrap();
    std::fs::set_permissions(
        &interpreter,
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    service.start(&[]);

    let (status, run) = service.post("/v1/pipelines/mixed/runs?wait=60", &json!({}));
    assert_eq!(
        (status, run["status"].clone()),
        (201, json!("completed")),
        "{run}"
    );
    let id = run["id"].as_str().unwrap();
    let (_, output) = service.get(&format!("/v1/runs/{id}/output?block=last"));
    assert_eq!(
        output,
        json!({"first": "image", "middle": "other", "last": "image"})
    );

    // A worker the manifest does not have is refused before the service starts.
    service.signal("-TERM");
    let mut broken = manifest.clone();
    broken["python_workers"] = json!({});
    std::fs::write(service.dir.path().join("service.json"), broken.to_string()).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_mage-service"))
        .arg("serve")
        .env("MAGE_SERVICE_DIR", service.dir.path())
        .env("MAGE_SERVICE_PYTHON", python())
        .env("MAGE_SERVICE_WORKER", worker())
        .env("MAGE_SERVICE_PORT", "0")
        .env("MAGE_SERVICE_TOKEN", TOKEN)
        .output()
        .unwrap();
    assert!(!output.status.success(), "{output:?}");
    let text = String::from_utf8_lossy(&output.stdout).to_string()
        + &String::from_utf8_lossy(&output.stderr);
    assert!(
        text.contains("runs in Python worker other, which the service does not have"),
        "{text}"
    );
}

const STREAM_FIRST: &str = "import os\n\n@transformer\ndef first(messages, *args, **kwargs):\n    return [dict(m, first=os.environ.get('MAGE_TEST_WORKER', 'image')) for m in messages]\n";
const STREAM_SECOND: &str = "import os\n\n@transformer\ndef second(messages, *args, **kwargs):\n    return [dict(m, second=os.environ.get('MAGE_TEST_WORKER', 'image')) for m in messages]\n";

/// A stream whose second block selects another Python worker: its blocks run as two
/// sessions, each in its own interpreter.
#[test]
fn a_stream_runs_each_block_in_its_python_worker() {
    let manifest = json!({
        "schema_version": 2,
        "service": {"name": "worker-stream", "project": "proj",
                    "exported_at": "2026-10-21T00:00:00Z", "mage_version": "test",
                    "source_sha256": "abc"},
        "python_workers": {"other": "workers/other/python"},
        "pipelines": [{
            "uuid": "hooks", "name": "hooks", "max_concurrent_runs": 1, "variables": {},
            "blocks": [
                {"uuid": "first", "type": "transformer", "language": "python",
                 "file": "transformers/first.py", "sha256": "0", "upstream": []},
                {"uuid": "second", "type": "transformer", "language": "python",
                 "file": "transformers/second.py", "sha256": "0", "upstream": ["first"],
                 "python_worker": "other"}
            ],
            "triggers": [],
            "stream": {
                "source": {"name": "hook", "kind": "http", "config": {}},
                "sinks": [{"name": "out", "kind": "stdout", "after": "second"}],
                "batch": {"max_records": 100, "max_wait_ms": 50, "max_bytes": 1 << 20}
            }
        }]
    });
    let mut service = Service::with_manifest(
        &manifest,
        &[
            ("transformers/first.py", STREAM_FIRST),
            ("transformers/second.py", STREAM_SECOND),
        ],
    );
    let interpreter = service.dir.path().join("workers/other/python");
    std::fs::create_dir_all(interpreter.parent().unwrap()).unwrap();
    std::fs::write(
        &interpreter,
        format!(
            "#!/bin/sh\nMAGE_TEST_WORKER=other exec \"{}\" \"$@\"\n",
            python()
        ),
    )
    .unwrap();
    std::fs::set_permissions(
        &interpreter,
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    service.start(&[("MAGE_SERVICE_INGEST_TOKEN", "ingest-secret")]);
    wait_for_stream(&service, "hooks");
    let (status, reply) = service
        .request_with(
            "POST",
            "/v1/streams/hooks/messages",
            Some("ingest-secret"),
            r#"[{"n": 1}, {"n": 2}]"#,
            &[("Idempotency-Key", "1")],
        )
        .unwrap();
    assert_eq!(status, 200, "{reply}");
    let written = |service: &Service| -> Vec<Value> {
        std::fs::read_to_string(service.dir.path().join("service.log"))
            .unwrap()
            .lines()
            .filter(|l| l.contains("\"second\""))
            .filter_map(|l| serde_json::from_str::<Value>(&l[l.find('{').unwrap()..]).ok())
            .map(|v| v.get("value").cloned().unwrap_or(v))
            .collect()
    };
    let deadline = Instant::now() + Duration::from_secs(20);
    while written(&service).len() < 2 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    let messages = written(&service);
    assert_eq!(messages.len(), 2, "{messages:?}");
    for message in messages {
        assert_eq!(
            (message["first"].as_str(), message["second"].as_str()),
            (Some("image"), Some("other")),
            "{message}"
        );
    }
}

/// With `MAGE_SERVICE_AUDIT_URL`, audit records leave the instance: what the workers wrote is
/// copied while the service runs, and the last lines when it stops.
#[cfg(feature = "object-store")]
#[test]
fn audit_records_are_copied_to_the_audit_store_and_the_last_ones_at_shutdown() {
    let shared = tempfile::tempdir().unwrap();
    let url = format!("file://{}/audit", shared.path().display());
    let mut service = Service::create(false);
    let file = service
        .dir
        .path()
        .join("data/audit/churn/2026-10-22-41.jsonl");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, "{\"key\":1}\n{\"key\":2}\n").unwrap();
    service.start(&[
        ("MAGE_SERVICE_AUDIT_URL", url.as_str()),
        ("MAGE_SERVICE_AUDIT_SHIP_SECONDS", "1"),
    ]);

    let copied = |count: usize| -> String {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let mut objects: Vec<PathBuf> = walk(&shared.path().join("audit"));
            objects.sort();
            let text: String = objects
                .iter()
                .map(|p| std::fs::read_to_string(p).unwrap())
                .collect();
            if text.lines().count() >= count || Instant::now() > deadline {
                return text;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    };
    assert_eq!(copied(2), "{\"key\":1}\n{\"key\":2}\n");

    // Restarted with no pass due for an hour: the line written before it stops goes up
    // at shutdown, after the two copied before the restart.
    service.signal("-TERM");
    service.start(&[
        ("MAGE_SERVICE_AUDIT_URL", url.as_str()),
        ("MAGE_SERVICE_AUDIT_SHIP_SECONDS", "3600"),
    ]);
    std::fs::write(&file, "{\"key\":1}\n{\"key\":2}\n{\"key\":3}\n").unwrap();
    service.signal("-TERM");
    assert_eq!(copied(3), "{\"key\":1}\n{\"key\":2}\n{\"key\":3}\n");
}

fn walk(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
    {
        let path = entry.path();
        if path.is_dir() {
            found.extend(walk(&path));
        } else {
            found.push(path);
        }
    }
    found
}

/// An OpenTelemetry collector on a local port: the spans of each OTLP/HTTP JSON request.
fn collector() -> (String, std::sync::mpsc::Receiver<Value>) {
    use std::io::{BufRead, BufReader};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let (mut path, mut length) = (String::new(), 0);
            reader.read_line(&mut path).unwrap();
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            assert!(path.starts_with("POST /v1/traces "), "{path}");
            let request: Value = serde_json::from_slice(&body).unwrap();
            for span in request["resourceSpans"][0]["scopeSpans"][0]["spans"]
                .as_array()
                .unwrap()
            {
                let _ = tx.send(span.clone());
            }
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}");
        }
    });
    (url, rx)
}

#[test]
fn a_run_is_traced_from_the_api_request_into_the_block_code() {
    let (endpoint, spans) = collector();
    let mut service = Service::with_manifest(
        &json!({
            "schema_version": 1,
            "service": {"name": "traced-service", "project": "proj",
                        "exported_at": "2026-10-10T00:00:00Z", "mage_version": "test",
                        "source_sha256": "abc"},
            "pipelines": [{"uuid": "traced", "name": "traced", "max_concurrent_runs": 1,
                "blocks": [{"uuid": "traced", "type": "data_loader", "language": "python",
                            "file": "data_loaders/traced.py", "sha256": "0", "upstream": []}]}]
        }),
        &[(
            "data_loaders/traced.py",
            "import os\n\n@data_loader\ndef traced(*args, **kwargs):\n    return {'traceparent': os.environ.get('TRACEPARENT')}\n",
        )],
    );
    service.start(&[("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint)]);
    let trace = "4bf92f3577b34da6a3ce929d0e0e4736";
    let caller = "00f067aa0ba902b7";

    let (status, run) = service
        .request_with(
            "POST",
            "/v1/pipelines/traced/runs?wait=60&output=traced",
            Some(TOKEN),
            "{}",
            &[("traceparent", &format!("00-{trace}-{caller}-01"))],
        )
        .unwrap();
    assert_eq!(status, 201, "{run}");

    let mut by_name = std::collections::BTreeMap::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    while by_name.len() < 3 && Instant::now() < deadline {
        if let Ok(span) = spans.recv_timeout(Duration::from_millis(200)) {
            by_name.insert(span["name"].as_str().unwrap().to_string(), span);
        }
    }
    let names: Vec<&String> = by_name.keys().collect();
    let request = &by_name["POST /v1/pipelines/{pipeline}/runs"];
    let run_span = by_name
        .get("run traced")
        .unwrap_or_else(|| panic!("{names:?}"));
    let block = by_name
        .get("block traced")
        .unwrap_or_else(|| panic!("{names:?}"));
    for span in [request, run_span, block] {
        assert_eq!(span["traceId"], trace, "{span}");
    }
    // The caller's span, the request, the run, the block: one chain of parents.
    assert_eq!(request["parentSpanId"], caller);
    assert_eq!(request["kind"], 2);
    assert_eq!(run_span["parentSpanId"], request["spanId"]);
    assert_eq!(block["parentSpanId"], run_span["spanId"]);
    let attribute = |span: &Value, key: &str| {
        span["attributes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["key"] == key)
            .map(|a| a["value"].clone())
    };
    assert_eq!(
        attribute(run_span, "mage.run_id"),
        Some(json!({"stringValue": run["id"]}))
    );
    assert_eq!(
        attribute(block, "mage.attempt"),
        Some(json!({"intValue": "1"}))
    );
    assert_eq!(
        attribute(request, "http.response.status_code"),
        Some(json!({"intValue": "201"}))
    );
    // Block code sees the block's span, so its own spans join the trace.
    assert_eq!(
        run["output"]["traceparent"],
        format!("00-{trace}-{}-01", block["spanId"].as_str().unwrap())
    );
    // Health checks are not traced.
    service.get("/healthz");
    std::thread::sleep(Duration::from_millis(1500));
    assert!(
        spans.try_iter().all(|s| s["name"] != "GET /healthz"),
        "a health check was traced"
    );
    let (_, metrics) = service.get("/metrics");
    let sent: u64 = metrics
        .as_str()
        .unwrap()
        .lines()
        .find_map(|l| l.strip_prefix("mage_service_trace_spans_total{outcome=\"sent\"} "))
        .unwrap()
        .parse()
        .unwrap();
    assert!(sent >= 3, "{sent} spans sent");
}

#[test]
fn a_retried_attempt_resumes_from_the_blocks_last_checkpoint() {
    let mut service = Service::with_manifest(
        &json!({
            "schema_version": 1,
            "service": {"name": "checkpoints", "project": "proj",
                        "exported_at": "2026-10-10T00:00:00Z", "mage_version": "test",
                        "source_sha256": "abc"},
            "pipelines": [{"uuid": "pages", "name": "pages", "max_concurrent_runs": 1,
                "blocks": [{"uuid": "pages", "type": "data_loader", "language": "python",
                            "file": "data_loaders/pages.py", "sha256": "0", "upstream": [],
                            "retry": {"retries": 1, "delay_seconds": 0.1,
                                      "max_delay_seconds": 1.0,
                                      "exponential_backoff": false}}]}]
        }),
        &[(
            "data_loaders/pages.py",
            "@data_loader\ndef load(*args, **kwargs):\n    checkpoint = kwargs['checkpoint']\n    start = checkpoint.load('page', 0)\n    for page in range(start, 5):\n        checkpoint.save('page', page + 1)\n        if page == 2 and start == 0:\n            raise RuntimeError('the source went away')\n    return {'started_at': start}\n",
        )],
    );
    service.start(&[]);

    let (status, run) = service.post("/v1/pipelines/pages/runs?wait=60&output=pages", &json!({}));

    assert_eq!(status, 201, "{run}");
    assert_eq!(run["status"], "completed", "{run}");
    // The second attempt started at page 3, where the first stopped.
    assert_eq!(run["output"], json!({"started_at": 3}), "{run}");
    // Completed: no checkpoints are left for the block.
    let left: Vec<PathBuf> = walk(service.dir.path())
        .into_iter()
        .filter(|p| p.components().any(|c| c.as_os_str() == "checkpoints"))
        .filter(|p| p.extension().is_some_and(|e| e == "json"))
        .collect();
    assert!(left.is_empty(), "{left:?}");
}

#[test]
fn errors_that_another_attempt_cannot_fix_are_not_tried_again() {
    let block = |uuid: &str, never_retry: Value| {
        let mut retry = json!({"retries": 2, "delay_seconds": 0.1, "max_delay_seconds": 1.0,
                               "exponential_backoff": false});
        if !never_retry.is_null() {
            retry["never_retry"] = never_retry;
        }
        json!({"uuid": uuid, "name": uuid, "max_concurrent_runs": 1,
               "blocks": [{"uuid": uuid, "type": "data_loader", "language": "python",
                           "file": format!("data_loaders/{uuid}.py"), "sha256": "0",
                           "upstream": [], "retry": retry}]})
    };
    let mut service = Service::with_manifest(
        &json!({
            "schema_version": 1,
            "service": {"name": "stops", "project": "proj",
                        "exported_at": "2026-10-10T00:00:00Z", "mage_version": "test",
                        "source_sha256": "abc"},
            "pipelines": [
                block("says_so", Value::Null),
                block("by_type", json!(["OSError"])),
                block("by_text", json!(["404"])),
                block("other", json!(["500", "KeyError"])),
            ]
        }),
        &[
            (
                "data_loaders/says_so.py",
                "from mage_ai.retries import StopRetrying\n\n@data_loader\ndef load(*args, **kwargs):\n    raise StopRetrying('not published yet')\n",
            ),
            (
                "data_loaders/by_type.py",
                "@data_loader\ndef load(*args, **kwargs):\n    raise FileNotFoundError('no such file')\n",
            ),
            (
                "data_loaders/by_text.py",
                "@data_loader\ndef load(*args, **kwargs):\n    raise RuntimeError('404 Client Error')\n",
            ),
            (
                "data_loaders/other.py",
                "@data_loader\ndef load(*args, **kwargs):\n    raise RuntimeError('row 1500 is busy')\n",
            ),
        ],
    );
    service.start(&[]);

    for (pipeline, attempts) in [("says_so", 1), ("by_type", 1), ("by_text", 1), ("other", 3)] {
        let path = format!("/v1/pipelines/{pipeline}/runs?wait=60");
        let (_, run) = service.post(&path, &json!({}));
        assert_eq!(run["status"], "failed", "{run}");
        assert_eq!(run["blocks"][0]["attempts"], attempts, "{pipeline}: {run}");
    }
}

#[test]
fn a_streams_batches_are_traced_with_their_transform_and_writes() {
    let (endpoint, spans) = collector();
    let mut service = Service::with_manifest(
        &webhook_manifest(&json!({}), 1 << 20),
        &[("transformers/tag.py", TAG_BLOCK)],
    );
    service.start(&[
        ("MAGE_SERVICE_INGEST_TOKEN", "ingest-secret"),
        ("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint),
    ]);
    wait_for_stream(&service, "hooks");

    let (status, body) = service
        .request_with(
            "POST",
            "/v1/streams/hooks/messages",
            Some("ingest-secret"),
            r#"[{"id": 1}, {"id": 2}, {"id": 3}]"#,
            &[],
        )
        .unwrap();
    assert_eq!(status, 200, "{body}");

    let mut seen: Vec<Value> = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline && !seen.iter().any(|s| s["name"] == "stream hooks batch") {
        if let Ok(span) = spans.recv_timeout(Duration::from_millis(200)) {
            seen.push(span);
        }
    }
    let names: Vec<&str> = seen.iter().filter_map(|s| s["name"].as_str()).collect();
    let batch = seen
        .iter()
        .find(|s| s["name"] == "stream hooks batch")
        .unwrap_or_else(|| panic!("{names:?}"));
    for child in ["transform", "write"] {
        let span = seen
            .iter()
            .find(|s| s["name"] == child)
            .unwrap_or_else(|| panic!("no {child} span in {names:?}"));
        assert_eq!(span["parentSpanId"], batch["spanId"], "{child}");
        assert_eq!(span["traceId"], batch["traceId"], "{child}");
    }
    let count = batch["attributes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["key"] == "messaging.batch.message_count")
        .map(|a| a["value"]["intValue"].clone());
    assert_eq!(count, Some(json!("3")), "{batch}");
}
