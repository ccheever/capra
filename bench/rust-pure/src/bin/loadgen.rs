//! Minimal high-throughput HTTP/1.1 keep-alive load generator for Capra benchmarks.
//! Reuses `tokio` from `bench/rust-pure` so the client is never the throughput bottleneck.

use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

struct Args {
    addr: String,
    path: String,
    body: String,
    headers: Vec<(String, String)>,
    concurrency: usize,
    warmup_ms: u64,
    duration_ms: u64,
}

fn parse_args() -> Args {
    let mut it = std::env::args().skip(1);
    let mut addr = "127.0.0.1:3000".to_owned();
    let mut path = "/healthz".to_owned();
    let mut body = String::new();
    let mut headers = Vec::new();
    let mut concurrency = 32usize;
    let mut warmup_ms = 500u64;
    let mut duration_ms = 3000u64;

    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--addr" => addr = it.next().expect("--addr"),
            "--path" => path = it.next().expect("--path"),
            "--body" => body = it.next().expect("--body"),
            "--header" => {
                let h = it.next().expect("--header");
                if let Some((k, v)) = h.split_once(':') {
                    headers.push((k.trim().to_owned(), v.trim().to_owned()));
                }
            }
            "--concurrency" => concurrency = it.next().expect("--concurrency").parse().unwrap(),
            "--warmup-ms" => warmup_ms = it.next().expect("--warmup-ms").parse().unwrap(),
            "--duration-ms" => duration_ms = it.next().expect("--duration-ms").parse().unwrap(),
            other => panic!("unknown arg: {other}"),
        }
    }
    Args {
        addr,
        path,
        body,
        headers,
        concurrency,
        warmup_ms,
        duration_ms,
    }
}

async fn read_http_response(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    line_buf: &mut String,
    discard: &mut Vec<u8>,
) -> Result<(u16, bool), String> {
    line_buf.clear();
    let n = reader.read_line(line_buf).await.map_err(|e| e.to_string())?;
    if n == 0 {
        return Err("eof".to_owned());
    }
    let status: u16 = line_buf
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| format!("bad status line: {line_buf:?}"))?;

    let mut content_length: Option<usize> = None;
    let mut chunked = false;
    let mut conn_close = false;

    loop {
        line_buf.clear();
        let n = reader.read_line(line_buf).await.map_err(|e| e.to_string())?;
        if n == 0 || line_buf == "\r\n" || line_buf == "\n" {
            break;
        }
        if let Some((k, v)) = line_buf.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                content_length = v.trim().parse().ok();
            } else if k.eq_ignore_ascii_case("transfer-encoding")
                && v.to_ascii_lowercase().contains("chunked")
            {
                chunked = true;
            } else if k.eq_ignore_ascii_case("connection")
                && v.to_ascii_lowercase().contains("close")
            {
                conn_close = true;
            }
        }
    }

    if chunked {
        loop {
            line_buf.clear();
            let n = reader.read_line(line_buf).await.map_err(|e| e.to_string())?;
            if n == 0 {
                return Err("eof in chunk size".to_owned());
            }
            let size_hex = line_buf.trim().split(';').next().unwrap_or("");
            let sz = usize::from_str_radix(size_hex, 16)
                .map_err(|e| format!("bad chunk size {size_hex:?}: {e}"))?;
            if sz == 0 {
                line_buf.clear();
                let _ = reader.read_line(line_buf).await;
                break;
            }
            discard.resize(sz + 2, 0);
            reader.read_exact(discard).await.map_err(|e| e.to_string())?;
        }
    } else if let Some(len) = content_length
        && len > 0
    {
        discard.resize(len, 0);
        reader.read_exact(discard).await.map_err(|e| e.to_string())?;
    }

    Ok((status, conn_close))
}

#[tokio::main]
async fn main() {
    let args = parse_args();
    let mut raw_req = format!(
        "POST {} HTTP/1.1\r\nHost: {}\r\nConnection: keep-alive\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        args.path,
        args.addr,
        args.body.len()
    );
    for (k, v) in &args.headers {
        raw_req.push_str(&format!("{k}: {v}\r\n"));
    }
    raw_req.push_str("\r\n");
    raw_req.push_str(&args.body);
    let req_bytes = std::sync::Arc::new(raw_req.into_bytes());
    let addr = std::sync::Arc::new(args.addr);

    let start = Instant::now();
    let warmup_end = start + Duration::from_millis(args.warmup_ms);
    let bench_end = warmup_end + Duration::from_millis(args.duration_ms);

    let mut handles = Vec::with_capacity(args.concurrency);
    for _ in 0..args.concurrency {
        let addr = std::sync::Arc::clone(&addr);
        let req_bytes = std::sync::Arc::clone(&req_bytes);
        handles.push(tokio::spawn(async move {
            let mut latencies_us: Vec<u64> = Vec::with_capacity(8192);
            let mut errors: u64 = 0;
            let mut conn: Option<(
                BufReader<tokio::net::tcp::OwnedReadHalf>,
                tokio::net::tcp::OwnedWriteHalf,
            )> = None;
            let mut line_buf = String::with_capacity(256);
            let mut discard = Vec::with_capacity(4096);

            loop {
                let now = Instant::now();
                if now >= bench_end {
                    break;
                }
                if conn.is_none() {
                    match TcpStream::connect(addr.as_str()).await {
                        Ok(stream) => {
                            let _ = stream.set_nodelay(true);
                            let (r, w) = stream.into_split();
                            conn = Some((BufReader::with_capacity(8192, r), w));
                        }
                        Err(_) => {
                            if now >= warmup_end {
                                errors += 1;
                            }
                            tokio::time::sleep(Duration::from_millis(2)).await;
                            continue;
                        }
                    }
                }
                let (reader, writer) = conn.as_mut().unwrap();
                let t0 = Instant::now();
                if writer.write_all(&req_bytes).await.is_err() {
                    conn = None;
                    if t0 >= warmup_end {
                        errors += 1;
                    }
                    continue;
                }
                match read_http_response(reader, &mut line_buf, &mut discard).await {
                    Ok((status, close)) => {
                        let elapsed = t0.elapsed().as_micros() as u64;
                        if close {
                            conn = None;
                        }
                        if t0 >= warmup_end && Instant::now() <= bench_end + Duration::from_secs(2) {
                            if status == 200 {
                                latencies_us.push(elapsed);
                            } else {
                                errors += 1;
                            }
                        }
                    }
                    Err(_) => {
                        conn = None;
                        if t0 >= warmup_end {
                            errors += 1;
                        }
                    }
                }
            }
            (latencies_us, errors)
        }));
    }

    let mut all_lat = Vec::new();
    let mut total_errors = 0u64;
    for h in handles {
        let (mut lats, errs) = h.await.unwrap();
        all_lat.append(&mut lats);
        total_errors += errs;
    }

    let measured_secs = (args.duration_ms as f64) / 1000.0;
    let count = all_lat.len() as u64;
    let rps = (count as f64) / measured_secs;
    all_lat.sort_unstable();

    let pct = |p: f64| -> u64 {
        if all_lat.is_empty() {
            return 0;
        }
        let idx = (((all_lat.len() - 1) as f64) * p).round() as usize;
        all_lat[idx.min(all_lat.len() - 1)]
    };

    let out = serde_json::json!({
        "count": count,
        "errors": total_errors,
        "duration_ms": args.duration_ms,
        "rps": rps,
        "p50_us": pct(0.50),
        "p95_us": pct(0.95),
        "p99_us": pct(0.99),
        "max_us": all_lat.last().copied().unwrap_or(0),
    });
    println!("{out}");
}
