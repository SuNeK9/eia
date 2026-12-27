// Native buffered ASCII fallback when memtier_benchmark is unavailable.
// Arguments: port clients pipeline requests keyspace value_bytes GET|SET.
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Barrier};
use std::time::Instant;

fn percentile(values: &[u128], p: usize) -> u128 {
    values[((values.len() * p + 99) / 100)
        .saturating_sub(1)
        .min(values.len() - 1)]
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 8 {
        return Err(
            "usage: memcached_load PORT CLIENTS PIPELINE REQUESTS KEYSPACE VALUE_BYTES GET|SET"
                .into(),
        );
    }
    let port: u16 = args[1].parse()?;
    let clients: usize = args[2].parse()?;
    let pipeline: usize = args[3].parse()?;
    let requests: usize = args[4].parse()?;
    let keyspace: usize = args[5].parse()?;
    let value_bytes: usize = args[6].parse()?;
    let operation = args[7].as_str();
    if clients == 0
        || pipeline == 0
        || requests == 0
        || keyspace == 0
        || !matches!(operation, "GET" | "SET")
    {
        return Err("invalid run settings".into());
    }
    let streams: Vec<(TcpStream, TcpStream)> = (0..clients)
        .map(|_| -> std::io::Result<_> {
            let stream = TcpStream::connect(("127.0.0.1", port))?;
            stream.set_nodelay(true)?;
            let reader_stream = stream.try_clone()?;
            Ok((stream, reader_stream))
        })
        .collect::<Result<_, _>>()?;
    let barrier = Arc::new(Barrier::new(clients + 1));
    let handles: Vec<_> = streams
        .into_iter()
        .enumerate()
        .map(|(worker, (stream, reader_stream))| {
            let barrier = Arc::clone(&barrier);
            let operation = operation.to_string();
            std::thread::spawn(move || -> Result<Vec<u128>, String> {
                let mut reader = BufReader::new(reader_stream);
                let mut writer = stream;
                let value = vec![b'x'; value_bytes];
                let count = requests / clients + usize::from(worker < requests % clients);
                let mut latencies = Vec::with_capacity(count);
                barrier.wait();
                for batch_start in (0..count).step_by(pipeline) {
                    let batch = pipeline.min(count - batch_start);
                    let begin = Instant::now();
                    let mut payload = Vec::with_capacity(batch * (value_bytes + 64));
                    for offset in 0..batch {
                        let key = (worker * 17 + (batch_start + offset) * 31) % keyspace;
                        if operation == "GET" {
                            payload.extend_from_slice(format!("get k{key}\r\n").as_bytes());
                        } else {
                            payload.extend_from_slice(
                                format!("set k{key} 0 0 {value_bytes}\r\n").as_bytes(),
                            );
                            payload.extend_from_slice(&value);
                            payload.extend_from_slice(b"\r\n");
                        }
                    }
                    writer.write_all(&payload).map_err(|e| e.to_string())?;
                    for _ in 0..batch {
                        let mut line = String::new();
                        reader.read_line(&mut line).map_err(|e| e.to_string())?;
                        if operation == "SET" {
                            if line != "STORED\r\n" {
                                return Err(format!("SET reply: {line:?}"));
                            }
                        } else if line.starts_with("VALUE ") {
                            let size: usize = line
                                .split_whitespace()
                                .nth(3)
                                .ok_or("missing size")?
                                .parse::<usize>()
                                .map_err(|e| e.to_string())?;
                            let mut body = vec![0; size + 2];
                            reader.read_exact(&mut body).map_err(|e| e.to_string())?;
                            line.clear();
                            reader.read_line(&mut line).map_err(|e| e.to_string())?;
                            if line != "END\r\n" {
                                return Err(format!("GET trailer: {line:?}"));
                            }
                        } else if line != "END\r\n" {
                            return Err(format!("GET reply: {line:?}"));
                        }
                    }
                    // Pipeline latency is batch completion time for each request, not isolated service time.
                    latencies.extend(std::iter::repeat_n(begin.elapsed().as_micros(), batch));
                }
                Ok(latencies)
            })
        })
        .collect();
    let start = Instant::now();
    barrier.wait();
    let mut latencies = Vec::with_capacity(requests);
    for handle in handles {
        latencies.extend(
            handle
                .join()
                .map_err(|_| "worker panicked")?
                .map_err(|e| format!("worker: {e}"))?,
        );
    }
    let elapsed = start.elapsed().as_secs_f64();
    latencies.sort_unstable();
    println!(
        "{:.2},{},{},{}",
        requests as f64 / elapsed,
        percentile(&latencies, 50),
        percentile(&latencies, 95),
        percentile(&latencies, 99)
    );
    Ok(())
}
