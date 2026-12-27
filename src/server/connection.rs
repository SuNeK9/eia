use crate::engine::EvictionPolicy;
use crate::protocol::{self, Frame, MAX_BULK_LEN, encode, parse_frame};
use crate::state::ServerState;
use bytes::{Buf, BytesMut};
use std::io;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

// Two maximum-sized arguments (key and value), plus framing and options.
const MAX_REQUEST_LEN: usize = 2 * MAX_BULK_LEN + 1024 * 1024;
// A single larger reply is written directly, leaving the reusable batch bounded.
const MAX_REPLY_BATCH_LEN: usize = 64 * 1024;

async fn flush_replies(stream: &mut TcpStream, replies: &mut Vec<u8>) -> io::Result<()> {
    if !replies.is_empty() {
        stream.write_all(replies).await?;
        replies.clear();
    }
    Ok(())
}

pub async fn handle_connection<P: EvictionPolicy + Send + 'static>(
    mut stream: TcpStream,
    state: Arc<Mutex<ServerState<P>>>,
    policy: String,
) -> io::Result<()> {
    // Keep latency low for a single request even when there is no batch to send.
    stream.set_nodelay(true)?;
    let mut buffer = BytesMut::with_capacity(4096);
    let mut replies = Vec::with_capacity(4096);
    loop {
        loop {
            match parse_frame(&buffer) {
                Ok(Some((request, used))) => {
                    buffer.advance(used);
                    let quit = matches!(&request, Frame::Array(args) if args.first().is_some_and(|arg| match arg { Frame::Bulk(Some(bytes)) | Frame::Simple(bytes) => bytes.eq_ignore_ascii_case(b"QUIT"), _ => false }));
                    let reply = {
                        let mut guard = state
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        protocol::run(&mut *guard, request, &policy)
                    };
                    // Encoding and I/O happen after releasing the state lock.
                    let encoded = encode(&reply.into_frame());
                    if encoded.len() > MAX_REPLY_BATCH_LEN {
                        flush_replies(&mut stream, &mut replies).await?;
                        stream.write_all(&encoded).await?;
                        if quit {
                            return Ok(());
                        }
                        continue;
                    }
                    if replies.len().saturating_add(encoded.len()) > MAX_REPLY_BATCH_LEN {
                        flush_replies(&mut stream, &mut replies).await?;
                    }
                    replies.extend_from_slice(&encoded);
                    if replies.len() >= MAX_REPLY_BATCH_LEN {
                        flush_replies(&mut stream, &mut replies).await?;
                    }
                    if quit {
                        flush_replies(&mut stream, &mut replies).await?;
                        return Ok(());
                    }
                }
                Ok(None) => break,
                Err(error) => {
                    flush_replies(&mut stream, &mut replies).await?;
                    stream
                        .write_all(&encode(&Frame::err(format!("ERR {error}"))))
                        .await?;
                    return Ok(());
                }
            }
        }
        flush_replies(&mut stream, &mut replies).await?;
        if buffer.len() == MAX_REQUEST_LEN {
            stream
                .write_all(&encode(&Frame::err("ERR request exceeds size limit")))
                .await?;
            return Ok(());
        }
        // Never read past the current request budget. A complete frame at
        // the exact limit is parsed first, and pipelined frames start fresh.
        let read = (&mut stream)
            .take((MAX_REQUEST_LEN - buffer.len()) as u64)
            .read_buf(&mut buffer)
            .await?;
        if read == 0 {
            return Ok(());
        }
    }
}
