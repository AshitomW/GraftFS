//! Asynchronous binary TCP chunk server backed by [`DiskChunkStore`].

use crate::store::{DiskChunkStore, ScrubReport};
use bytes::Bytes;
use graftfs_proto::{
    ChunkNodeId, ChunkWireRequest, ChunkWireResponse, Frame, FsError, FsResult, Opcode, read_frame,
    write_frame,
};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tracing::debug;

/// Binary TCP chunk storage node serving parallel put/get/has/delete/health RPCs.
pub struct ChunkServer {
    node_id: ChunkNodeId,
    local_addr: SocketAddr,
    store: Arc<DiskChunkStore>,
    running: Arc<AtomicBool>,
    stop_notify: Arc<Notify>,
}

impl ChunkServer {
    /// Binds a chunk server on `listen_addr` backed by `store`.
    pub async fn bind(
        node_id: ChunkNodeId,
        listen_addr: SocketAddr,
        store: Arc<DiskChunkStore>,
    ) -> FsResult<Self> {
        let listener = TcpListener::bind(listen_addr).await?;
        Self::from_listener(node_id, listener, store)
    }

    /// Starts a chunk server using a pre-bound [`TcpListener`].
    pub fn from_listener(
        node_id: ChunkNodeId,
        listener: TcpListener,
        store: Arc<DiskChunkStore>,
    ) -> FsResult<Self> {
        let local_addr = listener.local_addr()?;
        let running = Arc::new(AtomicBool::new(true));
        let stop_notify = Arc::new(Notify::new());
        let accept_running = running.clone();
        let accept_notify = stop_notify.clone();
        let accept_store = store.clone();

        tokio::spawn(async move {
            while accept_running.load(Ordering::Relaxed) {
                let accepted = tokio::select! {
                    _ = accept_notify.notified() => break,
                    res = listener.accept() => res,
                };
                match accepted {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nodelay(true);
                        let conn_running = accept_running.clone();
                        let conn_notify = accept_notify.clone();
                        let conn_store = accept_store.clone();
                        tokio::spawn(async move {
                            while conn_running.load(Ordering::Relaxed) {
                                let frame_res = tokio::select! {
                                    _ = conn_notify.notified() => break,
                                    res = read_frame(&mut stream) => res,
                                };
                                let frame = match frame_res {
                                    Ok(f) => f,
                                    Err(_) => break,
                                };
                                let resp = Self::dispatch_frame(node_id, &conn_store, frame).await;
                                if write_frame(&mut stream, &resp).await.is_err() {
                                    break;
                                }
                            }
                        });
                    }
                    Err(e) => {
                        debug!("chunk server {node_id} accept stopped: {e}");
                        break;
                    }
                }
            }
        });

        Ok(Self {
            node_id,
            local_addr,
            store,
            running,
            stop_notify,
        })
    }

    async fn dispatch_frame(
        node_id: ChunkNodeId,
        store: &Arc<DiskChunkStore>,
        frame: Frame,
    ) -> Frame {
        let req_id = frame.header.req_id;
        let req: ChunkWireRequest = match frame.decode_meta() {
            Ok(r) => r,
            Err(e) => return Self::err_frame(req_id, e),
        };

        let store_clone = store.clone();
        let payload = frame.payload;
        let result = tokio::task::spawn_blocking(move || match req {
            ChunkWireRequest::Put { expected_digest } => {
                let (digest, raw_size) = store_clone.put(expected_digest, &payload)?;
                Ok((ChunkWireResponse::PutOk { digest, raw_size }, Bytes::new()))
            }
            ChunkWireRequest::Get {
                digest,
                offset,
                len,
            } => match store_clone.get(&digest, offset, len)? {
                Some(data) => Ok((ChunkWireResponse::GetOk { digest }, data)),
                None => Err(FsError::NotFound(format!("chunk {digest:?} missing"))),
            },
            ChunkWireRequest::Has { digest } => {
                let exists = store_clone.contains(&digest);
                Ok((ChunkWireResponse::HasOk { exists }, Bytes::new()))
            }
            ChunkWireRequest::Delete {
                digest,
                delete_epoch,
                min_live_epoch,
            } => {
                let deleted = store_clone.delete_if_epoch(&digest, delete_epoch, min_live_epoch)?;
                Ok((ChunkWireResponse::DeleteOk { deleted }, Bytes::new()))
            }
            ChunkWireRequest::HealthPing => {
                let free_bytes = store_clone.free_bytes();
                Ok((
                    ChunkWireResponse::HealthOk {
                        node_id,
                        health_score: 1.0,
                        free_bytes,
                    },
                    Bytes::new(),
                ))
            }
        })
        .await;

        match result {
            Ok(Ok((resp, out_payload))) => {
                Frame::encode_typed(Opcode::ChunkResp, req_id, &resp, out_payload)
                    .unwrap_or_else(|e| Self::err_frame(req_id, e))
            }
            Ok(Err(e)) => Self::err_frame(req_id, e),
            Err(e) => Self::err_frame(req_id, FsError::Internal(e.to_string())),
        }
    }

    fn err_frame(req_id: u64, err: FsError) -> Frame {
        let resp = ChunkWireResponse::Err(err);
        Frame::encode_typed(Opcode::ChunkResp, req_id, &resp, Bytes::new()).unwrap_or_else(|_| {
            Frame {
                header: graftfs_proto::FrameHeader {
                    opcode: Opcode::ChunkResp,
                    meta_len: 0,
                    payload_len: 0,
                    req_id,
                },
                meta: Vec::new(),
                payload: Bytes::new(),
            }
        })
    }

    /// Returns the bound listening address.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Returns the chunk node identifier.
    pub fn node_id(&self) -> ChunkNodeId {
        self.node_id
    }

    /// Returns a shared handle to the underlying [`DiskChunkStore`].
    pub fn store(&self) -> &Arc<DiskChunkStore> {
        &self.store
    }

    /// Runs an immediate on-demand bit-rot scrub across all stored chunks.
    pub fn scrub_now(&self) -> FsResult<ScrubReport> {
        self.store.scrub_all()
    }

    /// Signals the server accept and connection loops to stop.
    pub fn stop(&self) {
        self.running.store(false, Ordering::Relaxed);
        self.stop_notify.notify_waiters();
    }
}
