use std::collections::BTreeMap;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tonic::transport::server::{Connected, TcpConnectInfo};

#[derive(Default)]
pub(super) struct ConnectionSet {
    next_id: u64,
    closing: bool,
    senders: BTreeMap<u64, oneshot::Sender<()>>,
}

pub(super) struct CloseConnections(Arc<Mutex<ConnectionSet>>);

impl CloseConnections {
    pub(super) fn new(connections: Arc<Mutex<ConnectionSet>>) -> Self {
        Self(connections)
    }
}

impl Drop for CloseConnections {
    fn drop(&mut self) {
        let mut connections = self.0.lock().unwrap();
        connections.closing = true;
        connections.senders.clear();
    }
}

pub(super) struct ConnectionIo {
    stream: Option<TcpStream>,
    info: TcpConnectInfo,
    cancelled: oneshot::Receiver<()>,
    connections: Arc<Mutex<ConnectionSet>>,
    id: u64,
}

impl ConnectionIo {
    pub(super) fn new(stream: TcpStream, connections: Arc<Mutex<ConnectionSet>>) -> Self {
        let info = stream.connect_info();
        let (cancel, cancelled) = oneshot::channel();
        let id = {
            let mut state = connections.lock().unwrap();
            let id = state.next_id;
            state.next_id = id.checked_add(1).expect("connection identity exhausted");
            if !state.closing {
                state.senders.insert(id, cancel);
            }
            id
        };
        Self {
            stream: Some(stream),
            info,
            cancelled,
            connections,
            id,
        }
    }

    fn poll_closed(&mut self, cx: &mut Context<'_>) -> bool {
        if self.stream.is_some() && Pin::new(&mut self.cancelled).poll(cx).is_ready() {
            self.stream.take();
        }
        self.stream.is_none()
    }
}

impl Drop for ConnectionIo {
    fn drop(&mut self) {
        self.connections.lock().unwrap().senders.remove(&self.id);
    }
}

impl Connected for ConnectionIo {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.info.clone()
    }
}

impl AsyncRead for ConnectionIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.poll_closed(cx) {
            return Poll::Ready(Ok(()));
        }
        Pin::new(self.stream.as_mut().unwrap()).poll_read(cx, buf)
    }
}

impl AsyncWrite for ConnectionIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.poll_closed(cx) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        Pin::new(self.stream.as_mut().unwrap()).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        if self.poll_closed(cx) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        Pin::new(self.stream.as_mut().unwrap()).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream
            .as_ref()
            .is_some_and(AsyncWrite::is_write_vectored)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.poll_closed(cx) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        Pin::new(self.stream.as_mut().unwrap()).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.poll_closed(cx) {
            return Poll::Ready(Ok(()));
        }
        Pin::new(self.stream.as_mut().unwrap()).poll_shutdown(cx)
    }
}
