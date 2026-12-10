use axum::serve::Listener;
use std::{
    future::Future,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{self, Instant, Sleep},
};

const CONNECTION_LIMIT: usize = 128;
const IDLE_TIMEOUT: Duration = Duration::from_secs(15);

pub struct CappedListener {
    listener: TcpListener,
    permits: Arc<Semaphore>,
}

impl CappedListener {
    pub fn new(listener: TcpListener) -> Self {
        Self {
            listener,
            permits: Arc::new(Semaphore::new(CONNECTION_LIMIT)),
        }
    }
}

impl Listener for CappedListener {
    type Io = TimedStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let permit = self
            .permits
            .clone()
            .acquire_owned()
            .await
            .expect("open semaphore");
        let (stream, address) = Listener::accept(&mut self.listener).await;
        (TimedStream::new(stream, permit, IDLE_TIMEOUT), address)
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

pub struct TimedStream<S> {
    stream: S,
    _permit: OwnedSemaphorePermit,
    deadline: Pin<Box<Sleep>>,
    idle_timeout: Duration,
}

impl<S> TimedStream<S> {
    fn new(stream: S, permit: OwnedSemaphorePermit, idle_timeout: Duration) -> Self {
        Self {
            stream,
            _permit: permit,
            deadline: Box::pin(time::sleep(idle_timeout)),
            idle_timeout,
        }
    }

    fn check_deadline(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if self.deadline.as_mut().poll(cx).is_ready() {
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "HTTP connection idle",
            ))
        } else {
            Ok(())
        }
    }

    fn progress(&mut self) {
        self.deadline
            .as_mut()
            .reset(Instant::now() + self.idle_timeout);
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for TimedStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.check_deadline(cx)?;
        let before = buf.filled().len();
        let result = Pin::new(&mut self.stream).poll_read(cx, buf);
        if matches!(result, Poll::Ready(Ok(()))) && buf.filled().len() > before {
            self.progress();
        }
        result
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for TimedStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.check_deadline(cx)?;
        let result = Pin::new(&mut self.stream).poll_write(cx, buf);
        if matches!(result, Poll::Ready(Ok(n)) if n > 0) {
            self.progress();
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.check_deadline(cx)?;
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.check_deadline(cx)?;
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn accepted_connections_hold_permits_until_dropped() {
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut listener = CappedListener::new(tcp);
        let address = listener.local_addr().unwrap();
        let mut connections = Vec::new();
        for _ in 0..128 {
            let client = TcpStream::connect(address).await.unwrap();
            let (server, _) = listener.accept().await;
            connections.push((client, server));
        }
        let waiting = TcpStream::connect(address).await.unwrap();
        assert!(time::timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err());
        connections.pop();
        let (_, address) = time::timeout(Duration::from_secs(1), listener.accept())
            .await
            .unwrap();
        assert_eq!(address, waiting.local_addr().unwrap());
    }

    #[tokio::test]
    async fn idle_reads_and_writes_time_out() {
        let (io, _peer) = tokio::io::duplex(1);
        let mut stream = timed(io, Duration::from_millis(20));
        let error = stream.read_u8().await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);

        let (io, _peer) = tokio::io::duplex(1);
        let mut stream = timed(io, Duration::from_millis(20));
        let error = stream.write_all(b"ab").await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn read_and_write_progress_extend_the_idle_deadline() {
        let idle = Duration::from_millis(100);
        let (io, mut peer) = tokio::io::duplex(1);
        let mut stream = timed(io, idle);
        // Two gaps exceed the initial deadline, but each individual gap is shorter.
        let peer = async {
            for byte in [1, 2] {
                time::sleep(idle * 3 / 5).await;
                peer.write_u8(byte).await.unwrap();
            }
        };
        let read = async {
            let mut bytes = [0; 2];
            stream.read_exact(&mut bytes).await.unwrap();
            assert_eq!(bytes, [1, 2]);
        };
        tokio::join!(peer, read);

        let (io, mut peer) = tokio::io::duplex(1);
        let mut stream = timed(io, idle);
        let peer = async {
            for byte in [1, 2] {
                time::sleep(idle * 3 / 5).await;
                assert_eq!(peer.read_u8().await.unwrap(), byte);
            }
        };
        let write = async { stream.write_all(&[1, 2, 3]).await.unwrap() };
        tokio::join!(peer, write);
    }

    fn timed<S>(stream: S, idle: Duration) -> TimedStream<S> {
        let permit = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
        TimedStream::new(stream, permit, idle)
    }
}
