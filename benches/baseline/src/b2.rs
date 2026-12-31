//! B2: `tonic` with `prost` over one HTTP/2 connection, matching tonic's standard unary and
//! server-streaming path.

use std::future::Future;
use std::hint::black_box;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::uri::PathAndQuery;
use hyper_util::rt::TokioIo;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::body::Body as TonicBody;
use tonic::server::{Grpc as ServerGrpc, NamedService, ServerStreamingService, UnaryService};
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Request, Response, Status};
use tonic_prost::ProstCodec;
use tower_service::Service;

use crate::model::{
  EXPORT_CHUNK_BYTES, EXPORT_CHUNK_COUNT, EXPORT_CONTENTION_CALLS, ExportChunk, ExportRequest,
  ListUsersRequest, USER_LIST_LEN, User, UserList, UserRequest, make_user, make_user_list,
};
use crate::stats::LatencySummary;
use crate::wire::{CountingStream, WireCounters};

const PATH_GET_USER: &str = "/baseline.Baseline/GetUser";
const PATH_LIST_USERS: &str = "/baseline.Baseline/ListUsers";
const PATH_EXPORT: &str = "/baseline.Baseline/Export";

#[derive(Clone)]
struct BaselineServer {
  export_chunk: Bytes,
}

impl BaselineServer {
  fn new() -> Self {
    Self {
      export_chunk: Bytes::from(vec![0x5au8; EXPORT_CHUNK_BYTES]),
    }
  }
}

impl NamedService for BaselineServer {
  const NAME: &'static str = "baseline.Baseline";
}

struct GetUserSvc;

impl UnaryService<UserRequest> for GetUserSvc {
  type Response = User;
  type Future = Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send>>;

  fn call(&mut self, request: Request<UserRequest>) -> Self::Future {
    let id = request.into_inner().id;
    Box::pin(async move { Ok(Response::new(make_user(id))) })
  }
}

struct ListUsersSvc;

impl UnaryService<ListUsersRequest> for ListUsersSvc {
  type Response = UserList;
  type Future = Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send>>;

  fn call(&mut self, request: Request<ListUsersRequest>) -> Self::Future {
    let req = request.into_inner();
    let count = if req.count == 0 {
      USER_LIST_LEN
    } else {
      req.count as usize
    };
    Box::pin(async move { Ok(Response::new(make_user_list(req.base_id, count))) })
  }
}

struct ExportSvc {
  chunk: Bytes,
}

impl ServerStreamingService<ExportRequest> for ExportSvc {
  type Response = ExportChunk;
  type ResponseStream = ReceiverStream<Result<ExportChunk, Status>>;
  type Future =
    Pin<Box<dyn Future<Output = Result<Response<Self::ResponseStream>, Status>> + Send>>;

  fn call(&mut self, request: Request<ExportRequest>) -> Self::Future {
    let chunks = request.into_inner().chunks;
    let chunk = self.chunk.clone();
    Box::pin(async move {
      let (tx, rx) = mpsc::channel(32);
      tokio::spawn(async move {
        for _ in 0..chunks {
          if tx
            .send(Ok(ExportChunk {
              data: chunk.clone(),
            }))
            .await
            .is_err()
          {
            return;
          }
        }
      });
      Ok(Response::new(ReceiverStream::new(rx)))
    })
  }
}

impl Service<http::Request<TonicBody>> for BaselineServer {
  type Response = http::Response<TonicBody>;
  type Error = core::convert::Infallible;
  type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

  fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Poll::Ready(Ok(()))
  }

  fn call(&mut self, req: http::Request<TonicBody>) -> Self::Future {
    let chunk = self.export_chunk.clone();
    match req.uri().path() {
      PATH_GET_USER => Box::pin(async move {
        let codec = ProstCodec::<User, UserRequest>::default();
        let mut grpc = ServerGrpc::new(codec);
        Ok(grpc.unary(GetUserSvc, req).await)
      }),
      PATH_LIST_USERS => Box::pin(async move {
        let codec = ProstCodec::<UserList, ListUsersRequest>::default();
        let mut grpc = ServerGrpc::new(codec);
        Ok(grpc.unary(ListUsersSvc, req).await)
      }),
      PATH_EXPORT => Box::pin(async move {
        let codec = ProstCodec::<ExportChunk, ExportRequest>::default();
        let mut grpc = ServerGrpc::new(codec);
        Ok(grpc.server_streaming(ExportSvc { chunk }, req).await)
      }),
      _ => Box::pin(async move { Ok(Status::unimplemented("unknown method").into_http()) }),
    }
  }
}

/// Runs the B2 tonic server on `listener`.
pub async fn serve(listener: TcpListener) {
  let incoming = TcpListenerStream::new(listener);
  let _ = Server::builder()
    .tcp_nodelay(true)
    .add_service(BaselineServer::new())
    .serve_with_incoming(incoming)
    .await;
}

#[derive(Clone)]
struct CountingConnector {
  addr: SocketAddr,
  wire: Arc<WireCounters>,
}

impl Service<http::Uri> for CountingConnector {
  type Response = TokioIo<CountingStream<TcpStream>>;
  type Error = std::io::Error;
  type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

  fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Poll::Ready(Ok(()))
  }

  fn call(&mut self, _req: http::Uri) -> Self::Future {
    let addr = self.addr;
    let wire = Arc::clone(&self.wire);
    Box::pin(async move {
      let stream = TcpStream::connect(addr).await?;
      stream.set_nodelay(true)?;
      Ok(TokioIo::new(CountingStream::new(stream, wire)))
    })
  }
}

/// Single-connection tonic gRPC client with exact wire-octet counting.
#[derive(Clone)]
pub struct B2Client {
  channel: Channel,
  wire: Arc<WireCounters>,
}

impl B2Client {
  /// Opens one tonic HTTP/2 connection to `addr`.
  pub async fn connect(addr: SocketAddr) -> Self {
    let wire = Arc::new(WireCounters::default());
    let connector = CountingConnector {
      addr,
      wire: Arc::clone(&wire),
    };
    let endpoint = Endpoint::from_shared(format!("http://{addr}"))
      .expect("valid endpoint")
      .tcp_nodelay(true);
    let channel = endpoint
      .connect_with_connector(connector)
      .await
      .expect("connect tonic");
    Self { channel, wire }
  }

  /// Returns `(tx_bytes, rx_bytes)` observed on this connection so far.
  pub fn wire_snapshot(&self) -> (u64, u64) {
    self.wire.snapshot()
  }

  /// Calls `GetUser(id)` once.
  pub async fn call_user(&self, id: u64) {
    let mut grpc = tonic::client::Grpc::new(self.channel.clone());
    grpc.ready().await.expect("tonic ready");
    let codec = ProstCodec::<UserRequest, User>::default();
    let path = PathAndQuery::from_static(PATH_GET_USER);
    let resp = grpc
      .unary(Request::new(UserRequest { id }), path, codec)
      .await
      .expect("tonic GetUser");
    black_box(resp.into_inner());
  }

  /// Calls `ListUsers(base_id, 1000)` once.
  pub async fn call_list(&self, base_id: u64) {
    let mut grpc = tonic::client::Grpc::new(self.channel.clone());
    grpc.ready().await.expect("tonic ready");
    let codec = ProstCodec::<ListUsersRequest, UserList>::default();
    let path = PathAndQuery::from_static(PATH_LIST_USERS);
    let resp = grpc
      .unary(
        Request::new(ListUsersRequest {
          base_id,
          count: USER_LIST_LEN as u32,
        }),
        path,
        codec,
      )
      .await
      .expect("tonic ListUsers");
    black_box(resp.into_inner());
  }

  /// Streams 1 GiB in 16 KiB pieces over the same tonic connection while issuing 1,000 small
  /// `GetUser` calls concurrently.
  pub async fn run_export_contention(&self) -> (LatencySummary, Duration) {
    let mut grpc = tonic::client::Grpc::new(self.channel.clone());
    grpc.ready().await.expect("tonic ready");
    let codec = ProstCodec::<ExportRequest, ExportChunk>::default();
    let path = PathAndQuery::from_static(PATH_EXPORT);
    let export_start = Instant::now();
    let mut stream = grpc
      .server_streaming(
        Request::new(ExportRequest {
          chunks: EXPORT_CHUNK_COUNT,
        }),
        path,
        codec,
      )
      .await
      .expect("tonic Export")
      .into_inner();

    let first = stream
      .message()
      .await
      .expect("first export chunk ok")
      .expect("first export chunk present");
    assert_eq!(first.data.len(), EXPORT_CHUNK_BYTES);

    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<u64>();
    let drain_task = tokio::spawn(async move {
      let mut total = first.data.len() as u64;
      while let Some(chunk) = stream.message().await.expect("export chunk ok") {
        total += chunk.data.len() as u64;
      }
      let _ = done_tx.send(total);
    });

    let mut samples_ns = Vec::with_capacity(EXPORT_CONTENTION_CALLS);
    for i in 0..EXPORT_CONTENTION_CALLS {
      let t0 = Instant::now();
      self.call_user(i as u64).await;
      samples_ns.push(t0.elapsed().as_nanos() as u64);
    }

    let exported = done_rx.await.expect("tonic export finished");
    let _ = drain_task.await;
    assert_eq!(exported, EXPORT_CHUNK_COUNT * EXPORT_CHUNK_BYTES as u64);
    (
      LatencySummary::from_samples(&mut samples_ns),
      export_start.elapsed(),
    )
  }
}
