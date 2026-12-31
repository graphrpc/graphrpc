//! B3: `axum` with JSON over HTTP/1.1 (kept alive) and over HTTP/2 (single connection).

use std::hint::black_box;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::routing::post;
use axum::{Json, Router};
use bytes::Bytes;
use http::Request;
use http_body_util::{BodyExt, Full};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use hyper_util::service::TowerToHyperService;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

use crate::model::{
  ListUsersRequest, USER_LIST_LEN, User, UserList, UserRequest, make_user, make_user_list,
};
use crate::wire::{CountingStream, WireCounters};

async fn handle_user(Json(req): Json<UserRequest>) -> Json<User> {
  Json(make_user(req.id))
}

async fn handle_list(Json(req): Json<ListUsersRequest>) -> Json<UserList> {
  let count = if req.count == 0 {
    USER_LIST_LEN
  } else {
    req.count as usize
  };
  Json(make_user_list(req.base_id, count))
}

/// Runs the B3 axum server supporting both HTTP/1.1 keep-alive and HTTP/2 cleartext (h2c).
pub async fn serve(listener: TcpListener) {
  let router = Router::new()
    .route("/user", post(handle_user))
    .route("/users", post(handle_list));

  while let Ok((stream, _)) = listener.accept().await {
    let _ = stream.set_nodelay(true);
    let svc = TowerToHyperService::new(router.clone());
    tokio::spawn(async move {
      let io = TokioIo::new(stream);
      let mut builder = AutoBuilder::new(TokioExecutor::new());
      builder.http1().keep_alive(true);
      let _ = builder.serve_connection(io, svc).await;
    });
  }
}

/// Single-connection HTTP/1.1 keep-alive JSON client for B3.
#[derive(Clone)]
pub struct B3H1Client {
  sender: Arc<Mutex<hyper::client::conn::http1::SendRequest<Full<Bytes>>>>,
  wire: Arc<WireCounters>,
}

impl B3H1Client {
  /// Connects over one kept-alive HTTP/1.1 TCP connection.
  pub async fn connect(addr: SocketAddr) -> Self {
    let stream = TcpStream::connect(addr).await.expect("connect b3 h1");
    stream.set_nodelay(true).expect("set nodelay");
    let wire = Arc::new(WireCounters::default());
    let io = TokioIo::new(CountingStream::new(stream, Arc::clone(&wire)));
    let (sender, conn) = hyper::client::conn::http1::handshake(io)
      .await
      .expect("h1 handshake");
    tokio::spawn(async move {
      let _ = conn.await;
    });
    Self {
      sender: Arc::new(Mutex::new(sender)),
      wire,
    }
  }

  /// Returns `(tx_bytes, rx_bytes)` observed on this connection so far.
  pub fn wire_snapshot(&self) -> (u64, u64) {
    self.wire.snapshot()
  }

  /// Calls `POST /user` over the single kept-alive HTTP/1.1 connection.
  pub async fn call_user(&self, id: u64) {
    let body = serde_json::to_vec(&UserRequest { id }).expect("json encode");
    let req = Request::builder()
      .method("POST")
      .uri("/user")
      .header("host", "localhost")
      .header("content-type", "application/json")
      .body(Full::new(Bytes::from(body)))
      .expect("request");
    let resp = {
      let mut guard = self.sender.lock().await;
      guard.ready().await.expect("h1 ready");
      guard.send_request(req).await.expect("h1 send")
    };
    let collected = resp
      .into_body()
      .collect()
      .await
      .expect("h1 body")
      .to_bytes();
    let user: User = serde_json::from_slice(&collected).expect("json decode user");
    black_box(user);
  }

  /// Calls `POST /users` (1,000 users) over the single kept-alive HTTP/1.1 connection.
  pub async fn call_list(&self, base_id: u64) {
    let body = serde_json::to_vec(&ListUsersRequest {
      base_id,
      count: USER_LIST_LEN as u32,
    })
    .expect("json encode");
    let req = Request::builder()
      .method("POST")
      .uri("/users")
      .header("host", "localhost")
      .header("content-type", "application/json")
      .body(Full::new(Bytes::from(body)))
      .expect("request");
    let resp = {
      let mut guard = self.sender.lock().await;
      guard.ready().await.expect("h1 ready");
      guard.send_request(req).await.expect("h1 send")
    };
    let collected = resp
      .into_body()
      .collect()
      .await
      .expect("h1 body")
      .to_bytes();
    let list: UserList = serde_json::from_slice(&collected).expect("json decode list");
    black_box(list);
  }
}

/// Single-connection HTTP/2 (h2c) JSON client for B3.
#[derive(Clone)]
pub struct B3H2Client {
  sender: hyper::client::conn::http2::SendRequest<Full<Bytes>>,
  wire: Arc<WireCounters>,
}

impl B3H2Client {
  /// Connects over one HTTP/2 (h2c) TCP connection.
  pub async fn connect(addr: SocketAddr) -> Self {
    let stream = TcpStream::connect(addr).await.expect("connect b3 h2");
    stream.set_nodelay(true).expect("set nodelay");
    let wire = Arc::new(WireCounters::default());
    let io = TokioIo::new(CountingStream::new(stream, Arc::clone(&wire)));
    let (sender, conn) = hyper::client::conn::http2::handshake(TokioExecutor::new(), io)
      .await
      .expect("h2 handshake");
    tokio::spawn(async move {
      let _ = conn.await;
    });
    Self { sender, wire }
  }

  /// Returns `(tx_bytes, rx_bytes)` observed on this connection so far.
  pub fn wire_snapshot(&self) -> (u64, u64) {
    self.wire.snapshot()
  }

  /// Calls `POST /user` over the single HTTP/2 connection.
  pub async fn call_user(&self, id: u64) {
    let body = serde_json::to_vec(&UserRequest { id }).expect("json encode");
    let req = Request::builder()
      .method("POST")
      .uri("http://localhost/user")
      .header("content-type", "application/json")
      .body(Full::new(Bytes::from(body)))
      .expect("request");
    let mut sender = self.sender.clone();
    sender.ready().await.expect("h2 ready");
    let resp = sender.send_request(req).await.expect("h2 send");
    let collected = resp
      .into_body()
      .collect()
      .await
      .expect("h2 body")
      .to_bytes();
    let user: User = serde_json::from_slice(&collected).expect("json decode user");
    black_box(user);
  }

  /// Calls `POST /users` (1,000 users) over the single HTTP/2 connection.
  pub async fn call_list(&self, base_id: u64) {
    let body = serde_json::to_vec(&ListUsersRequest {
      base_id,
      count: USER_LIST_LEN as u32,
    })
    .expect("json encode");
    let req = Request::builder()
      .method("POST")
      .uri("http://localhost/users")
      .header("content-type", "application/json")
      .body(Full::new(Bytes::from(body)))
      .expect("request");
    let mut sender = self.sender.clone();
    sender.ready().await.expect("h2 ready");
    let resp = sender.send_request(req).await.expect("h2 send");
    let collected = resp
      .into_body()
      .collect()
      .await
      .expect("h2 body")
      .to_bytes();
    let list: UserList = serde_json::from_slice(&collected).expect("json decode list");
    black_box(list);
  }
}
