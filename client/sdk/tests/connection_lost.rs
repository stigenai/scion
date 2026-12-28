//! A call on the land path that loses its connection is sent again: the server ends each connection
//! at its lifetime, and a call that races with the close gets CANCELLED, INTERNAL or UNKNOWN.
//! A proxy in front of a real server gives those errors on demand.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use scion_api::{App, ServerConfig, serve};
use scion_client::{Client, Error};
use scion_proto::v1::ErrorReason;
use scion_store::{MemStore, MetaStore};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::body::Body;
use tonic::codegen::http::Request;
use tonic::transport::{Channel, Server};
use tonic::{Code, Status};
use tonic_types::{ErrorDetails, StatusExt};
use tower::ServiceExt;

/// What the proxy does with the first `times` calls of one method.
struct Fault {
    method: &'static str,
    times: usize,
    status: Status,
    /// The server does the call and the client loses only the answer.
    done: bool,
}

struct Proxy {
    client: Client,
    calls: Arc<Mutex<HashMap<String, usize>>>,
}

impl Proxy {
    fn calls(&self, method: &str) -> usize {
        self.calls.lock().expect("calls").get(method).copied().unwrap_or(0)
    }
}

async fn start(fault: Fault) -> Proxy {
    let store = Arc::new(MemStore::new());
    store.create_repo("mono").await.expect("repo");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let upstream = Channel::from_shared(format!("http://{}", listener.local_addr().expect("addr")))
        .expect("url")
        .connect_lazy();
    let app = App {
        config: Arc::new(ServerConfig::default()),
        meta: store.clone(),
        blobs: store,
    };
    tokio::spawn(serve(listener, app, std::future::pending()));

    let calls: Arc<Mutex<HashMap<String, usize>>> = Arc::default();
    let (seen, fault) = (calls.clone(), Arc::new(fault));
    let proxy = tower::service_fn(move |req: Request<_>| {
        let (seen, fault, upstream) = (seen.clone(), fault.clone(), upstream.clone());
        async move {
            let method = req.uri().path().rsplit('/').next().unwrap_or_default().to_owned();
            let n = {
                let mut seen = seen.lock().expect("calls");
                let n = seen.entry(method.clone()).or_default();
                *n += 1;
                *n
            };
            let fails = method == fault.method && n <= fault.times;
            if fails && !fault.done {
                return Ok::<_, Infallible>(fault.status.clone().into_http());
            }
            let answer = upstream.oneshot(req.map(Body::new)).await.expect("upstream");
            Ok(if fails {
                fault.status.clone().into_http()
            } else {
                answer
            })
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let routes = tonic::service::Routes::default()
        .into_axum_router()
        .fallback_service(proxy);
    tokio::spawn(
        Server::builder()
            .add_routes(routes.into())
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let client = Client::builder()
        .endpoint(format!("http://{addr}"))
        .repo("mono")
        .build()
        .await
        .expect("connect");
    Proxy { client, calls }
}

/// Resolve, create and land one change; returns the version of the ref.
async fn land_change(c: &Client) -> Result<u64, Error> {
    let tip = c.resolve_ref("main").await?.map(|t| t.changeset);
    let cs = c.changeset(tip).put("f.txt", "v1").create().await?;
    Ok(c.land("main", &cs.id).await?.version)
}

const METHODS: [&str; 5] = ["ResolveRef", "HasObjects", "UploadBlobs", "CreateChangeset", "Land"];

#[tokio::test(flavor = "multi_thread")]
async fn each_call_on_the_land_path_survives_a_lost_connection() {
    for method in METHODS {
        for code in [Code::Cancelled, Code::Internal, Code::Unknown] {
            for done in [false, true] {
                let p = start(Fault {
                    method,
                    times: 2,
                    status: Status::new(code, "connection closed"),
                    done,
                })
                .await;
                let case = format!("{method} {code:?} done={done}");
                assert_eq!(land_change(&p.client).await.expect(&case), 1, "{case}");
                assert_eq!(p.calls(method), 3, "{case}");
                let tip = p.client.resolve_ref("main").await.expect("resolve").expect("main");
                assert_eq!(tip.version, 1, "{case}: one land");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn attempts_are_bounded_and_other_errors_are_final() {
    let reason = Status::with_error_details(
        Code::Internal,
        "no",
        ErrorDetails::with_error_info("OBJECT_MISSING", "scion.dev", HashMap::new()),
    );
    for method in METHODS {
        for (status, want) in [
            (Status::cancelled("connection closed"), 3),
            (Status::permission_denied("no"), 1),
            (Status::invalid_argument("no"), 1),
            (Status::aborted("no"), 1),
            (Status::unavailable("no"), if method == "Land" { 3 } else { 1 }),
            (reason.clone(), 1),
        ] {
            let code = status.code();
            let p = start(Fault {
                method,
                times: usize::MAX,
                status,
                done: false,
            })
            .await;
            match land_change(&p.client).await.expect_err("fails") {
                Error::Rpc { code: got, reason, .. } => {
                    assert_eq!(got, code, "{method}");
                    assert!(matches!(reason, None | Some(ErrorReason::ObjectMissing)));
                }
                e => panic!("{method}: {e}"),
            }
            assert_eq!(p.calls(method), want, "{method} {code:?}");
        }
    }
}
