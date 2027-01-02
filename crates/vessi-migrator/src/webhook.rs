use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use rustls::ServerConfig;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;
use tracing::{info, warn};
use vessi_core::{ADOPT_MACHINE_ANNOTATION, RUNTIME_NAME};

use crate::error::MigratorError;
use crate::planner::{
    PodOwner, extract_controller_replicaset, merge_adoption_annotations_and_affinity,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdoptionTicket {
    pub migration_key: String,
    pub namespace: String,
    pub replicaset_uid: String,
    pub image: String,
    pub machine_id: String,
    pub token: String,
    pub expected_epoch: u64,
    pub dest_node: String,
    pub migrated_from: String,
    pub claimed: bool,
    pub claimed_by_pod: Option<String>,
}

#[derive(Clone, Default)]
pub struct AdoptionRegistry {
    tickets: Arc<Mutex<BTreeMap<String, AdoptionTicket>>>,
}

impl AdoptionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts or refreshes a ticket idempotently, preserving `claimed` if the same
    /// machine was already claimed by a replacement Pod.
    pub fn upsert_ticket(&self, mut ticket: AdoptionTicket) {
        let mut map = self.tickets.lock().expect("ticket mutex");
        if let Some(prev) = map.get(&ticket.migration_key)
            && prev.machine_id == ticket.machine_id
            && prev.claimed
        {
            ticket.claimed = true;
            ticket.claimed_by_pod = prev.claimed_by_pod.clone();
        }
        map.insert(ticket.migration_key.clone(), ticket);
    }

    pub fn remove_ticket(&self, migration_key: &str) {
        self.tickets
            .lock()
            .expect("ticket mutex")
            .remove(migration_key);
    }

    pub fn clear_unclaimed(&self) {
        self.tickets
            .lock()
            .expect("ticket mutex")
            .retain(|_, t| t.claimed);
    }

    pub fn get_ticket(&self, migration_key: &str) -> Option<AdoptionTicket> {
        self.tickets
            .lock()
            .expect("ticket mutex")
            .get(migration_key)
            .cloned()
    }

    /// Pure synchronous handler for Kubernetes `admission.k8s.io/v1` `AdmissionReview`.
    /// Atomically claims at most one matching `AdoptionTicket` so concurrent ReplicaSet
    /// scale-up Pods cold-boot normally.
    pub fn mutate_admission_review(&self, review: Value) -> Value {
        let uid = review
            .pointer("/request/uid")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let op = review
            .pointer("/request/operation")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if op != "CREATE" {
            return allow_review(&uid);
        }

        let Some(pod) = review.pointer("/request/object") else {
            return allow_review(&uid);
        };
        if pod
            .pointer("/spec/runtimeClassName")
            .and_then(Value::as_str)
            != Some(RUNTIME_NAME)
        {
            return allow_review(&uid);
        }
        if pod
            .pointer(&format!(
                "/metadata/annotations/{}",
                ADOPT_MACHINE_ANNOTATION.replace('/', "~1")
            ))
            .is_some()
        {
            return allow_review(&uid);
        }

        let namespace = review
            .pointer("/request/namespace")
            .and_then(Value::as_str)
            .or_else(|| pod.pointer("/metadata/namespace").and_then(Value::as_str))
            .unwrap_or("default");

        let Some(meta) = pod.get("metadata") else {
            return allow_review(&uid);
        };
        let Ok(PodOwner::ReplicaSet { uid: rs_uid, .. }) = extract_controller_replicaset(meta)
        else {
            return allow_review(&uid);
        };

        let Some(image) = pod
            .pointer("/spec/containers/0/image")
            .and_then(Value::as_str)
        else {
            return allow_review(&uid);
        };

        let claimed_ticket = {
            let mut map = self.tickets.lock().expect("ticket mutex");
            let found_key = map.iter().find_map(|(k, t)| {
                (!t.claimed
                    && t.namespace == namespace
                    && t.replicaset_uid == rs_uid
                    && t.image == image)
                    .then(|| k.clone())
            });
            if let Some(key) = found_key {
                let t = map.get_mut(&key).expect("ticket present");
                t.claimed = true;
                t.claimed_by_pod = meta
                    .get("name")
                    .or_else(|| meta.get("generateName"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
                Some(t.clone())
            } else {
                None
            }
        };

        let Some(ticket) = claimed_ticket else {
            return allow_review(&uid);
        };

        info!(
            migration = %ticket.migration_key,
            namespace = %namespace,
            replicaset_uid = %rs_uid,
            machine_id = %ticket.machine_id,
            dest_node = %ticket.dest_node,
            epoch = ticket.expected_epoch,
            "mutating ReplicaSet replacement Pod for live-migration adoption"
        );

        let (annotations, affinity) = merge_adoption_annotations_and_affinity(
            meta.get("annotations").and_then(Value::as_object),
            pod.pointer("/spec/affinity"),
            &ticket.dest_node,
            &ticket.machine_id,
            &ticket.token,
            ticket.expected_epoch,
            &ticket.migrated_from,
        );

        let patch = json!([
            { "op": "add", "path": "/metadata/annotations", "value": annotations },
            { "op": "add", "path": "/spec/affinity", "value": affinity }
        ]);
        let patch_b64 = BASE64.encode(patch.to_string().as_bytes());

        json!({
            "apiVersion": "admission.k8s.io/v1",
            "kind": "AdmissionReview",
            "response": {
                "uid": uid,
                "allowed": true,
                "patchType": "JSONPatch",
                "patch": patch_b64,
            }
        })
    }
}

fn allow_review(uid: &str) -> Value {
    json!({
        "apiVersion": "admission.k8s.io/v1",
        "kind": "AdmissionReview",
        "response": {
            "uid": uid,
            "allowed": true,
        }
    })
}

fn load_tls_acceptor(cert_path: &Path, key_path: &Path) -> Result<TlsAcceptor, MigratorError> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert_path)
        .map_err(|e| MigratorError::Other(format!("failed opening webhook cert: {e}")))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| MigratorError::Other(format!("failed parsing webhook cert PEM: {e}")))?;
    let key: PrivateKeyDer<'static> = PrivateKeyDer::from_pem_file(key_path)
        .map_err(|e| MigratorError::Other(format!("failed parsing webhook key PEM: {e}")))?;

    // rustls 0.23.49 deprecates the ring provider in favor of aws-lc-rs (PQ),
    // but this workspace uses tonic's `tls-ring` feature to avoid CMake/AWS-LC builds.
    #[allow(deprecated)]
    let cfg =
        ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|e| MigratorError::Other(format!("invalid TLS protocol versions: {e}")))?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|e| MigratorError::Other(format!("invalid webhook TLS config: {e}")))?;
    Ok(TlsAcceptor::from(Arc::new(cfg)))
}

async fn handle_http(
    req: Request<Incoming>,
    registry: AdoptionRegistry,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    match (req.method(), req.uri().path()) {
        (&Method::GET, "/healthz") => Ok(Response::builder()
            .status(StatusCode::OK)
            .body(Full::new(Bytes::from_static(b"ok\n")))
            .expect("response")),
        (&Method::POST, "/mutate-pods") => {
            let body = match req.into_body().collect().await {
                Ok(b) => b.to_bytes(),
                Err(err) => {
                    warn!(error = %err, "failed reading webhook request body");
                    return Ok(Response::builder()
                        .status(StatusCode::BAD_REQUEST)
                        .body(Full::new(Bytes::from("bad body")))
                        .expect("response"));
                }
            };
            let review: Value = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(err) => {
                    warn!(error = %err, "invalid AdmissionReview JSON");
                    return Ok(Response::builder()
                        .status(StatusCode::BAD_REQUEST)
                        .body(Full::new(Bytes::from("invalid json")))
                        .expect("response"));
                }
            };
            let resp = registry.mutate_admission_review(review);
            let out = serde_json::to_vec(&resp).unwrap_or_default();
            Ok(Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/json")
                .body(Full::new(Bytes::from(out)))
                .expect("response"))
        }
        _ => Ok(Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Full::new(Bytes::from_static(b"not found\n")))
            .expect("response")),
    }
}

pub async fn serve_https_webhook(
    listen: SocketAddr,
    cert_path: &Path,
    key_path: &Path,
    registry: AdoptionRegistry,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), MigratorError> {
    let acceptor = load_tls_acceptor(cert_path, key_path)?;
    let listener = TcpListener::bind(listen)
        .await
        .map_err(|e| MigratorError::Other(format!("failed binding webhook {listen}: {e}")))?;
    info!(addr = %listen, "mutating admission webhook listening");

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                info!("webhook server shutting down");
                break;
            }
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(v) => v,
                    Err(err) => {
                        warn!(error = %err, "webhook accept error");
                        continue;
                    }
                };
                let acceptor = acceptor.clone();
                let reg = registry.clone();
                tokio::spawn(async move {
                    let tls_stream = match acceptor.accept(stream).await {
                        Ok(s) => s,
                        Err(err) => {
                            warn!(peer = %peer, error = %err, "webhook TLS handshake failed");
                            return;
                        }
                    };
                    let io = TokioIo::new(tls_stream);
                    let svc = service_fn(move |req| handle_http(req, reg.clone()));
                    if let Err(err) = http1::Builder::new().serve_connection(io, svc).await {
                        warn!(peer = %peer, error = %err, "webhook HTTP connection error");
                    }
                });
            }
        }
    }
    Ok(())
}
