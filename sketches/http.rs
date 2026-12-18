//! Exploratory downstream HTTP binding. One shared, serial HTTP/1.1
//! connection between two loopback sockets. No pooling, redirects or retry.
use super::{Mount, Routes};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Method, Request, Response, StatusCode, Uri,
    body::{Bytes, Incoming},
    client::conn::http1::{self, SendRequest},
    header::{CONTENT_TYPE, HOST},
    server::conn::http1 as server,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use sketch::{Binding, Call, Error, Form, Properties, Read, Result};
use std::{convert::Infallible, sync::Arc};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Mutex,
    task::JoinHandle,
};

type Body = Full<Bytes>;
type Driver = JoinHandle<hyper::Result<()>>;

pub struct Client {
    authority: String,
    sender: Mutex<SendRequest<Body>>,
}

pub struct Server {
    authority: String,
    routes: Arc<Routes<dyn Properties>>,
}

pub async fn pair() -> (Client, Server, [Driver; 2]) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let socket = TcpStream::connect(addr).await.unwrap();
    let (peer, _) = listener.accept().await.unwrap();
    let (sender, connection) = http1::handshake(TokioIo::new(socket)).await.unwrap();

    let routes = Arc::new(Routes::new());
    let table = Arc::clone(&routes);
    let serve = tokio::spawn(async move {
        let router = service_fn(move |req| {
            let table = Arc::clone(&table);
            async move {
                let response = match dispatch(&table, req).await {
                    Ok(Some(value)) => Response::builder()
                        .header(CONTENT_TYPE, "application/json")
                        .body(Full::new(Bytes::from(value.to_string())))
                        .unwrap(),
                    Ok(None) => empty(StatusCode::NO_CONTENT),
                    Err(Error::Gone) => empty(StatusCode::NOT_FOUND),
                    Err(Error::Unsupported) => empty(StatusCode::METHOD_NOT_ALLOWED),
                    Err(_) => empty(StatusCode::BAD_REQUEST),
                };
                Ok::<_, Infallible>(response)
            }
        });
        server::Builder::new()
            .serve_connection(TokioIo::new(peer), router)
            .await
    });

    (
        Client {
            authority: addr.to_string(),
            sender: Mutex::new(sender),
        },
        Server {
            authority: addr.to_string(),
            routes,
        },
        [tokio::spawn(connection), serve],
    )
}

fn empty(code: StatusCode) -> Response<Body> {
    Response::builder()
        .status(code)
        .body(Full::default())
        .unwrap()
}

async fn body(stream: Incoming) -> Result<Bytes> {
    Limited::new(stream, 1024)
        .collect()
        .await
        .map(|b| b.to_bytes())
        .map_err(|_| Error::Payload)
}

impl Server {
    pub fn mount<'a>(
        &'a self,
        name: &str,
        td: &mut Value,
        app: Arc<dyn Properties>,
    ) -> Result<Mount<'a, dyn Properties>> {
        let url = format!("http://{}/{name}", self.authority);
        for (key, property) in td["properties"].as_object_mut().ok_or(Error::Description)? {
            super::add_form(property, json!({"href":format!("{url}/{key}")}));
        }
        super::add_form(td, json!({"href":url, "op":"readallproperties"}));
        self.routes.insert(name, app)
    }
}

async fn dispatch(
    routes: &Routes<dyn Properties>,
    request: Request<Incoming>,
) -> Result<Option<Value>> {
    let (head, stream) = request.into_parts();
    let mut path = head.uri.path().trim_start_matches('/').split('/');
    let app = routes.lookup(path.next().ok_or(Error::Gone)?)?;
    match (head.method, path.next(), path.next()) {
        (Method::GET, None, _) => app.read(Read::All).map(Some),
        (Method::GET, Some(p), None) => app.read(Read::Property(p)).map(Some),
        (Method::PUT | Method::POST, Some(p), None) => {
            let input = serde_json::from_slice(&body(stream).await?).map_err(|_| Error::Input)?;
            app.write(p, input)?;
            Ok(None)
        }
        _ => Err(Error::Unsupported),
    }
}

impl Binding for Client {
    fn reader<'a>(&'a self, f: Form<'a>) -> Result<Option<Call<'a, (), Value>>> {
        let Some((method, uri)) = self.target(f)? else {
            return Ok(None);
        };
        Ok(Some(Box::new(move |()| {
            let reply = self.exchange(method.clone(), uri.clone(), Bytes::new());
            Box::pin(async move {
                let bytes = reply.await?;
                serde_json::from_slice(&bytes).map_err(|_| Error::Payload)
            })
        })))
    }

    fn writer<'a>(&'a self, f: Form<'a>) -> Result<Option<Call<'a, Value, ()>>> {
        let Some((method, uri)) = self.target(f)? else {
            return Ok(None);
        };
        Ok(Some(Box::new(move |value| {
            let reply = self.exchange(method.clone(), uri.clone(), Bytes::from(value.to_string()));
            Box::pin(async move { reply.await.map(|_| ()) })
        })))
    }
}

impl Client {
    fn target(&self, form: Form<'_>) -> Result<Option<(Method, Uri)>> {
        if !super::plain_json(form) {
            return Ok(None);
        }
        let uri: Uri = form.href.parse().map_err(|_| Error::Description)?;
        if uri.authority().map(|a| a.as_str()) != Some(self.authority.as_str()) {
            return Err(Error::Security);
        }
        let default = match form.op {
            "readproperty" | "readallproperties" => "GET",
            "writeproperty" => "PUT",
            _ => return Ok(None),
        };
        let method = match form.raw.get("htv:methodName") {
            Some(v) => v.as_str().ok_or(Error::Description)?,
            None => default,
        };
        if method != default && !(default == "PUT" && method == "POST") {
            return Ok(None);
        }
        Ok(Some((method.parse().map_err(|_| Error::Description)?, uri)))
    }

    async fn exchange(&self, method: Method, uri: Uri, bytes: Bytes) -> Result<Bytes> {
        let mut request = Request::builder()
            .method(method)
            .uri(uri.path_and_query().ok_or(Error::Description)?.as_str())
            .header(HOST, &self.authority);
        if !bytes.is_empty() {
            request = request.header(CONTENT_TYPE, "application/json");
        }
        let request = request
            .body(Full::new(bytes))
            .map_err(|_| Error::Description)?;
        let mut sender = self.sender.lock().await;
        sender.ready().await.map_err(|_| Error::Gone)?;
        let reply = sender
            .send_request(request)
            .await
            .map_err(|_| Error::LostReply)?;
        let status = reply.status();
        let bytes = body(reply.into_body()).await?;
        match status {
            StatusCode::OK | StatusCode::NO_CONTENT => Ok(bytes),
            StatusCode::NOT_FOUND => Err(Error::Gone),
            _ => Err(Error::Rejected),
        }
    }
}
