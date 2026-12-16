#![cfg(feature = "http-gateway")]
use brz_http_gateway::RouteTable;
use brz_http_server::{Handler, NoAuthenticator, Request, Response, Router, StatusCode};
use http::Method;
use std::sync::Arc;

struct Native;
impl Handler for Native {
    fn route_priority(&self, path: &str, method: &str) -> Option<usize> {
        (method == "GET" && path == "/items").then_some(0)
    }
    async fn call(&self, _: Request<'_>, _: &NoAuthenticator) -> Response {
        Response::empty(StatusCode::NOT_FOUND)
    }
}

#[test]
fn registered_routes_include_only_the_registered_method_and_exact_mount() {
    let router = Arc::new(Router::new(Native));
    let routes = RouteTable::from_router(router.clone(), vec!["/socket.io".into()]);
    assert!(routes.matches(&Method::GET, "/items"));
    assert!(!routes.matches(&Method::POST, "/items"));
    assert!(!routes.matches(&Method::GET, "/unknown"));
    assert!(routes.matches(&Method::POST, "/socket.io"));
    assert!(routes.matches(&Method::GET, "/socket.io/"));
    assert!(!routes.matches(&Method::GET, "/socket.io/child"));
    assert!(!routes.matches(&Method::GET, "/socket.io-other"));
    assert!(RouteTable::all().matches(&Method::DELETE, "/unknown"));
    assert_eq!(Arc::strong_count(&router), 2);
}
