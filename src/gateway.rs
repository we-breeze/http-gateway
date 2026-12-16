use std::future::Future;
use std::net::SocketAddr;
use std::time::Duration;

use http::{Request, StatusCode, Uri};
use hyper::body::Incoming;

use crate::admission::{
    ADMISSION_SCOPE_HEADER, ADMISSION_TOKEN_HEADER, AcquireOutcome, AdmissionError,
    AdmissionRegistry,
};
use crate::config::RouteTable;
use crate::proxy::{
    FallbackProxy, GatewayResponse, ProxyConfigError, RecordingFallback, error_response,
};

/// Application service selected by configured route rules.
pub trait MatchedService: Clone + Send + Sync + 'static {
    fn call(
        &self,
        request: Request<Incoming>,
        peer_addr: SocketAddr,
    ) -> impl Future<Output = GatewayResponse> + Send;
}

/// Placeholder service useful while the configured route table is empty.
#[derive(Clone, Copy, Debug, Default)]
pub struct RejectMatched;

impl MatchedService for RejectMatched {
    fn call(
        &self,
        _request: Request<Incoming>,
        _peer_addr: SocketAddr,
    ) -> impl Future<Output = GatewayResponse> + Send {
        std::future::ready(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "matched route has no service implementation",
        ))
    }
}

/// A matched service that streams requests to another HTTP origin.
#[derive(Clone)]
pub struct OriginService {
    proxy: FallbackProxy,
    response_cors: bool,
}

impl OriginService {
    /// Creates a service whose target must be supplied by an admission ticket.
    #[must_use]
    pub fn from_admission() -> Self {
        Self {
            proxy: FallbackProxy::from_admission(),
            response_cors: false,
        }
    }
    /// Creates a service backed by an origin-only HTTP URL.
    ///
    /// # Errors
    /// Returns an error when `origin` is not a supported origin URL.
    pub fn new(origin: &Uri) -> Result<Self, ProxyConfigError> {
        Ok(Self {
            proxy: FallbackProxy::new(origin)?,
            response_cors: false,
        })
    }

    /// Trust explicit response CORS decisions from this controlled internal
    /// origin. Reserved metadata is consumed before public delivery. Ordinary
    /// fallback origins and client request headers never choose this policy.
    #[must_use]
    pub fn with_response_cors(mut self) -> Self {
        self.response_cors = true;
        self
    }
}

impl MatchedService for OriginService {
    async fn call(&self, request: Request<Incoming>, peer_addr: SocketAddr) -> GatewayResponse {
        let mut response = self.proxy.forward_recording(request, peer_addr).await;
        let policy = crate::ResponseCors::take_from_headers(response.headers_mut());
        if self.response_cors {
            response.extensions_mut().insert(policy);
        }
        response
    }
}

/// Dispatches configured routes to one service and all others to an HTTP origin.
#[derive(Clone)]
pub struct Gateway<S> {
    routes: RouteTable,
    matched: S,
    fallback: FallbackProxy,
    fallback_gateway: Option<std::sync::Arc<Gateway<OriginService>>>,
    admission: AdmissionRegistry,
    recording_admission: Option<RecordingAdmission>,
    cors: Option<crate::Cors>,
}

#[derive(Clone)]
struct RecordingAdmission {
    provider: String,
    scope: Option<String>,
    acquire_timeout_ms: u64,
}

impl<S> Gateway<S>
where
    S: MatchedService,
{
    /// Builds a gateway with a validated fallback origin URL.
    ///
    /// # Errors
    /// Returns an error when the fallback is not an origin-only HTTP URL or
    /// routes reference an admission provider (use `with_admission` to register).
    pub fn new(
        routes: RouteTable,
        matched: S,
        fallback_origin: &Uri,
    ) -> Result<Self, GatewayBuildError> {
        Self::with_admission(routes, matched, fallback_origin, AdmissionRegistry::new())
    }

    /// Builds a gateway after validating every configured provider reference.
    /// Unknown providers are construction errors, including with `new`.
    pub fn with_admission(
        routes: RouteTable,
        matched: S,
        fallback_origin: &Uri,
        admission: AdmissionRegistry,
    ) -> Result<Self, GatewayBuildError> {
        for (route, rule) in routes.admissions().iter().enumerate() {
            if let Some(rule) = rule {
                if admission.get(&rule.provider).is_none() {
                    return Err(GatewayBuildError::MissingProvider {
                        route,
                        provider: rule.provider.clone(),
                    });
                }
            }
        }
        Ok(Self {
            routes,
            matched,
            fallback: FallbackProxy::new(fallback_origin)?,
            fallback_gateway: None,
            admission,
            recording_admission: None,
            cors: None,
        })
    }

    /// Applies request-aware recording admission to every non-excluded request,
    /// including paths absent from the route table. Acquired requests enter the
    /// matched service; all other outcomes use the fallback origin. When set,
    /// this policy replaces route-level admission for this gateway instance.
    pub fn with_recording_admission(
        self,
        rule: crate::AdmissionRule,
    ) -> Result<Self, GatewayBuildError> {
        if !rule.is_valid() {
            return Err(GatewayBuildError::InvalidRecordingAdmission);
        }
        self.install_recording_admission(RecordingAdmission {
            provider: rule.provider,
            scope: Some(rule.scope),
            acquire_timeout_ms: rule.acquire_timeout_ms,
        })
    }

    /// Applies the recording provider's global request pool to non-excluded routes.
    /// Forwarded tickets carry a token without a scope header.
    pub fn with_global_recording(
        self,
        provider: impl Into<String>,
        acquire_timeout_ms: u64,
    ) -> Result<Self, GatewayBuildError> {
        let provider = provider.into();
        if provider.trim().is_empty() || acquire_timeout_ms == 0 {
            return Err(GatewayBuildError::InvalidGlobalRecordingAdmission);
        }
        self.install_recording_admission(RecordingAdmission {
            provider,
            scope: None,
            acquire_timeout_ms,
        })
    }

    fn install_recording_admission(
        mut self,
        admission: RecordingAdmission,
    ) -> Result<Self, GatewayBuildError> {
        if self.admission.get(&admission.provider).is_none() {
            return Err(GatewayBuildError::MissingRecordingProvider {
                provider: admission.provider,
            });
        }
        self.recording_admission = Some(admission);
        Ok(self)
    }

    /// Enables application-wide CORS before route selection and admission.
    /// Preflights are answered locally, including for paths absent from the
    /// route table; they do not reach recording admission or either origin.
    /// Ordinary OPTIONS requests keep their normal routing behavior.
    ///
    /// # Errors
    /// Returns an error when the policy contains invalid header or method values.
    pub fn with_cors(mut self, cors: crate::Cors) -> Result<Self, GatewayBuildError> {
        if !cors.validate() {
            return Err(GatewayBuildError::InvalidCorsPolicy);
        }
        self.cors = Some(cors);
        Ok(self)
    }

    #[must_use]
    pub fn routes(&self) -> &RouteTable {
        &self.routes
    }

    /// Apply an independent admission policy only on a selection miss.
    /// A response from the selected service is always final, including a 404.
    #[must_use]
    pub fn with_fallback_gateway(mut self, fallback: Gateway<OriginService>) -> Self {
        self.fallback_gateway = Some(std::sync::Arc::new(fallback));
        self
    }

    pub async fn handle(
        &self,
        mut request: Request<Incoming>,
        peer_addr: SocketAddr,
    ) -> GatewayResponse {
        request.headers_mut().remove(ADMISSION_SCOPE_HEADER);
        request.headers_mut().remove(ADMISSION_TOKEN_HEADER);
        request.extensions_mut().remove::<crate::AdmissionTicket>();
        request
            .headers_mut()
            .remove(brz_http_cors::RESPONSE_CORS_HEADER);
        if let Some(response) = self
            .cors
            .as_ref()
            .and_then(|cors| crate::cors::preflight(cors, &request))
        {
            return response;
        }
        let origin = self
            .cors
            .as_ref()
            .and_then(|_| request.headers().get(http::header::ORIGIN))
            .cloned();
        let selected = self.routes.select(request.method(), request.uri().path());
        let mut matched = selected.is_some();
        let recording = self.recording_admission.as_ref().filter(|_| {
            !self
                .routes
                .is_excluded(request.method(), request.uri().path())
        });
        let rule = recording
            .map(|rule| {
                (
                    rule.provider.as_str(),
                    rule.scope.as_deref(),
                    rule.acquire_timeout_ms,
                )
            })
            .or_else(|| {
                let rule = selected.and_then(|id| self.routes.admissions()[id].as_ref())?;
                Some((
                    rule.provider.as_str(),
                    Some(rule.scope.as_str()),
                    rule.acquire_timeout_ms,
                ))
            });
        if let Some((name, scope, timeout_ms)) = rule {
            let provider = self
                .admission
                .get(name)
                .expect("configured providers were validated at construction");
            let result = tokio::time::timeout(
                Duration::from_millis(timeout_ms),
                match scope {
                    None => provider.try_acquire_global_request(request.uri().path()),
                    Some(scope) if recording.is_some() => {
                        provider.try_acquire_request(scope, request.uri().path())
                    }
                    Some(scope) => provider.try_acquire(scope),
                },
            )
            .await
            .unwrap_or(Err(AdmissionError::Timeout));
            match result {
                Ok(AcquireOutcome::Acquired(ticket))
                    if scope
                        .map_or_else(|| ticket.is_global(), |scope| ticket.scope() == scope) =>
                {
                    matched = true;
                    ticket.attach(&mut request);
                    request
                        .extensions_mut()
                        .insert(RecordingFallback(self.fallback.clone()));
                }
                Ok(
                    AcquireOutcome::Busy
                    | AcquireOutcome::NoRecorder
                    | AcquireOutcome::NotParticipant
                    | AcquireOutcome::NotEligible
                    | AcquireOutcome::QuotaExhausted,
                ) => matched = false,
                outcome => {
                    let error = match outcome {
                        Err(error) => error,
                        _ => AdmissionError::InvalidTicket,
                    };
                    tracing::warn!(provider = %name, ?scope, %error,
                        "request admission failed before dispatch; using fallback");
                    matched = false;
                }
            }
        }
        #[cfg(feature = "fallback-log")]
        let fallback_log = (!matched && self.fallback_gateway.is_none()).then(|| {
            let target = request
                .uri()
                .path_and_query()
                .map_or("/", http::uri::PathAndQuery::as_str)
                .to_owned();
            let request_len = request
                .headers()
                .get(http::header::CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok());
            (
                std::time::Instant::now(),
                request.method().clone(),
                target,
                request_len,
            )
        });
        let mut response = if matched {
            self.matched.call(request, peer_addr).await
        } else if let Some(gateway) = &self.fallback_gateway {
            Box::pin(gateway.handle(request, peer_addr)).await
        } else {
            self.fallback.forward(request, peer_addr).await
        };
        // Never expose internal response controls, including from untrusted
        // fallback origins and when the public boundary has CORS disabled.
        crate::ResponseCors::take_from_headers(response.headers_mut());
        if let Some(cors) = &self.cors {
            cors.apply_response(
                origin.as_ref().map(http::HeaderValue::as_bytes),
                &mut response,
            );
        }
        #[cfg(feature = "fallback-log")]
        if let Some((started, method, target, request_len)) = fallback_log {
            let response_len = response
                .headers()
                .get(http::header::CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok());
            tracing::info!(
                target: "breeze.fallback",
                "{} {} {} {}ms {} {}",
                method,
                target,
                response.status().as_u16(),
                started.elapsed().as_millis(),
                OptionalLength(request_len),
                OptionalLength(response_len),
            );
        }
        response
    }
}

#[derive(Debug, thiserror::Error)]
pub enum GatewayBuildError {
    #[error(
        "global recording admission requires a provider, a header-safe nonempty scope and a positive acquire_timeout_ms"
    )]
    InvalidRecordingAdmission,
    #[error("global recording admission requires a provider and a positive acquire_timeout_ms")]
    InvalidGlobalRecordingAdmission,
    #[error("global recording admission references an unregistered provider: {provider}")]
    MissingRecordingProvider { provider: String },
    #[error("invalid CORS policy")]
    InvalidCorsPolicy,
    #[error(transparent)]
    Proxy(#[from] ProxyConfigError),
    #[error("route {route} references an unregistered admission provider: {provider}")]
    MissingProvider { route: usize, provider: String },
}

#[cfg(feature = "fallback-log")]
struct OptionalLength(Option<u64>);

#[cfg(feature = "fallback-log")]
impl std::fmt::Display for OptionalLength {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Some(length) => length.fmt(formatter),
            None => formatter.write_str("-"),
        }
    }
}
