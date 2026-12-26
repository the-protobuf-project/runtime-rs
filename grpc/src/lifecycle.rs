//! Starting, stopping and restarting a [`HybridServer`].

use axum::Router;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::banner::{self, Summary};
use crate::error::{Error, Result};
use crate::http::{Surface, health_router};
use crate::hybrid::HybridServer;
use crate::rest::RestSurface;
use crate::types::GatewayTarget;

impl HybridServer {
    /// Starts every configured component and returns once they are accepting.
    ///
    /// The order is Go's: options are validated and the certificate loaded, then the gRPC
    /// server comes up (registering the agent protocols on the way, since A2A's gRPC binding
    /// must be registered before tonic takes the routes), then HTTP/3, then the HTTP/1.1
    /// gateway, and the banner last — so nothing it lists is still coming up.
    ///
    /// Unlike Go's `Start`, this does not wait for a signal; [`HybridServer::serve`] does.
    ///
    /// # Errors
    ///
    /// Invalid options, an unreadable certificate, an address already in use, or an agent
    /// protocol that refused to start.
    pub async fn start(&mut self) -> Result<()> {
        self.load_certificate()?;
        crate::validate::validate_options(&mut self.opts, self.cert.is_some(), self.grpc_listener)?;
        self.validate_cors()?;
        self.validate_grpc_listener()?;
        tracing::debug!(
            grpc = %self.opts.grpc.addr(),
            http = self.opts.enable_http,
            mcp = self.opts.enable_mcp,
            a2a = self.opts.enable_a2a,
            "start: options valid"
        );

        if let Err(err) = self.start_components().await {
            // Whatever came up before the failure is stopped, so its ports are free and a
            // later start can retry. The original error is the one worth reporting.
            if let Err(stop) = self.stop().await {
                tracing::warn!(error = %stop, "start: cleanup after a failed start did not finish");
            }
            return Err(err);
        }

        banner::print_to(self.banner, &self.bound_options(), &self.summary());
        Ok(())
    }

    /// Refuses what cannot work with no gRPC listener, rather than letting it dial a port
    /// nothing answers on.
    fn validate_grpc_listener(&self) -> Result<()> {
        if self.grpc_listener {
            // A dialling gateway is handed `host:port` to dial; a socket path is not one a
            // generated client can take, so the registration is refused rather than broken.
            if self.http_handler.is_none()
                && !self.http_gateways.is_empty()
                && self.opts.grpc.local().is_some()
            {
                return Err(Error::Gateway(
                    format!(
                        "with_http_gateways dials gRPC over TCP, and gRPC listens on {}; \
                         use with_gateway, which calls the services in-process",
                        self.opts.grpc.addr()
                    )
                    .into(),
                ));
            }
            return Ok(());
        }
        if self.http_handler.is_none() && !self.http_gateways.is_empty() {
            return Err(Error::GrpcListenerRequired("with_http_gateways"));
        }
        if self.opts.enable_a2a
            && self
                .opts
                .a2a
                .transports
                .contains(&crate::options::A2aTransport::Grpc)
        {
            return Err(Error::GrpcListenerRequired("A2A's gRPC transport"));
        }
        Ok(())
    }

    /// The options with every port 0 replaced by the port it became, for the banner.
    fn bound_options(&self) -> crate::options::Options {
        let mut opts = self.opts.clone();
        let state = self.state.lock().expect("grpc: server state poisoned");
        if let Some(bound) = state.grpc_listen.as_ref().and_then(|addr| addr.tcp()) {
            opts.grpc.port = bound.port();
        }
        if let Some(bound) = state.http_addr {
            opts.http.port = bound.port();
        }
        if let Some(runtime) = &state.agent_runtime {
            let host = |host: &str| match host {
                "" => agents::DEFAULT_HOST.to_string(),
                named => named.to_string(),
            };
            let port = |host: String, port: u16| {
                runtime
                    .bound_addr(&format!("{host}:{port}"))
                    .and_then(|bound| bound.rsplit_once(':')?.1.parse().ok())
            };
            if let Some(bound) = port(host(&opts.mcp.host), opts.mcp.port) {
                opts.mcp.port = bound;
            }
            if let Some(bound) = port(host(&opts.a2a.host), opts.a2a.port) {
                opts.a2a.port = bound;
            }
        }
        opts
    }

    /// The components [`HybridServer::start`] brings up, in order.
    async fn start_components(&mut self) -> Result<()> {
        self.start_grpc_server().await?;

        let router = self.apply_cors(self.http_router()?)?;
        if self.opts.experimental_http3 {
            self.start_http3(router.clone()).await?;
        }
        if self.opts.enable_http {
            self.start_http(router).await?;
        } else {
            tracing::debug!("start: HTTP/1.1 gateway disabled");
        }
        Ok(())
    }

    /// Starts, waits for `SIGINT` or `SIGTERM`, then stops. Go's `Start`, for a process that
    /// does nothing else.
    ///
    /// # Errors
    ///
    /// Whatever [`HybridServer::start`] or [`HybridServer::stop`] reports.
    pub async fn serve(mut self) -> Result<()> {
        self.start().await?;
        shutdown_signal().await;
        self.stop().await
    }

    /// Stops every component, bounded by the shutdown timeout.
    ///
    /// Three phases, as in Go. The gRPC listener stops accepting first, so no new RPC
    /// arrives over TCP. HTTP/1.1, HTTP/3 and the agent protocols then drain in parallel —
    /// and their in-flight calls still reach the services, because the REST gateways call
    /// through the loopback rather than the listener. The gRPC server's in-flight calls
    /// drain last. Anything still running when the timeout expires is cut off.
    ///
    /// Safe to call on a server that never started, and safe to call twice.
    ///
    /// # Errors
    ///
    /// The timeout expiring, or an agent protocol failing to drain.
    pub async fn stop(&self) -> Result<()> {
        tracing::info!("Shutting down servers...");
        let (grpc_abort, grpc, grpc_task, http, http3, tasks, gateways) = {
            let mut state = self.state.lock().expect("grpc: server state poisoned");
            state.loopback = None;
            state.grpc_listen = None;
            state.http_addr = None;
            (
                state.grpc_abort.take(),
                state.grpc.take(),
                state.grpc_task.take(),
                state.http.take(),
                state.http3.take(),
                std::mem::take(&mut state.tasks),
                std::mem::take(&mut state.gateways),
            )
        };

        // Kept apart from the join handles the drain consumes, so a drain that times out
        // can still stop the tasks rather than leave them running detached.
        let aborts: Vec<_> = tasks
            .iter()
            .chain(grpc_task.iter())
            .map(JoinHandle::abort_handle)
            .collect();

        let drain = async {
            if let Some(grpc) = &grpc {
                grpc.cancel();
            }
            for token in [&http, &http3].into_iter().flatten() {
                token.cancel();
            }
            let (_, _, agents) = tokio::join!(
                join_all(tasks),
                futures_util::future::join_all(gateways.iter().map(|gateway| gateway.shutdown())),
                self.stop_agents()
            );
            if let Some(task) = grpc_task {
                let _ = task.await;
            }
            agents
        };

        match tokio::time::timeout(self.shutdown_timeout, drain).await {
            Ok(result) => result,
            Err(_) => {
                for task in aborts {
                    task.abort();
                }
                // tonic runs each connection as a task of its own, which aborting the server
                // task does not reach; this cuts them.
                if let Some(abort) = grpc_abort {
                    abort.cancel();
                }
                Err(Error::ShutdownTimeout(self.shutdown_timeout))
            }
        }
    }

    /// Stops the server. Go's `Close`, which also flushes telemetry; the telemetry here is
    /// `tracing`, whose subscriber the application owns, so this is [`HybridServer::stop`].
    ///
    /// # Errors
    ///
    /// Whatever [`HybridServer::stop`] reports.
    pub async fn close(&self) -> Result<()> {
        self.stop().await
    }

    /// Stops every component and starts them again, replaying every registration onto
    /// fresh listeners and a fresh route registry.
    ///
    /// # Errors
    ///
    /// Whatever [`HybridServer::stop`] or [`HybridServer::start`] reports.
    pub async fn restart(&mut self) -> Result<()> {
        tracing::info!("Restarting servers...");
        self.stop().await?;
        self.start().await
    }

    /// The router HTTP/1.1 and HTTP/3 both serve: the REST routes, with Connect calls sent
    /// to the bridge under [`HybridServer::with_connect`].
    fn http_router(&self) -> Result<Router> {
        let router = self.rest_router()?;
        if !self.connect {
            return Ok(router);
        }
        let loopback = self.running_loopback()?;
        let mut descriptors = self.descriptor_sets.clone();
        descriptors.push(tonic_health::pb::FILE_DESCRIPTOR_SET);
        descriptors.push(tonic_reflection::pb::v1::FILE_DESCRIPTOR_SET);
        let pool = crate::intercept::descriptor_pool(&descriptors);
        Ok(crate::connect::ConnectBridge::new(loopback, pool).route(router))
    }

    /// The loopback of the running gRPC server.
    fn running_loopback(&self) -> Result<crate::loopback::Loopback> {
        self.state
            .lock()
            .expect("grpc: server state poisoned")
            .loopback
            .clone()
            .ok_or_else(|| Error::Gateway("the gRPC server is not running".into()))
    }

    /// `/health` always; then either the caller's own handler, or every REST gateway over
    /// the loopback plus every dialling gateway registration.
    fn rest_router(&self) -> Result<Router> {
        // The bound port, so a gateway dials where gRPC is rather than port 0.
        let grpc_port = self
            .grpc_addr()
            .map_or(self.opts.grpc.port, |bound| bound.port());
        if let Some(handler) = &self.http_handler {
            return Ok(Surface::from_router(handler.clone())
                .mount(health_router())
                .into_router());
        }

        let mut router = health_router();
        let target = GatewayTarget {
            endpoint: crate::options::Endpoint::new(self.opts.grpc.host.clone(), grpc_port).addr(),
            tls: self.cert.is_some(),
            rest_snake_case: self.rest_snake_case,
        };
        for register in &self.http_gateways {
            router = register(router, &target).map_err(Error::Gateway)?;
        }

        if !self.gateways.is_empty() {
            let loopback = self.running_loopback()?;
            let gateways: Vec<_> = self
                .gateways
                .iter()
                .map(|build| build(loopback.clone()))
                .collect();
            self.state
                .lock()
                .expect("grpc: server state poisoned")
                .gateways
                .clone_from(&gateways);
            router = router.fallback_service(RestSurface::new(gateways));
        }
        Ok(router)
    }

    /// Starts the HTTP/1.1 gateway.
    async fn start_http(&self, mut router: Router) -> Result<()> {
        if self.opts.experimental_http3 {
            // Advertised on every HTTP/1.1 response so a client that speaks HTTP/3 upgrades.
            let alt_svc = format!("h3=\":{}\"; ma=86400", self.http3_port()?);
            if let Ok(value) = http::HeaderValue::from_str(&alt_svc) {
                router = router.layer(tower_http::set_header::SetResponseHeaderLayer::overriding(
                    http::header::ALT_SVC,
                    value,
                ));
            }
        }

        let token = CancellationToken::new();
        let (handle, bound) = crate::http::h1::serve_bound(
            router,
            &self.opts.http.addr(),
            self.cert.as_ref(),
            token.clone(),
        )
        .await?;
        let mut state = self.state.lock().expect("grpc: server state poisoned");
        state.http = Some(token);
        state.http_addr = Some(bound);
        state.tasks.push(handle);
        Ok(())
    }

    /// Starts HTTP/3 one port past the gateway, on every interface — Go's `":port+1"`.
    #[cfg(feature = "http3")]
    async fn start_http3(&self, router: Router) -> Result<()> {
        let cert = self.cert.as_ref().ok_or(Error::Http3NeedsTls)?;
        let addr = format!("0.0.0.0:{}", self.http3_port()?);
        let token = CancellationToken::new();
        let handle = crate::http::h3::serve(router, &addr, cert, token.clone()).await?;
        let mut state = self.state.lock().expect("grpc: server state poisoned");
        state.http3 = Some(token);
        state.tasks.push(handle);
        Ok(())
    }

    /// Without the `http3` feature there is nothing to start; saying so beats ignoring the
    /// option.
    #[cfg(not(feature = "http3"))]
    async fn start_http3(&self, _router: Router) -> Result<()> {
        tracing::warn!("experimental_http3 is set but this build has no `http3` feature");
        Ok(())
    }

    fn http3_port(&self) -> Result<u16> {
        self.opts
            .http
            .port
            .checked_add(1)
            .ok_or(Error::InvalidPort { component: "http3" })
    }

    /// What the banner reports, from what actually came up.
    fn summary(&self) -> Summary {
        Summary {
            services: self.grpc_service_names(),
            tls: self.cert.is_some(),
            health: self.opts.enable_health,
            reflection: self.opts.environment.exposes_reflection()
                && !self.descriptor_sets.is_empty(),
            otlp_endpoint: String::new(),
            rest_routes: self.gateways.len() + self.http_gateways.len(),
            agents: self.agent_endpoints(),
            no_grpc_listener: !self.grpc_listener,
        }
    }
}

/// Awaits every task, ignoring how each ended: a task that panicked has already logged, and
/// there is nothing left to stop.
async fn join_all(tasks: Vec<JoinHandle<()>>) {
    for task in tasks {
        let _ = task.await;
    }
}

/// Resolves on `SIGINT`, or `SIGTERM` where there is one.
async fn shutdown_signal() {
    let interrupt = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = interrupt => {}
        () = terminate => {}
    }
}
