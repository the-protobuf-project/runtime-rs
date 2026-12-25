//! The route table and its resolution rules.

use super::{CaptureError, CodeTable, MethodInfo, Route, split_path};
use std::borrow::Cow;

/// A compiled route table, emitted by `protoc-gen-transcode` already sorted
/// most-specific-first.
///
/// The generator has already rejected any table containing an unresolvable
/// ambiguity, so a linear scan in the emitted order is both correct and
/// complete: the first route that matches is the one that should serve. This is
/// the payoff of deciding precedence at build time — grpc-gateway resolves
/// overlapping patterns by registration order, at request time, silently.
#[derive(Debug, Clone)]
pub struct RouteTable {
    /// The routes, most specific first.
    routes: &'static [Route],

    /// Whether any route declares a custom verb.
    ///
    /// Cached because it decides whether a trailing `:` in a path is worth
    /// treating as a verb at all, and that question is asked on every request.
    has_verb_routes: bool,

    /// The method table, in handler-index order. Empty for a table built with
    /// [`RouteTable::new`], which predates it.
    methods: &'static [MethodInfo],

    /// The HTTP status tables `MethodInfo::status` indexes into (protocol 5.5).
    /// Empty means the defaults of protocol 5.2.
    statuses: &'static [CodeTable],

    /// The close-code tables `MethodInfo::status` indexes into. Empty means the
    /// defaults of protocol 6.4.8.
    close_codes: &'static [CodeTable],

    /// Whether the gRPC status headers are off (protocol 5.2); stored negated so
    /// the default is on.
    no_status_headers: bool,

    /// The path of the WebSocket channels endpoint (protocol 6.5.1); empty when
    /// it is off.
    channels: &'static str,
}

/// What one path matched.
#[derive(Debug)]
pub struct RouteMatch<'a> {
    /// The winning route.
    pub route: &'static Route,

    /// The raw, still-encoded path segments the route matched.
    ///
    /// Kept undecoded so [`RouteMatch::captures`] can apply the `%2F` rule from
    /// protocol §1.2 per segment.
    pub segments: Vec<&'a str>,

    /// The AIP-136 custom verb, or `""`.
    pub verb: &'a str,
}

impl<'a> RouteMatch<'a> {
    /// Decodes every capture, as `(protojson name, value)` pairs.
    ///
    /// # Errors
    ///
    /// Returns the first [`CaptureError`] rather than a partial list: a
    /// malformed path is a `400`, and there is nothing useful left to bind.
    pub fn captures(&self) -> Result<Vec<(&'static str, Cow<'a, str>)>, CaptureError> {
        self.route
            .captures
            .iter()
            .map(|c| Ok((c.json, self.route.capture(c, &self.segments)?)))
            .collect()
    }
}

/// The outcome of resolving a request against the table.
///
/// The three variants map to the three routing failures in protocol §1.5
/// Keeping them distinct is the point: collapsing `MethodNotAllowed` into a
/// generic error is how grpc-gateway turns a `405` into a `501`.
#[derive(Debug)]
pub enum Resolution<'a> {
    /// A route matched.
    Matched(RouteMatch<'a>),

    /// The path matched, but not for this HTTP method.
    MethodNotAllowed {
        /// The methods bound to this path, for the mandatory `Allow` header.
        allow: Vec<&'static str>,
    },

    /// No route matched the path at all.
    NotFound,
}

impl RouteTable {
    /// Builds a table over a generated route slice.
    pub fn new(routes: &'static [Route]) -> Self {
        Self::with_methods(routes, &[])
    }

    /// Builds a table over a generated route slice and its method table.
    ///
    /// This is the form a gateway needs: a matched route names a handler index,
    /// and the method table is what turns that index into a service, a method
    /// name and an AIP pattern.
    pub fn with_methods(routes: &'static [Route], methods: &'static [MethodInfo]) -> Self {
        Self {
            routes,
            has_verb_routes: routes.iter().any(|r| !r.verb.is_empty()),
            methods,
            statuses: &[],
            close_codes: &[],
            no_status_headers: false,
            channels: "",
        }
    }

    /// Names the path of the WebSocket channels endpoint (protocol 6.5.1). The
    /// generator has already checked that no binding matches it, and writes it
    /// into the generated file, so the runtime never reads the YAML.
    #[must_use]
    pub fn with_channels(mut self, path: &'static str) -> Self {
        self.channels = path;
        self
    }

    /// The path of the channels endpoint, compared exactly; empty means off.
    pub fn channels(&self) -> &'static str {
        self.channels
    }

    /// Sets the HTTP status tables and whether the gRPC status headers are on
    /// (protocol 5.2, 5.5).
    ///
    /// Zero-value rule: a table without status tables means the defaults of
    /// protocol 5.2, and the status headers are on.
    #[must_use]
    pub fn with_statuses(mut self, statuses: &'static [CodeTable], headers: bool) -> Self {
        self.statuses = statuses;
        self.no_status_headers = !headers;
        self
    }

    /// Sets the WebSocket close-code tables (protocol 6.4.8). Without them the
    /// defaults apply.
    #[must_use]
    pub fn with_close_codes(mut self, close_codes: &'static [CodeTable]) -> Self {
        self.close_codes = close_codes;
        self
    }

    /// The status tables, entry 0 first; empty means the defaults.
    pub fn statuses(&self) -> &'static [CodeTable] {
        self.statuses
    }

    /// The close-code tables, entry 0 first; empty means the defaults.
    pub fn close_codes(&self) -> &'static [CodeTable] {
        self.close_codes
    }

    /// Whether the gRPC status headers are on (protocol 5.2).
    pub fn status_headers(&self) -> bool {
        !self.no_status_headers
    }

    /// Resolves an HTTP method and path against the table.
    ///
    /// A `:` is legal inside a resource id, so a peeled verb is a guess: the
    /// verb-bearing routes are tried first, and if none claims it the path is
    /// retried with the colon as data. A suffix no registered route asked for
    /// is never stripped.
    pub fn resolve<'a>(&self, method: &str, path: &'a str) -> Resolution<'a> {
        if self.has_verb_routes {
            let (segments, verb) = split_path(path, true);
            if !verb.is_empty() {
                match self.scan(method, segments, verb) {
                    Resolution::NotFound => {}
                    resolved => return resolved,
                }
            }
        }
        let (segments, _) = split_path(path, false);
        self.scan(method, segments, "")
    }

    /// Scans the table once, collecting the methods bound to a matching path so
    /// a `405` can name them.
    fn scan<'a>(&self, method: &str, segments: Vec<&'a str>, verb: &'a str) -> Resolution<'a> {
        let mut allow: Vec<&'static str> = Vec::new();

        for route in self.routes {
            if !route.matches(&segments, verb) {
                continue;
            }
            if route.method == method {
                return Resolution::Matched(RouteMatch {
                    route,
                    segments,
                    verb,
                });
            }
            if !allow.contains(&route.method) {
                allow.push(route.method);
            }
        }

        if allow.is_empty() {
            Resolution::NotFound
        } else {
            Resolution::MethodNotAllowed { allow }
        }
    }

    /// Resolves an upgrade request: the path against the bindings of streaming
    /// methods only, the HTTP method ignored (protocol 6.4.2).
    ///
    /// An upgrade request is a `GET`, but the binding of a streaming method may
    /// name another HTTP method, and the request cannot carry the right one. The
    /// generator refuses two streaming bindings that overlap by path, so the
    /// first match is the only one. `None` means no streaming binding matches
    /// and the request is routed as an ordinary `GET`.
    pub fn resolve_streaming<'a>(&self, path: &'a str) -> Option<RouteMatch<'a>> {
        if self.has_verb_routes {
            let (segments, verb) = split_path(path, true);
            if !verb.is_empty()
                && let Some(found) = self.scan_streaming(segments, verb)
            {
                return Some(found);
            }
        }
        let (segments, _) = split_path(path, false);
        self.scan_streaming(segments, "")
    }

    /// The first route that matches the path and serves a streaming method.
    fn scan_streaming<'a>(&self, segments: Vec<&'a str>, verb: &'a str) -> Option<RouteMatch<'a>> {
        let route = self.routes.iter().find(|route| {
            route.matches(&segments, verb)
                && self
                    .methods
                    .get(route.handler)
                    .is_some_and(|m| m.server_stream || m.client_stream)
        })?;
        Some(RouteMatch {
            route,
            segments,
            verb,
        })
    }

    /// The routes in the table, in scan order.
    pub fn routes(&self) -> &'static [Route] {
        self.routes
    }

    /// The method table, in handler-index order.
    pub fn methods(&self) -> &'static [MethodInfo] {
        self.methods
    }

    /// The method a handler index names.
    ///
    /// `None` means the route table and the method table disagree, which is a
    /// generator bug rather than anything a caller did — so it is reported
    /// rather than panicked on.
    pub fn method(&self, handler: usize) -> Option<&'static MethodInfo> {
        self.methods.get(handler)
    }
}
