//! Status resolution (protocol 5.2): overrides, success statuses, the guard
//! rails, and the gRPC status headers.

use super::fixtures::{CODECS, Catalog, DOMAIN, GET_ARTIST, METHODS, ROUTES, collect, get, post};
use crate::codec::CodecRegistry;
use crate::error::{Code, Error, Result};
use crate::gateway::{Call, Dispatcher, Gateway, Reply, call_status};
use crate::route::{CODES, CodeTable, MethodInfo, RouteTable};
use http::StatusCode;

/// The 17 defaults of protocol 5.2, by gRPC number.
const HTTP: [u16; CODES] = [
    200, 499, 500, 400, 504, 404, 409, 403, 429, 400, 409, 400, 501, 500, 503, 500, 401,
];

/// A table with some entries replaced.
const fn table(mut out: CodeTable, changes: &[(usize, u16)]) -> CodeTable {
    let mut i = 0;
    while i < changes.len() {
        out[changes[i].0] = changes[i].1;
        i += 1;
    }
    out
}

/// The 17 defaults of protocol 6.4.8.
const CLOSE: CodeTable = [
    1000, 4001, 4002, 4003, 4004, 4005, 4006, 4007, 4008, 4009, 4010, 4011, 4012, 4013, 4014, 4015,
    4016,
];

/// Entry 0 is the global map (`NOT_FOUND` to 410, `INVALID_ARGUMENT` to 422);
/// entry 1 is the one of a method (`NOT_FOUND` to 451, over the global map).
static TABLES: &[CodeTable] = &[
    table(HTTP, &[(5, 410), (3, 422)]),
    table(HTTP, &[(5, 451), (3, 422)]),
];

/// The close codes of the same two entries.
static CLOSES: &[CodeTable] = &[table(CLOSE, &[(14, 4503)]), table(CLOSE, &[(5, 4404)])];

const fn method(base: MethodInfo, success: u16, status: u8) -> MethodInfo {
    MethodInfo {
        success,
        status,
        ..base
    }
}

/// `GetArtist` answers 202 with its own table; `CreateArtist` keeps the global
/// one and a success override of 202 its handler outranks by naming 201.
static OVERRIDDEN: [MethodInfo; 3] = [
    method(METHODS[0], 202, 1),
    method(METHODS[1], 202, 0),
    METHODS[2],
];
static NO_CONTENT: [MethodInfo; 3] = [method(METHODS[0], 204, 0), METHODS[1], METHODS[2]];

fn gateway_with<D: Dispatcher>(
    methods: &'static [MethodInfo],
    tables: &'static [CodeTable],
    headers: bool,
    dispatch: D,
) -> Gateway<D> {
    Gateway::new(
        RouteTable::with_methods(ROUTES, methods).with_statuses(tables, headers),
        CodecRegistry::new(CODECS),
        dispatch,
        DOMAIN,
    )
}

fn plain() -> Gateway<Catalog> {
    gateway_with(&METHODS_STATIC, &[], true, Catalog)
}

static METHODS_STATIC: [MethodInfo; 3] = [METHODS[0], METHODS[1], METHODS[2]];

/// Fails every unary call with the error `make` builds.
struct Fails(fn() -> Error);

impl Dispatcher for Fails {
    async fn dispatch(&self, _call: &Call<'_>) -> Result<Reply> {
        Err(Box::new((self.0)()))
    }
}

fn failing(make: fn() -> Error, tables: &'static [CodeTable]) -> Gateway<Fails> {
    gateway_with(&METHODS_STATIC, tables, true, Fails(make))
}

#[tokio::test]
async fn the_17_defaults_are_the_readme_table() {
    let route = RouteTable::with_methods(ROUTES, &METHODS_STATIC);
    for (number, &http) in HTTP.iter().enumerate().skip(1) {
        let err = Error::new(Code::from_i32(number as i32), "x");
        let status = call_status(&route, &METHODS_STATIC[0], Err(&err));
        assert_eq!(status.http.as_u16(), http, "code {number}");
        assert_eq!(status.close, 4000 + number as u16, "code {number}");
        assert_eq!(status.code as i32, number as i32);
        assert_eq!(status.error.unwrap().to_json()["error"]["code"], http);
    }
    let ok = call_status(&route, &METHODS_STATIC[0], Ok(()));
    assert_eq!((ok.http, ok.close), (StatusCode::OK, 1000));
    assert!(ok.error.is_none());
}

#[tokio::test]
async fn a_global_override_moves_a_service_error() {
    let reply = collect(
        failing(|| Error::new(Code::NotFound, "gone"), TABLES)
            .handle(get("/v1/artists/x"))
            .await,
    )
    .await;

    assert_eq!(reply.status, StatusCode::GONE);
    assert_eq!(reply.json()["error"]["code"], 410);
    assert_eq!(reply.json()["error"]["status"], "NOT_FOUND");
}

#[tokio::test]
async fn a_per_method_override_beats_the_global_one() {
    let gateway = gateway_with(&OVERRIDDEN, TABLES, true, Catalog);
    let reply = collect(gateway.handle(get("/v1/artists/nobody")).await).await;

    assert_eq!(reply.status.as_u16(), 451);
    assert_eq!(reply.json()["error"]["code"], 451);
}

#[tokio::test]
async fn call_status_reads_the_method_table() {
    let route = RouteTable::with_methods(ROUTES, &OVERRIDDEN)
        .with_statuses(TABLES, true)
        .with_close_codes(CLOSES);
    let err = Error::new(Code::NotFound, "x");
    let get = call_status(&route, &OVERRIDDEN[GET_ARTIST], Err(&err));
    assert_eq!((get.http.as_u16(), get.close), (451, 4404));
    let create = call_status(&route, &OVERRIDDEN[1], Err(&err));
    assert_eq!((create.http.as_u16(), create.close), (410, 4005));
    let unavailable = Error::new(Code::Unavailable, "x");
    assert_eq!(
        call_status(&route, &OVERRIDDEN[1], Err(&unavailable)).close,
        4503
    );
}

#[tokio::test]
async fn a_status_set_in_code_beats_both_overrides() {
    let make = || Error::new(Code::NotFound, "x").with_http(StatusCode::IM_A_TEAPOT);
    let reply = collect(failing(make, TABLES).handle(get("/v1/artists/x")).await).await;

    assert_eq!(reply.status, StatusCode::IM_A_TEAPOT);
    assert_eq!(reply.json()["error"]["code"], 418);
}

#[tokio::test]
async fn a_status_set_in_code_equal_to_the_default_still_wins() {
    let make = || Error::new(Code::NotFound, "x").with_http(StatusCode::NOT_FOUND);
    let reply = collect(failing(make, TABLES).handle(get("/v1/artists/x")).await).await;

    assert_eq!(reply.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_status_below_400_set_in_code_is_ignored() {
    let make = || Error::new(Code::NotFound, "x").with_http(StatusCode::OK);
    let overridden = collect(failing(make, TABLES).handle(get("/v1/artists/x")).await).await;
    assert_eq!(overridden.status, StatusCode::GONE);

    let defaulted = collect(failing(make, &[]).handle(get("/v1/artists/x")).await).await;
    assert_eq!(defaulted.status, StatusCode::NOT_FOUND);
    assert_eq!(defaulted.json()["error"]["code"], 404);

    let high = || Error::new(Code::NotFound, "x").with_http(StatusCode::from_u16(999).unwrap());
    let reply = collect(failing(high, &[]).handle(get("/v1/artists/x")).await).await;
    assert_eq!(reply.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn binding_and_validation_failures_follow_the_override() {
    let gateway = gateway_with(&METHODS_STATIC, TABLES, true, Catalog);

    let query = collect(gateway.handle(get("/v1/artists/miles?vew=full")).await).await;
    assert_eq!(query.status.as_u16(), 422);
    assert_eq!(query.reason(), "UNKNOWN_QUERY_PARAMETER");

    let body = collect(
        gateway
            .handle(post("/v1/artists", "application/json", "{"))
            .await,
    )
    .await;
    assert_eq!(body.status.as_u16(), 422);
    assert_eq!(body.reason(), "MALFORMED_BODY");
}

#[tokio::test]
async fn routing_and_named_gateway_failures_are_not_overridden() {
    let gateway = gateway_with(&METHODS_STATIC, TABLES, true, Catalog);

    let missing = collect(gateway.handle(get("/v1/nothing")).await).await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);

    let media = collect(
        gateway
            .handle(post("/v1/artists", "application/xml", "<a/>"))
            .await,
    )
    .await;
    assert_eq!(media.status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
}

#[tokio::test]
async fn the_success_status_is_default_override_or_the_handlers() {
    let default = collect(plain().handle(get("/v1/artists/miles")).await).await;
    assert_eq!(default.status, StatusCode::OK);

    let gateway = gateway_with(&OVERRIDDEN, TABLES, true, Catalog);
    let overridden = collect(gateway.handle(get("/v1/artists/miles")).await).await;
    assert_eq!(overridden.status, StatusCode::ACCEPTED);
    assert_eq!(overridden.json()["displayName"], "Miles Davis");

    // CreateArtist names 201 itself, and that outranks its override of 202.
    let json = r#"{"name":"artists/new","displayName":"New"}"#;
    let created = collect(
        gateway
            .handle(post("/v1/artists", "application/json", json))
            .await,
    )
    .await;
    assert_eq!(created.status, StatusCode::CREATED);
    assert_eq!(created.headers["location"], "/v1/artists/new");
}

#[tokio::test]
async fn a_204_writes_no_body() {
    let gateway = gateway_with(&NO_CONTENT, &[], true, Catalog);
    let reply = collect(gateway.handle(get("/v1/artists/miles")).await).await;

    assert_eq!(reply.status, StatusCode::NO_CONTENT);
    assert!(reply.body.is_empty());
    assert!(!reply.headers.contains_key("content-length"));
}

#[tokio::test]
async fn the_status_headers_are_on_every_non_streaming_response() {
    let gateway = gateway_with(&METHODS_STATIC, TABLES, true, Catalog);
    let seen = |r: &super::fixtures::Collected| {
        (
            r.headers["grpc-status"].to_str().unwrap().to_string(),
            r.headers["grpc-status-name"].to_str().unwrap().to_string(),
        )
    };
    let pair = |n: &str, name: &str| (n.to_string(), name.to_string());

    let ok = collect(gateway.handle(get("/v1/artists/miles")).await).await;
    assert_eq!(seen(&ok), pair("0", "OK"));

    let failed = collect(gateway.handle(get("/v1/artists/nobody")).await).await;
    assert_eq!(seen(&failed), pair("5", "NOT_FOUND"));

    let routing = collect(gateway.handle(get("/v1/nothing")).await).await;
    assert_eq!(seen(&routing), pair("5", "NOT_FOUND"));

    let media = collect(
        gateway
            .handle(post("/v1/artists", "application/xml", "<a/>"))
            .await,
    )
    .await;
    assert_eq!(seen(&media), pair("3", "INVALID_ARGUMENT"));

    // A stream that failed before its first message is a real status.
    let deferred = collect(gateway.handle(get("/v1/artists:watch?failAfter=0")).await).await;
    assert_eq!(deferred.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(seen(&deferred), pair("14", "UNAVAILABLE"));

    // A committed stream carries the trailer instead.
    let stream = collect(gateway.handle(get("/v1/artists:watch")).await).await;
    assert!(!stream.headers.contains_key("grpc-status"));
    assert_eq!(stream.trailers.unwrap()["grpc-status"], "0");
}

#[tokio::test]
async fn the_status_headers_can_be_turned_off() {
    let gateway = gateway_with(&METHODS_STATIC, TABLES, false, Catalog);

    for uri in ["/v1/artists/miles", "/v1/artists/nobody", "/v1/nothing"] {
        let reply = collect(gateway.handle(get(uri)).await).await;
        assert!(!reply.headers.contains_key("grpc-status"), "{uri}");
        assert!(!reply.headers.contains_key("grpc-status-name"), "{uri}");
    }
    // The trailer of a committed stream is required by 6.2 and stays.
    let stream = collect(gateway.handle(get("/v1/artists:watch")).await).await;
    assert_eq!(stream.trailers.unwrap()["grpc-status"], "0");
}
