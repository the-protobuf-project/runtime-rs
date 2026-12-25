//! protocol 6.4.6: a URL-bound field applies to every message.

use super::super::wsfix::hub;
use super::super::wsrig::{connect, upgrade};
use super::artist;
use serde_json::json;

#[tokio::test]
async fn the_capture_is_set_on_each_message_as_on_an_http_body() {
    let mut rig = connect(&hub());
    rig.open(upgrade("/v1/shelves/s9:upload").method("POST"))
        .await;
    rig.message(&artist("", "a")).await;
    rig.message(&artist("", "b")).await;
    rig.end().await;
    let reply = rig.json().await;
    assert_eq!(
        reply["message"],
        json!({"name": "shelves/s9", "displayName": "shelves/s9/a,shelves/s9/b"})
    );
    rig.finish().await;
}
