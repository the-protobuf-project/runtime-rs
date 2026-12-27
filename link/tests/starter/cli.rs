//! The command line of the host.

use std::net::UdpSocket;

use crate::starter::cli::{EXIT_PORT, EXIT_USAGE, run};

fn args(a: &[&str]) -> Vec<String> {
    a.iter().map(ToString::to_string).collect()
}

#[tokio::test]
async fn a_wrong_command_line_is_exit_code_2_a_usage_line_and_nothing_on_out() {
    let cases: [&[&str]; 6] = [
        &[],
        &["4000"],
        &["0", "4001"],
        &["4000", "x"],
        &["4000", "4001", "h", "extra"],
        &["70000", "4001"],
    ];
    for a in cases {
        let (mut out, mut errw) = (Vec::new(), Vec::new());
        let rc = run(&args(a), &mut out, &mut errw).await;
        assert!(
            rc == EXIT_USAGE && out.is_empty() && !errw.is_empty(),
            "{a:?}: exit {rc}, out {:?}, usage {:?}",
            String::from_utf8_lossy(&out),
            String::from_utf8_lossy(&errw)
        );
    }
}

#[tokio::test]
async fn a_local_port_that_another_socket_holds_is_exit_code_4() {
    let Ok(taken) = UdpSocket::bind("127.0.0.1:0") else {
        eprintln!("no loopback: not run");
        return;
    };
    let port = taken.local_addr().unwrap().port().to_string();
    let (mut out, mut errw) = (Vec::new(), Vec::new());
    let rc = run(&args(&[&port, "9"]), &mut out, &mut errw).await;
    assert_eq!(rc, EXIT_PORT, "{}", String::from_utf8_lossy(&out));
}
