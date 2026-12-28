//! The command line of the host.

use std::net::UdpSocket;

use crate::starter::cli::{Case, EXIT_PORT, EXIT_USAGE, run, split_case};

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

#[test]
fn the_switch_case_is_read_wherever_it_stands_and_only_bounds_or_phases_are_known() {
    let case = |a: &[&str]| split_case(&args(a)).map(|(rest, c)| (rest.len(), c));
    assert_eq!(case(&["4000", "4001"]), Some((2, Case::Phases)));
    assert_eq!(
        case(&["-case", "bounds", "4000", "4001"]),
        Some((2, Case::Bounds))
    );
    assert_eq!(
        case(&["4000", "--case=bounds", "4001", "h"]),
        Some((3, Case::Bounds))
    );
    assert_eq!(
        case(&["-case=phases", "4000", "4001"]),
        Some((2, Case::Phases))
    );
    assert_eq!(case(&["-case", "other", "4000", "4001"]), None);
    assert_eq!(case(&["4000", "4001", "-case"]), None);
}

#[tokio::test]
async fn an_unknown_case_is_exit_code_2_and_a_usage_line_that_names_the_switch() {
    for a in [
        &["-case", "x", "4000", "4001"][..],
        &["4000", "4001", "-case"][..],
    ] {
        let (mut out, mut errw) = (Vec::new(), Vec::new());
        let rc = run(&args(a), &mut out, &mut errw).await;
        let usage = String::from_utf8_lossy(&errw).to_string();
        assert!(
            rc == EXIT_USAGE && out.is_empty() && usage.contains("[-case bounds]"),
            "{a:?}: {rc} {usage}"
        );
    }
}
