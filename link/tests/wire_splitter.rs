//! The stream splitter of spec section 4.4.

mod common;

use link::wire::{DropReason, Splitter, append_frame};

type Seen = Vec<Result<Vec<u8>, DropReason>>;

fn run(s: &mut Splitter, stream: &[u8]) -> Seen {
    let mut seen = Vec::new();
    s.feed(stream, |r| seen.push(r.map(<[u8]>::to_vec)));
    seen
}

fn frame(content: &[u8]) -> Vec<u8> {
    let mut v = Vec::new();
    append_frame(&mut v, content, false);
    v
}

#[test]
fn one_frame_and_the_lead() {
    let mut s = Splitter::new(244, true);
    let mut stream = vec![0];
    stream.extend(frame(&[1, 2, 0, 3]));
    assert_eq!(
        run(&mut s, &stream),
        [Err(DropReason::EmptyFrame), Ok(vec![1, 2, 0, 3])]
    );
}

#[test]
fn the_frame_01_and_the_empty_frame_are_empty() {
    let mut s = Splitter::new(20, false);
    assert_eq!(
        run(&mut s, &[0x01, 0, 0]),
        [Err(DropReason::EmptyFrame), Err(DropReason::EmptyFrame)]
    );
}

#[test]
fn a_bad_cobs_frame_drops_and_the_next_one_is_read() {
    let mut s = Splitter::new(20, false);
    let mut stream = vec![0x05, 0x11, 0];
    stream.extend(frame(&[7]));
    assert_eq!(run(&mut s, &stream), [Err(DropReason::Cobs), Ok(vec![7])]);
}

#[test]
fn fmax_is_the_limit() {
    let mut s = Splitter::new(20, false);
    assert_eq!(s.max_frame(), 21);
    assert_eq!(run(&mut s, &frame(&[5; 20])), [Ok(vec![5; 20])]);
    assert_eq!(
        run(&mut s, &frame(&[5; 21])),
        [Err(DropReason::FrameTooLong)]
    );
    // the trailer counts when the CRC is on
    let mut s = Splitter::new(20, true);
    assert_eq!(s.max_frame(), 25);
    assert_eq!(run(&mut s, &frame(&[5; 24])), [Ok(vec![5; 24])]);
}

#[test]
fn garbage_after_overflow_is_discarded_up_to_the_next_delimiter() {
    let mut s = Splitter::new(20, false);
    let mut stream = vec![0x55; 300];
    stream.push(0);
    stream.extend(frame(&[9, 9]));
    assert_eq!(
        run(&mut s, &stream),
        [Err(DropReason::FrameTooLong), Ok(vec![9, 9])]
    );
}

#[test]
fn any_split_of_the_input_gives_the_same_frames() {
    let mut rng = common::Rng(7);
    let mut stream = vec![0];
    for i in 0..40 {
        let n = rng.below(30);
        stream.extend(frame(&rng.bytes(n, 3)));
        if i % 7 == 0 {
            stream.extend([0x07, 0x01]); // garbage, ended by the next delimiter
        }
    }
    let whole = run(&mut Splitter::new(244, true), &stream);
    for _ in 0..50 {
        let mut s = Splitter::new(244, true);
        let (mut seen, mut rest) = (Vec::new(), &stream[..]);
        while !rest.is_empty() {
            let n = 1 + rng.below(rest.len().min(17));
            seen.extend(run(&mut s, &rest[..n]));
            rest = &rest[n..];
        }
        assert_eq!(seen, whole);
    }
}

#[test]
fn reset_forgets_a_partial_frame() {
    let mut s = Splitter::new(20, false);
    assert!(run(&mut s, &[0x05, 0x11]).is_empty());
    s.reset();
    assert_eq!(run(&mut s, &frame(&[1])), [Ok(vec![1])]);
}
