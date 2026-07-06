//! Criterion bench stubs (spec: no metric gates in the first release).
//! Covers two representative matcher paths: pure prefix (Http1Fast) and
//! full state machine (Http2HeaderField).

use criterion::{criterion_group, criterion_main, Criterion};
use std::hint::black_box;
use tokio_cmux::{Http1Fast, Http2HeaderField, MatchResult, Matcher};

fn h2_wire() -> Vec<u8> {
    // preface + HEADERS(content-type: application/grpc, END_HEADERS)
    let mut frag = vec![0x00, 12];
    frag.extend_from_slice(b"content-type");
    frag.push(16);
    frag.extend_from_slice(b"application/grpc");
    let mut w = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    let len = frag.len();
    w.extend_from_slice(&[
        (len >> 16) as u8,
        (len >> 8) as u8,
        len as u8,
        0x1,
        0x4,
        0,
        0,
        0,
        1,
    ]);
    w.extend_from_slice(&frag);
    w
}

fn bench_http1fast(c: &mut Criterion) {
    let req = b"GET /index.html HTTP/1.1\r\nhost: example.com\r\n\r\n";
    c.bench_function("http1fast_advance", |b| {
        b.iter(|| {
            let mut m = Http1Fast::new();
            assert_eq!(m.advance(black_box(req), false), MatchResult::Matched);
        })
    });
}

fn bench_http2_header_field(c: &mut Criterion) {
    let wire = h2_wire();
    c.bench_function("http2_header_field_advance", |b| {
        b.iter(|| {
            let mut m = Http2HeaderField::new("content-type", "application/grpc");
            assert_eq!(m.advance(black_box(&wire), false), MatchResult::Matched);
        })
    });
}

criterion_group!(benches, bench_http1fast, bench_http2_header_field);
criterion_main!(benches);
