use std::{collections::BTreeMap, hint::black_box, time::Instant};

use serde::{Deserialize, Serialize};
use velorix_core::arrow_state::{to_state, ArrowState};

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct State {
    runtime_kind: String,
    rows: Vec<(i64, u64, f64, Option<String>)>,
    by_time: BTreeMap<i64, String>,
}

fn fixture(n: usize) -> State {
    State {
        runtime_kind: "synthetic".into(),
        rows: (0..n)
            .map(|i| {
                (
                    i as i64,
                    u64::MAX,
                    if i == 0 { -0.0 } else { 1.0000000000000002 },
                    Some(format!("row-{i}")),
                )
            })
            .collect(),
        by_time: [(17, "retained".into())].into(),
    }
}

fn main() {
    let value = fixture(25_000);
    let n = 10;
    let json = serde_json::to_vec(&value).unwrap();
    let state = to_state(&value).unwrap();

    let start = Instant::now();
    for _ in 0..n {
        black_box(serde_json::to_vec(black_box(&value)).unwrap());
    }
    let json_encode = start.elapsed();

    let start = Instant::now();
    for _ in 0..n {
        black_box(to_state(black_box(&value)).unwrap());
    }
    let arrow_encode = start.elapsed();

    let start = Instant::now();
    for _ in 0..n {
        black_box(serde_json::from_slice::<State>(black_box(&json)).unwrap());
    }
    let json_decode = start.elapsed();

    let start = Instant::now();
    for _ in 0..n {
        black_box(state.decode::<State>().unwrap());
    }
    let arrow_decode = start.elapsed();

    let start = Instant::now();
    for _ in 0..n * 100 {
        black_box(state.field::<String>("runtime_kind").unwrap());
    }
    let fields = start.elapsed();

    let compressed_json = zstd::bulk::compress(&json, 3).unwrap();
    let start = Instant::now();
    for _ in 0..n {
        black_box(
            zstd::bulk::compress(&serde_json::to_vec(black_box(&value)).unwrap(), 3).unwrap(),
        );
    }
    let json_zstd_encode = start.elapsed();

    let start = Instant::now();
    for _ in 0..n {
        black_box(
            serde_json::from_slice::<State>(
                &zstd::bulk::decompress(black_box(&compressed_json), json.len()).unwrap(),
            )
            .unwrap(),
        );
    }
    let json_zstd_decode = start.elapsed();

    let start = Instant::now();
    for _ in 0..n {
        black_box(
            ArrowState::from_ipc(black_box(state.as_bytes()), state.len())
                .unwrap()
                .decode::<State>()
                .unwrap(),
        );
    }
    let arrow_cold_decode = start.elapsed();

    let start = Instant::now();
    for _ in 0..n {
        black_box(ArrowState::measure_serializable(black_box(&value), state.len()).unwrap());
    }
    let validation = start.elapsed();

    println!(
        "json_zstd3_bytes={} json_zstd_encode_ms={:.3} json_zstd_decode_ms={:.3} arrow_cold_decode_ms={:.3} candidate_validation_ms={:.3}",
        compressed_json.len(),
        json_zstd_encode.as_secs_f64() * 1000.0 / n as f64,
        json_zstd_decode.as_secs_f64() * 1000.0 / n as f64,
        arrow_cold_decode.as_secs_f64() * 1000.0 / n as f64,
        validation.as_secs_f64() * 1000.0 / n as f64,
    );
    println!(
        "rows=25000 rounds={n} json_bytes={} arrow_zstd_bytes={} expanded_bytes={} json_encode_ms={:.3} arrow_encode_ms={:.3} json_decode_ms={:.3} arrow_decode_ms={:.3} field_us={:.3}",
        json.len(),
        state.as_bytes().len(),
        state.len(),
        json_encode.as_secs_f64() * 1000.0 / n as f64,
        arrow_encode.as_secs_f64() * 1000.0 / n as f64,
        json_decode.as_secs_f64() * 1000.0 / n as f64,
        arrow_decode.as_secs_f64() * 1000.0 / n as f64,
        fields.as_secs_f64() * 1e6 / (n * 100) as f64,
    );
}
