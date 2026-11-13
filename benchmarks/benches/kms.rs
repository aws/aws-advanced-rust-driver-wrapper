// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License").
// You may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#![forbid(unsafe_code)]

//! Client-side column encryption with local random keys, no KMS calls.

mod support;

use std::hint::black_box;

use aws_advanced_rust_driver_wrapper_core::{EncryptionAlgorithm, TypeMarker, decrypt, encrypt};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};

const ALGORITHM: EncryptionAlgorithm = EncryptionAlgorithm::Aes256Gcm;
const SIZES: [(&str, usize); 2] = [("16B", 16), ("1KiB", 1024)];

/// Fresh random data and HMAC keys per run; the timing does not depend on them.
fn keys() -> ([u8; 32], [u8; 32]) {
    (rand::random(), rand::random())
}

/// `encrypt` of one column value.
fn encrypt_value(c: &mut Criterion) {
    let (data_key, hmac_key) = keys();
    let mut group = c.benchmark_group("kms/encrypt");
    for (id, len) in SIZES {
        let plaintext = vec![b'a'; len];
        group.throughput(Throughput::Bytes(len as u64));
        group.bench_with_input(BenchmarkId::from_parameter(id), &plaintext, |b, p| {
            b.iter(|| {
                encrypt(
                    black_box(p),
                    1,
                    TypeMarker::String,
                    &data_key,
                    &hmac_key,
                    ALGORITHM,
                )
                .unwrap()
            })
        });
    }
    group.finish();
}

/// `decrypt` of one column value, including HMAC verification.
fn decrypt_value(c: &mut Criterion) {
    let (data_key, hmac_key) = keys();
    let mut group = c.benchmark_group("kms/decrypt");
    for (id, len) in SIZES {
        let payload = encrypt(
            &vec![b'a'; len],
            1,
            TypeMarker::String,
            &data_key,
            &hmac_key,
            ALGORITHM,
        )
        .unwrap();
        group.throughput(Throughput::Bytes(len as u64));
        group.bench_with_input(BenchmarkId::from_parameter(id), &payload, |b, p| {
            b.iter(|| decrypt(black_box(p), &data_key, &hmac_key, ALGORITHM).unwrap())
        });
    }
    group.finish();
}

criterion_group! {
    name = benches;
    config = support::criterion();
    targets = encrypt_value, decrypt_value
}
criterion_main!(benches);
