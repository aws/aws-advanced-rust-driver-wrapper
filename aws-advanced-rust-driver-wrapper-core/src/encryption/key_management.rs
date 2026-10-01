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

//! Data key management: a bounded in-memory cache of plaintext data keys, retry
//! classification and backoff for KMS calls, and the key manager that ties a KMS
//! client and key storage together.

pub(crate) mod base64;
pub mod data_key_cache;
pub mod key_manager;
pub mod kms_sdk_client;
pub mod retry;

pub use data_key_cache::{CacheStats, DataKeyCache};
pub use key_manager::{
    GeneratedKey, GeneratedKms, KeyManager, KeyMetadata, KeyStorage, KeyStorageError, KmsCallError,
    KmsClient, data_key_cache_key, generate_key_id,
};
pub use kms_sdk_client::SdkKmsClient;
pub use retry::{KmsErrorCode, KmsFailure, backoff, is_retryable};
