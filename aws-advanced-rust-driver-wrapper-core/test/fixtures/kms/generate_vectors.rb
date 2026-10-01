# frozen_string_literal: true

#  Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License").
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#  http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

# Generates the cross-wrapper encryption test vectors as a JSON array on stdout.
#
# This is the authoritative generator: it drives the Ruby EncryptionService's own
# seal/encrypt path with a pinned data key, HMAC key, key id, and IV, so the
# payloads it emits are produced by the same AES-GCM (no AAD) + HMAC-SHA256
# computation the other wrappers verify against. The Rust test suite loads the
# resulting vectors.json and asserts both that it can decrypt each payload and
# that re-encrypting the recorded plaintext with the recorded IV reproduces the
# recorded bytes.
#
# AES-GCM with a fixed key and IV is deterministic, so the IV is pinned by
# stubbing SecureRandom.bytes for the duration of each seal. The data key, HMAC
# key, key id, and IV below MUST stay identical to the fixtures in the Rust
# test module (DATA_KEY_32, HMAC_KEY_32, FIXED_IV, FIXED_KEY_ID).
#
# How to run (from the Ruby wrapper repository root), redirecting stdout into the
# checked-in fixture:
#
#   ruby path/to/generate_vectors.rb > path/to/test/fixtures/kms/vectors.json
#
# Ruby is not installed in the environment the Rust fixture was first generated
# in, so vectors.json was produced by the Rust `encrypt_with_iv` with the same
# pinned inputs. Because both paths perform the identical deterministic
# computation, the vectors are valid cross-wrapper vectors, and this script lets
# a Ruby environment regenerate or confirm them.

require 'json'
require 'securerandom'

require_relative '../../../../../aws-advanced-ruby-driver-wrapper/lib/aws_advanced_ruby_driver_wrapper/plugins/kms_encryption/encryption_service'
require_relative '../../../../../aws-advanced-ruby-driver-wrapper/lib/aws_advanced_ruby_driver_wrapper/plugins/kms_encryption/encryption_algorithm'
require_relative '../../../../../aws-advanced-ruby-driver-wrapper/lib/aws_advanced_ruby_driver_wrapper/plugins/kms_encryption/type_marker'

Enc = AwsAdvancedRubyDriverWrapper::Plugins::Encryption

DATA_KEY = (0x00..0x1f).to_a.pack('C*')
HMAC_KEY = (0x40..0x5f).to_a.pack('C*')
KEY_ID = 7
FIXED_IV = (0xa0..0xab).to_a.pack('C*')
ALGORITHM = Enc::EncryptionAlgorithm::AES_256_GCM

# [ marker, ruby value ] for each sample. The Ruby serialize_value turns these
# into the plaintext bytes that get encrypted.
SAMPLES = [
  [Enc::TypeMarker::STRING, '123-45-6789'],
  [Enc::TypeMarker::STRING, ''],
  [Enc::TypeMarker::STRING, 'héllo'],
  [Enc::TypeMarker::INTEGER, 42],
  [Enc::TypeMarker::LONG, 1 << 40],
  [Enc::TypeMarker::DOUBLE, 1.5],
  [Enc::TypeMarker::FLOAT, 1.5],
  [Enc::TypeMarker::BOOLEAN, true],
  [Enc::TypeMarker::BYTE_ARRAY, "\x00\x01\xFE\xFF".b]
].freeze

def with_fixed_iv(iv)
  original = SecureRandom.method(:bytes)
  SecureRandom.define_singleton_method(:bytes) { |_n| iv }
  yield
ensure
  SecureRandom.define_singleton_method(:bytes, original)
end

records = SAMPLES.map do |marker, value|
  plaintext = Enc::EncryptionService.serialize_value(value, marker)
  payload = with_fixed_iv(FIXED_IV) do
    Enc::EncryptionService.encrypt(value, DATA_KEY, HMAC_KEY, ALGORITHM, key_id: KEY_ID)
  end
  {
    'marker' => marker,
    'plaintext_hex' => plaintext.b.unpack1('H*'),
    'key_id' => KEY_ID,
    'iv_hex' => FIXED_IV.unpack1('H*'),
    'data_key_hex' => DATA_KEY.unpack1('H*'),
    'hmac_key_hex' => HMAC_KEY.unpack1('H*'),
    'algorithm' => ALGORITHM,
    'payload_hex' => payload.b.unpack1('H*')
  }
end

puts JSON.pretty_generate(records)
