#!/usr/bin/env bash
#
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License").
# You may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Verifies that every tracked Rust source file starts with the Apache 2.0
# license header. Exits non-zero and lists offending files if any are missing it.

set -euo pipefail

# The distinctive lines the header must contain, in order, near the top of the file.
readonly EXPECTED_FIRST_LINE="// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved."
readonly EXPECTED_LICENSE_LINE="// Licensed under the Apache License, Version 2.0 (the \"License\")."

missing=()

while IFS= read -r -d '' file; do
  # Read the first 15 lines where the header is expected to live.
  header="$(head -n 15 "$file")"
  if [[ "$header" != *"$EXPECTED_FIRST_LINE"* ]] \
    || [[ "$header" != *"$EXPECTED_LICENSE_LINE"* ]]; then
    missing+=("$file")
  fi
done < <(find . -type f -name '*.rs' -not -path './target/*' -not -path '*/target/*' -print0)

if [[ ${#missing[@]} -gt 0 ]]; then
  echo "The following files are missing the Apache 2.0 license header:" >&2
  for file in "${missing[@]}"; do
    echo "  $file" >&2
  done
  echo "" >&2
  echo "Add the standard header (see any existing .rs file) to each file above." >&2
  exit 1
fi

echo "All Rust source files contain the license header."
