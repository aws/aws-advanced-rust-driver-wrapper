/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License").
 * You may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package integration.host;

import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(TestEnvironmentProvider.class)
public class TestRunner {

  // A single entry point per JUnit @TestTemplate invocation. The provider
  // (TestEnvironmentProvider) expands the configured cells (engine x deployment x
  // instance-count x features, shaped by the `test-no-*` system properties each
  // Gradle task sets) into one TestEnvironmentRequest per cell, and this method
  // runs against each.
  //
  // There is intentionally NO per-engine / per-deployment / per-suite method: the
  // Rust container runs its whole `cargo test` suite for every cell, and each test
  // self-gates at runtime by reading TEST_ENV_INFO_JSON (engine, deployment,
  // features) — mirroring the Go and JDBC wrappers. Engine/deployment selection is
  // driven entirely by the Gradle tasks' `test-no-*` flags (consumed by the
  // provider), not by the method name. (The AWS JDBC/Go hosts are structured the
  // same way; the .NET host uses per-suite methods only because `dotnet test`
  // selects tests via a `--filter` string built from those names — a model that
  // does not apply to Rust's self-gating `cargo test`.)
  @TestTemplate
  public void runTests(TestEnvironmentRequest testEnvironmentRequest) throws Exception {
    try (final TestEnvironmentConfig env = TestEnvironmentConfig.build(testEnvironmentRequest)) {
      env.runTests();
    }
  }

  @TestTemplate
  public void debugTests(TestEnvironmentRequest testEnvironmentRequest) throws Exception {
    try (final TestEnvironmentConfig env = TestEnvironmentConfig.build(testEnvironmentRequest)) {
      env.debugTests();
    }
  }
}
