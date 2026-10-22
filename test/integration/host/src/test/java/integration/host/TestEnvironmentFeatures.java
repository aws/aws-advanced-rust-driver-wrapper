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

public enum TestEnvironmentFeatures {
  IAM,
  SECRETS_MANAGER,
  FAILOVER_SUPPORTED,
  NETWORK_OUTAGES_ENABLED,
  AWS_CREDENTIALS_ENABLED,
  PERFORMANCE,
  SKIP_TOKIO_POSTGRES_DRIVER_TESTS,
  SKIP_SQLX_POSTGRES_DRIVER_TESTS,
  SKIP_SQLX_MYSQL_DRIVER_TESTS,
  TELEMETRY_TRACES_ENABLED,
  TELEMETRY_METRICS_ENABLED,
  BLUE_GREEN_DEPLOYMENT,

  /**
   * The environment is an Aurora global database spanning two regions. Separate from the
   * {@code AURORA_GLOBAL} deployment, which says what was provisioned, while this says the
   * environment can support a cross-region test.
   */
  GLOBAL_DATABASE,
}
