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

import org.gradle.api.tasks.testing.logging.TestExceptionFormat.*
import org.gradle.api.tasks.testing.logging.TestLogEvent.*

plugins {
    id("java")
}

group = "software.amazon.rust.integration.tests"
version = "1.0-SNAPSHOT"

repositories {
    mavenCentral()
}

dependencies {
    testImplementation("org.checkerframework:checker-qual:4.4.0")
    // The BOM keeps every JUnit artifact on one version; mixing platform and
    // Jupiter versions fails at test discovery.
    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.platform:junit-platform-commons")
    testImplementation("org.junit.platform:junit-platform-engine")
    testImplementation("org.junit.platform:junit-platform-launcher")
    testImplementation("org.junit.platform:junit-platform-suite-engine")
    testImplementation("org.junit.jupiter:junit-jupiter-api")
    testImplementation("org.junit.jupiter:junit-jupiter-params")
    testRuntimeOnly("org.junit.jupiter:junit-jupiter-engine")

    testImplementation("org.apache.commons:commons-dbcp2:2.14.0")
    testImplementation("org.apache.commons:commons-lang3:3.22.0")
    testImplementation("org.postgresql:postgresql:42.7.14")
    testImplementation("com.mysql:mysql-connector-j:26.10.0")
    testImplementation("org.mockito:mockito-inline:5.2.0")
    // The BOM keeps every AWS SDK artifact on one version, so the service clients
    // and the shared SDK core they depend on always match. Add new SDK artifacts
    // without a version.
    testImplementation(platform("software.amazon.awssdk:bom:2.59.10"))
    testImplementation("software.amazon.awssdk:rds")
    testImplementation("software.amazon.awssdk:ec2")
    testImplementation("software.amazon.awssdk:secretsmanager")
    testImplementation("org.apache.poi:poi-ooxml:6.0.0")
    testImplementation("org.slf4j:slf4j-simple:2.0.20")
    testImplementation("com.fasterxml.jackson.core:jackson-databind:2.23.0")
    testImplementation("com.amazonaws:aws-xray-recorder-sdk-core:2.21.2")
    testImplementation("io.opentelemetry:opentelemetry-sdk:1.68.0")
    testImplementation("io.opentelemetry:opentelemetry-sdk-metrics:1.68.0")
    testImplementation("io.opentelemetry:opentelemetry-exporter-otlp:1.68.0")
    // Note: all org.testcontainers dependencies should have the same version
    testImplementation("org.testcontainers:testcontainers:2.0.5")
    testImplementation("org.testcontainers:testcontainers-mysql:2.0.5")
    testImplementation("org.testcontainers:testcontainers-postgresql:2.0.5")
    testImplementation("org.testcontainers:testcontainers-junit-jupiter:2.0.5")
    testImplementation("org.testcontainers:testcontainers-toxiproxy:2.0.5")
}

tasks.test {
    filter.excludeTestsMatching("integration.*")
}

tasks.withType<Test> {
    // Custom Test tasks get no test classes by default on Gradle 9 and are skipped as
    // NO-SOURCE, so point every task at the `test` source set explicitly.
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform()
    outputs.upToDateWhen { false }
    testLogging {
        events(PASSED, FAILED, SKIPPED)
        showStandardStreams = true
        exceptionFormat = FULL
        showExceptions = true
        showCauses = true
        showStackTraces = true
    }

    reports.junitXml.required.set(true)
    reports.html.required.set(false)
}

// ─────────────────────────────────────────────────────────────────────────────
// Every task below runs the SAME JUnit entry point, `TestRunner.runTests`. Tasks
// differ only in the `test-no-*` system properties they set, which shape what the
// TestEnvironmentProvider provisions (engine, deployment, instance count, enabled
// features). The Rust container then runs its whole `cargo test` suite against
// each provisioned cell, and each test self-gates at runtime from
// TEST_ENV_INFO_JSON.
//
// Which wrapper driver a cell exercises is part of that shape: `test-no-<driver>-driver`
// becomes a SKIP_*_DRIVER_TESTS feature, and tests for the other drivers self-skip.
// Tasks therefore name one driver, e.g. test-all-aurora-sqlx-postgres.
// ─────────────────────────────────────────────────────────────────────────────

// ===== Basic connectivity: PostgreSQL =====

tasks.register<Test>("test-all-aurora-tokio-postgres") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-bg", "true")

        // Exactly one driver is enabled per cell; the others are disabled so their tests
        // self-skip from the SKIP_*_DRIVER_TESTS features in TEST_ENV_INFO_JSON.
        systemProperty("test-no-sqlx-postgres-driver", "true")
        systemProperty("test-no-sqlx-mysql-driver", "true")

        // Provision two PG/Aurora cells with Toxiproxy network outages ENABLED (so the
        // proxied connectivity test runs and proxyDatabaseInfo is emitted):
        //   - a single-instance cell (basic connectivity), and
        //   - a 5-instance cell so tests that need multiple readers actually run instead of
        //     self-skipping (e.g. the initial connection strategy plugin's reader routing and
        //     roundRobin distribution, and the cluster failover preflight).
        // Tests needing more than one instance gate on the provisioned count themselves, so
        // they self-skip on the single-instance cell rather than failing there.
        systemProperty("test-no-instances-2", "true")

        // TEMPORARY: these features have no Rust wrapper support / tests yet, so they
        // are disabled to save provisioning time/cost. REMOVE each line below once the
        // corresponding capability lands in the wrapper (and its self-gating tests exist):
        //   test-no-*-telemetry     -> remove when telemetry (traces/metrics) is supported
        //
        // Failover and Secrets Manager are both ENABLED here, and neither costs extra
        // provisioning: FAILOVER_SUPPORTED and SECRETS_MANAGER are request features, not
        // instance counts. The Secrets Manager tests decide for themselves whether to run,
        // on the SECRETS_MANAGER feature arriving in TEST_ENV_INFO_JSON. Enabling failover
        // lets the cluster preflight and the failover suite run here.
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

tasks.register<Test>("test-all-aurora-sqlx-postgres") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-bg", "true")

        systemProperty("test-no-tokio-postgres-driver", "true")
        systemProperty("test-no-sqlx-mysql-driver", "true")

        // Provision two PG/Aurora cells (single-instance + 5-instance) so failover and the
        // reader-to-reader test (which needs 2+ readers) actually run on sqlx-postgres.
        systemProperty("test-no-instances-2", "true")

        // TEMPORARY not-yet-supported features are disabled below — remove each once the
        // corresponding wrapper capability lands (see test-all-aurora-tokio-postgres for details).
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

tasks.register<Test>("test-all-multi-az-cluster-tokio-postgres") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-bg", "true")

        systemProperty("test-no-sqlx-postgres-driver", "true")
        systemProperty("test-no-sqlx-mysql-driver", "true")

        // A multi-az cluster is always provisioned with 3 instances (the deployment's fixed
        // instance count), so no instance-count filter is needed. Toxiproxy network outages,
        // failover, IAM and Secrets Manager stay ENABLED (default), so the same suite that
        // runs on the multi-az instance cells runs here, plus the failover, initial connection
        // and multi-az topology tests that need a cluster.
        // TEMPORARY not-yet-supported features are disabled below; remove each once the
        // corresponding wrapper capability lands (see test-all-aurora-tokio-postgres for details).
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

tasks.register<Test>("test-all-multi-az-cluster-sqlx-postgres") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-bg", "true")

        systemProperty("test-no-tokio-postgres-driver", "true")
        systemProperty("test-no-sqlx-mysql-driver", "true")

        // Same 3-instance multi-az PG cell as test-all-multi-az-cluster-tokio-postgres.
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

tasks.register<Test>("test-all-multi-az-instance-tokio-postgres") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-bg", "true")

        systemProperty("test-no-sqlx-postgres-driver", "true")
        systemProperty("test-no-sqlx-mysql-driver", "true")

        // Basic-connectivity scope (mirrors test-all-aurora-tokio-postgres): Toxiproxy network
        // outages stay ENABLED (default) so the proxied test runs. A single RDS instance
        // is provisioned (this deployment is fixed at 1 instance, with no cluster endpoint).
        // TEMPORARY not-yet-supported features are disabled below — remove each once the
        // corresponding wrapper capability lands (see test-all-aurora-tokio-postgres for details).
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

tasks.register<Test>("test-all-multi-az-instance-sqlx-postgres") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-bg", "true")

        systemProperty("test-no-tokio-postgres-driver", "true")
        systemProperty("test-no-sqlx-mysql-driver", "true")

        // Same single-instance Multi-AZ PG cell as test-all-multi-az-instance-tokio-postgres.
        // TEMPORARY not-yet-supported features are disabled below — remove each once the
        // corresponding wrapper capability lands (see test-all-aurora-tokio-postgres for details).
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

// ===== Basic connectivity: MySQL =====

tasks.register<Test>("test-all-aurora-sqlx-mysql") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-bg", "true")

        systemProperty("test-no-tokio-postgres-driver", "true")
        systemProperty("test-no-sqlx-postgres-driver", "true")

        // Provision two Aurora MySQL cells (single-instance + 5-instance) so failover and the
        // reader-to-reader test (which needs 2+ readers) actually run on sqlx-mysql.
        systemProperty("test-no-instances-2", "true")

        // TEMPORARY not-yet-supported features are disabled below — remove each once the
        // corresponding wrapper capability lands (see test-all-aurora-tokio-postgres for details).
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

tasks.register<Test>("test-all-multi-az-cluster-sqlx-mysql") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-bg", "true")

        systemProperty("test-no-tokio-postgres-driver", "true")
        systemProperty("test-no-sqlx-postgres-driver", "true")

        // 3-instance multi-az MySQL cell (mirrors test-all-multi-az-cluster-tokio-postgres):
        // network outages, failover, IAM and Secrets Manager stay ENABLED (default).
        // TEMPORARY not-yet-supported features are disabled below; remove each once the
        // corresponding wrapper capability lands (see test-all-aurora-tokio-postgres for details).
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

tasks.register<Test>("test-all-multi-az-instance-sqlx-mysql") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-tokio-postgres-driver", "true")
        systemProperty("test-no-sqlx-postgres-driver", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-bg", "true")

        // Basic-connectivity scope (mirrors test-all-multi-az-instance-tokio-postgres): network
        // outages stay ENABLED (default). Single RDS instance.
        // TEMPORARY not-yet-supported features are disabled below — remove each once the
        // corresponding wrapper capability lands (see test-all-aurora-tokio-postgres for details).
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

// ═════════════════════════════════════════════════════════════════════════════
// Performance and other specialized environments. The failover performance test
// (tests/performance.rs) self-gates on PERFORMANCE and runs in the two performance
// cells below; the suites that crash instances skip themselves there. The
// advanced-performance and read-write-splitting tasks are scaffolding: no Rust
// tests target them yet, so only the self-gating connectivity tests run in them.
// ═════════════════════════════════════════════════════════════════════════════

// ===== Performance =====

tasks.register<Test>("test-aurora-mysql-performance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-tokio-postgres-driver", "true")
        systemProperty("test-no-sqlx-postgres-driver", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-bg", "true")
        // No telemetry support yet; see test-all-aurora-tokio-postgres.
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

tasks.register<Test>("test-aurora-pg-performance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-sqlx-mysql-driver", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-bg", "true")
        // No telemetry support yet; see test-all-aurora-tokio-postgres.
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

tasks.register<Test>("test-aurora-mysql-advanced-performance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-tokio-postgres-driver", "true")
        systemProperty("test-no-sqlx-postgres-driver", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("test-aurora-pg-advanced-performance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-sqlx-mysql-driver", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-bg", "true")
    }
}

// ===== Read-write-splitting performance =====

tasks.register<Test>("test-aurora-mysql-rw-splitting-performance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-tokio-postgres-driver", "true")
        systemProperty("test-no-sqlx-postgres-driver", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-3", "true")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("test-aurora-pg-rw-splitting-performance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-sqlx-mysql-driver", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-3", "true")
        systemProperty("test-no-bg", "true")
    }
}

// ===== Blue-green deployment =====

tasks.register<Test>("test-bgd-aurora-tokio-postgres") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")

        systemProperty("test-no-sqlx-postgres-driver", "true")
        systemProperty("test-no-sqlx-mysql-driver", "true")

        // 2-instance Aurora cell: B/G requires a cluster to clone into a green deployment.
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-3", "true")
        systemProperty("test-no-instances-5", "true")

        // TEMPORARY not-yet-supported features are disabled below — remove each once the
        // corresponding wrapper capability lands (see test-all-aurora-tokio-postgres for details).
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

tasks.register<Test>("test-bgd-aurora-sqlx-postgres") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")

        systemProperty("test-no-tokio-postgres-driver", "true")
        systemProperty("test-no-sqlx-mysql-driver", "true")

        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-3", "true")
        systemProperty("test-no-instances-5", "true")

        systemProperty("test-no-iam", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

tasks.register<Test>("test-bgd-aurora-sqlx-mysql") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")

        systemProperty("test-no-tokio-postgres-driver", "true")
        systemProperty("test-no-sqlx-postgres-driver", "true")

        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "false")
        systemProperty("test-no-instances-3", "true")
        systemProperty("test-no-instances-5", "true")

        systemProperty("test-no-iam", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

// The only B/G cell with IAM and Secrets Manager left on, so the only one running the
// blue_green_auth suite and the only switchover that authenticates with IAM. MySQL because
// it adds the cleartext-password auth switch and its own login-error classification on top
// of the shared routing path.
tasks.register<Test>("test-bgd-aurora-sqlx-mysql-auth") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")

        systemProperty("test-no-tokio-postgres-driver", "true")
        systemProperty("test-no-sqlx-postgres-driver", "true")

        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "false")
        systemProperty("test-no-instances-3", "true")
        systemProperty("test-no-instances-5", "true")

        // IAM and Secrets Manager left enabled, unlike the other B/G cells: the IAM
        // database user and the AWS credentials both come with those features.
        systemProperty("test-bg-auth-mode", "iam")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

// Multi-AZ Instance B/G tasks are not wired into CI yet; they are kept runnable on demand.
// Like the Aurora tasks above, each enables exactly one driver: the B/G test requires an
// unambiguous driver and fails fast if a cell enables more than one.

tasks.register<Test>("test-bgd-multi-az-instance-tokio-postgres") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")

        systemProperty("test-no-sqlx-postgres-driver", "true")
        systemProperty("test-no-sqlx-mysql-driver", "true")

        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-3", "true")
        systemProperty("test-no-instances-5", "true")

        systemProperty("test-no-iam", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

tasks.register<Test>("test-bgd-multi-az-instance-sqlx-postgres") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")

        systemProperty("test-no-tokio-postgres-driver", "true")
        systemProperty("test-no-sqlx-mysql-driver", "true")

        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-3", "true")
        systemProperty("test-no-instances-5", "true")

        systemProperty("test-no-iam", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

tasks.register<Test>("test-bgd-multi-az-instance-sqlx-mysql") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")

        systemProperty("test-no-tokio-postgres-driver", "true")
        systemProperty("test-no-sqlx-postgres-driver", "true")

        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-3", "true")
        systemProperty("test-no-instances-5", "true")

        systemProperty("test-no-iam", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

// ===== Aurora Global Database =====
//
// One cell per engine and driver, as above, but only two of the three are scheduled. A global
// database is a cluster in each region it spans, both billing for the whole run, so a cell for
// every driver on every run would roughly triple the cost of the suite.
//
// Each cell must enable exactly one driver: the GDB suites take the first driver the environment
// allows rather than looping over them, so a second enabled driver is provisioned for, paid for,
// and never run. test-gdb-aurora-pg-sqlx therefore exists as its own task and is deliberately
// left out of the scheduled workflow — run it by hand when the global-database code changes.
//
// test-no-instances-* is deliberately not set. AURORA_GLOBAL accepts only the 2-instance cell
// (see TestEnvironmentProvider), so the other counts are already excluded — and disabling
// instances-2 here would leave the task with no cell at all and report success having run
// nothing.
//
// Network outages stay enabled: the GDB tests cut connectivity through Toxiproxy, so without
// proxyDatabaseInfo and its secondary-region counterpart every one of them self-skips.

tasks.register<Test>("test-gdb-aurora-pg") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        // The opt-in. Every other deployment is excluded so this task provisions exactly one
        // global database rather than adding a second region to the ordinary suite.
        systemProperty("test-no-global-database", "false")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-bg", "true")

        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-sqlx-mysql-driver", "true")
        systemProperty("test-no-sqlx-postgres-driver", "true")

        // Same temporary exclusions as the single-region tasks: no Rust support or tests yet.
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

// As test-gdb-aurora-pg, but driving sqlx-postgres instead of tokio-postgres.
tasks.register<Test>("test-gdb-aurora-pg-sqlx") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-global-database", "false")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-bg", "true")

        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-sqlx-mysql-driver", "true")
        systemProperty("test-no-tokio-postgres-driver", "true")

        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

tasks.register<Test>("test-gdb-aurora-mysql") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-global-database", "false")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-bg", "true")

        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-tokio-postgres-driver", "true")
        systemProperty("test-no-sqlx-postgres-driver", "true")

        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}
