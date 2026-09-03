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
    testImplementation("org.checkerframework:checker-qual:3.26.0")
    testImplementation("org.junit.platform:junit-platform-commons:1.9.0")
    testImplementation("org.junit.platform:junit-platform-engine:1.9.0")
    testImplementation("org.junit.platform:junit-platform-launcher:1.9.0")
    testImplementation("org.junit.platform:junit-platform-suite-engine:1.9.0")
    testImplementation("org.junit.jupiter:junit-jupiter-api:5.9.1")
    testImplementation("org.junit.jupiter:junit-jupiter-params:5.9.1")
    testRuntimeOnly("org.junit.jupiter:junit-jupiter-engine")

    testImplementation("org.apache.commons:commons-dbcp2:2.9.0")
    testImplementation("org.apache.commons:commons-lang3:3.18.0")
    testImplementation("org.postgresql:postgresql:42.5.0")
    testImplementation("mysql:mysql-connector-java:8.0.30")
    testImplementation("org.mockito:mockito-inline:4.8.0")
    testImplementation("software.amazon.awssdk:rds:2.31.64")
    testImplementation("software.amazon.awssdk:ec2:2.31.64")
    testImplementation("software.amazon.awssdk:secretsmanager:2.31.64")
    testImplementation("org.apache.poi:poi-ooxml:5.2.2")
    testImplementation("org.slf4j:slf4j-simple:2.0.3")
    testImplementation("com.fasterxml.jackson.core:jackson-databind:2.14.2")
    testImplementation("com.amazonaws:aws-xray-recorder-sdk-core:2.14.0")
    testImplementation("io.opentelemetry:opentelemetry-sdk:1.29.0")
    testImplementation("io.opentelemetry:opentelemetry-sdk-metrics:1.29.0")
    testImplementation("io.opentelemetry:opentelemetry-exporter-otlp:1.29.0")
    // Note: all org.testcontainers dependencies should have the same version
    testImplementation("org.testcontainers:testcontainers:2.0.3")
    testImplementation("org.testcontainers:testcontainers-mysql:2.0.3")
    testImplementation("org.testcontainers:testcontainers-postgresql:2.0.3")
    testImplementation("org.testcontainers:testcontainers-junit-jupiter:2.0.3")
    testImplementation("org.testcontainers:testcontainers-toxiproxy:2.0.3")
}

tasks.test {
    filter.excludeTestsMatching("integration.*")
}

tasks.withType<Test> {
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
// TEST_ENV_INFO_JSON. This mirrors the AWS JDBC / Go host runners.
//
// Which wrapper driver a cell exercises is part of that shape: `test-no-<driver>-driver`
// becomes a SKIP_*_DRIVER_TESTS feature, and tests for the other drivers self-skip.
// Tasks therefore name one driver, e.g. test-all-aurora-sqlx-postgres.
//
// (This host was forked from the .NET wrapper, which used per-engine/per-deployment
// TestRunner methods to build a `dotnet test --filter` string. That model does not
// apply to Rust's self-gating `cargo test`, so those methods were collapsed into a
// single `runTests` and the tasks repointed here.)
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

        // Basic-connectivity scope: run a single-instance PG/Aurora cell with Toxiproxy
        // network outages ENABLED (so the proxied connectivity test runs and
        // proxyDatabaseInfo is emitted). Restricting to a single instance count (excluding
        // the 2- and 5-instance cells) keeps exactly one cell, which also avoids the
        // pre-created next-cell cluster that can be orphaned on failure. AWS_CREDENTIALS_ENABLED
        // stays on for Aurora regardless, so creds still reach the container.
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-5", "true")

        // TEMPORARY: these features have no Rust wrapper support / tests yet, so they
        // are disabled to save provisioning time/cost. REMOVE each line below once the
        // corresponding capability lands in the wrapper (and its self-gating tests exist):
        //   test-no-secrets-manager -> remove when Secrets Manager auth is supported
        //   test-no-failover        -> remove when the failover plugin is implemented
        //   test-no-*-telemetry     -> remove when telemetry (traces/metrics) is supported
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-failover", "true")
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

        // Basic-connectivity scope, same single-instance PG/Aurora cell as
        // test-all-aurora-tokio-postgres.
        systemProperty("test-no-instances-2", "true")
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

tasks.register<Test>("test-all-pg-multi-az-cluster") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-sqlx-mysql-driver", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-bg", "true")

        // Basic-connectivity scope (mirrors test-all-aurora-tokio-postgres): Toxiproxy network
        // outages stay ENABLED (default) so the proxied test runs. A multi-az cluster is
        // provisioned with 3 instances (the deployment's fixed instance count).
        // TEMPORARY not-yet-supported features are disabled below — remove each once the
        // corresponding wrapper capability lands (see test-all-aurora-tokio-postgres for details).
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-failover", "true")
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
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-secrets-manager", "true")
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
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-secrets-manager", "true")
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

        // Basic-connectivity scope (mirrors test-all-aurora-tokio-postgres): single-instance
        // Aurora MySQL cell with Toxiproxy network outages ENABLED (proxied test runs).
        systemProperty("test-no-instances-2", "true")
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

tasks.register<Test>("test-all-mysql-multi-az-cluster") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-tokio-postgres-driver", "true")
        systemProperty("test-no-sqlx-postgres-driver", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-bg", "true")

        // Basic-connectivity scope (mirrors test-all-pg-multi-az-cluster): network outages
        // stay ENABLED (default). 3-instance multi-az cluster.
        // TEMPORARY not-yet-supported features are disabled below — remove each once the
        // corresponding wrapper capability lands (see test-all-aurora-tokio-postgres for details).
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-failover", "true")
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
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
    }
}

// ═════════════════════════════════════════════════════════════════════════════
// Scaffolding for FUTURE Rust test suites (performance, read-write-splitting,
// blue-green). These tasks provision the environments those suites will need and
// already run `runTests`; today the container has no such tests, so only the
// connectivity tests (which self-gate) run in these cells. When the corresponding
// Rust tests land, they self-gate on the relevant features and start running here
// with no host changes required.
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
