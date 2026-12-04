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

public class TestEnvironmentConfiguration {

  public boolean noDocker =
      Boolean.parseBoolean(System.getProperty("test-no-docker", "false"));
  public boolean noAurora =
      Boolean.parseBoolean(System.getProperty("test-no-aurora", "false"));
  public boolean noMultiAzCluster =
      Boolean.parseBoolean(System.getProperty("test-no-multi-az-cluster", "false"));
  public boolean noMultiAzInstance =
      Boolean.parseBoolean(System.getProperty("test-no-multi-az-instance", "false"));
  public boolean noPerformance =
      Boolean.parseBoolean(System.getProperty("test-no-performance", "false"));
  public boolean noMysqlEngine =
      Boolean.parseBoolean(System.getProperty("test-no-mysql-engine", "false"));
  public boolean noPgEngine =
      Boolean.parseBoolean(System.getProperty("test-no-pg-engine", "false"));
  public boolean noTokioPostgresDriver =
      Boolean.parseBoolean(System.getProperty("test-no-tokio-postgres-driver", "false"));
  public boolean noSqlxPostgresDriver =
      Boolean.parseBoolean(System.getProperty("test-no-sqlx-postgres-driver", "false"));
  public boolean noSqlxMysqlDriver =
      Boolean.parseBoolean(System.getProperty("test-no-sqlx-mysql-driver", "false"));
  public boolean noFailover =
      Boolean.parseBoolean(System.getProperty("test-no-failover", "false"));
  public boolean noNetworkOutages =
      Boolean.parseBoolean(System.getProperty("test-no-network-outages", "false"));
  public boolean noIam =
      Boolean.parseBoolean(System.getProperty("test-no-iam", "false"));
  public boolean noSecretsManager =
      Boolean.parseBoolean(System.getProperty("test-no-secrets-manager", "false"));
  public boolean noInstances1 =
      Boolean.parseBoolean(System.getProperty("test-no-instances-1", "false"));
  public boolean noInstances2 =
      Boolean.parseBoolean(System.getProperty("test-no-instances-2", "false"));
  public boolean noInstances3 =
      Boolean.parseBoolean(System.getProperty("test-no-instances-3", "false"));
  public boolean noInstances5 =
      Boolean.parseBoolean(System.getProperty("test-no-instances-5", "false"));

  public boolean noTracesTelemetry =
      Boolean.parseBoolean(System.getProperty("test-no-traces-telemetry", "false"));
  public boolean noMetricsTelemetry =
      Boolean.parseBoolean(System.getProperty("test-no-metrics-telemetry", "false"));
  public boolean noBlueGreen =
      Boolean.parseBoolean(System.getProperty("test-no-bg", "true"));
  public boolean testBlueGreenOnly =
      Boolean.parseBoolean(System.getProperty("test-bg-only", "false"));

  // How the blue/green switchover test authenticates: "password" (default) or "iam".
  // Forwarded to the test container as BG_AUTH_MODE.
  public String blueGreenAuthMode = System.getProperty("test-bg-auth-mode", "password");

  // Defaults to true: a global database bills for a cluster in every region it spans for the
  // whole run, so opting in has to be deliberate.
  public boolean noGlobalDatabase =
      Boolean.parseBoolean(System.getProperty("test-no-global-database", "true"));

  public String includeTags = System.getProperty("test-include-tags");
  public String excludeTags = System.getProperty("test-exclude-tags");

  public String rdsDbRegion = System.getenv("RDS_DB_REGION");

  // The second region an AURORA_GLOBAL environment spans. Required for that deployment; the
  // pairing determines the cross-region latency the tests see, so there is no sensible default.
  public String gdbSecondaryRegion = System.getenv("GDB_SECONDARY_REGION");

  // With REUSE_RDS_DB, the existing global cluster and its secondary member to reuse. Building a
  // global database from scratch takes tens of minutes.
  public String gdbGlobalClusterIdentifier = System.getenv("GDB_GLOBAL_CLUSTER_IDENTIFIER");
  public String gdbSecondaryClusterIdentifier = System.getenv("GDB_SECONDARY_CLUSTER_IDENTIFIER");

  public boolean reuseRdsDb = Boolean.parseBoolean(System.getenv("REUSE_RDS_DB"));
  public String rdsDbName = System.getenv("RDS_DB_NAME"); // "cluster-mysql", "instance-name", "cluster-multi-az-name"
  public String rdsDbDomain =
      System.getenv("RDS_DB_DOMAIN"); // "XYZ.us-west-2.rds.amazonaws.com"

  public String rdsEndpoint =
      System.getenv("RDS_ENDPOINT"); // optional RDS API endpoint override, e.g. "https://rds.us-west-2.amazonaws.com"

  // "latest", "default", or an engine version such as "15.4"; empty uses the default version.
  public String mysqlVersion =
      System.getenv("MYSQL_VERSION");
  public String pgVersion =
      System.getenv("PG_VERSION");

  public String dbName = System.getenv("DB_DATABASE_NAME");
  public String dbUsername = System.getenv("DB_USERNAME");
  public String dbPassword = System.getenv("DB_PASSWORD");

  public String awsAccessKeyId = System.getenv("AWS_ACCESS_KEY_ID");
  public String awsSecretAccessKey = System.getenv("AWS_SECRET_ACCESS_KEY");
  public String awsSessionToken = System.getenv("AWS_SESSION_TOKEN");

  public String iamUser = System.getenv("IAM_USER");

}
