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

package integration.host.util;

import static integration.host.DatabaseEngineDeployment.RDS_MULTI_AZ_INSTANCE;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

import integration.host.DatabaseEngine;
import integration.host.DatabaseEngineDeployment;
import integration.host.TestEnvironmentFeatures;
import integration.host.TestEnvironmentInfo;
import integration.host.TestEnvironmentRequest;
import integration.host.TestInstanceInfo;
import integration.host.TestEnvironment;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.UnknownHostException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.apache.commons.lang3.NotImplementedException;
import software.amazon.awssdk.auth.credentials.*;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.waiters.WaiterResponse;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.ec2.Ec2Client;
import software.amazon.awssdk.services.ec2.model.DescribeSecurityGroupsResponse;
import software.amazon.awssdk.services.ec2.model.Ec2Exception;
import software.amazon.awssdk.services.ec2.model.IpPermission;
import software.amazon.awssdk.services.ec2.model.IpRange;
import software.amazon.awssdk.services.rds.RdsClient;
import software.amazon.awssdk.services.rds.RdsClientBuilder;
import software.amazon.awssdk.services.rds.model.*;
import software.amazon.awssdk.services.rds.waiters.RdsWaiter;

/**
 * Provides useful functions for RDS integration testing. To use this functionality the following environment variables
 * must be defined: - AWS_ACCESS_KEY_ID - AWS_SECRET_ACCESS_KEY
 */
public class AuroraTestUtility {

  private static final Logger LOGGER = Logger.getLogger(AuroraTestUtility.class.getName());
  private static final String DUPLICATE_IP_ERROR_CODE = "InvalidPermission.Duplicate";
  private static final String DEFAULT_SECURITY_GROUP = "default";
  private static final String DEFAULT_STORAGE_TYPE = "gp3";
  private static final int DEFAULT_IOPS = 64000;
  private static final int DEFAULT_ALLOCATED_STORAGE = 400;
  private static final int MULTI_AZ_SIZE = 3;
  private static final Random rand = new Random();

  private final RdsClient rdsClient;
  private final Ec2Client ec2Client;

  public AuroraTestUtility(String region, String endpoint) {
    this(getRegionInternal(region), endpoint, DefaultCredentialsProvider.create());
  }

  public AuroraTestUtility(
      String region, String rdsEndpoint, String awsAccessKeyId, String awsSecretAccessKey, String awsSessionToken) {
    this(
        getRegionInternal(region),
        rdsEndpoint,
        StaticCredentialsProvider.create(
            StringUtils.isNullOrEmpty(awsSessionToken)
                ? AwsBasicCredentials.create(awsAccessKeyId, awsSecretAccessKey)
                : AwsSessionCredentials.create(awsAccessKeyId, awsSecretAccessKey, awsSessionToken)));
  }

  /**
   * Creates a TestUtility instance. As part of the creation, an RdsClient and Ec2Client are initialized.
   *
   * @param region              The AWS region for the cluster(s) the tests will be running against, refer to
   *                            <a
   *                            href="https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Concepts
   *                            .RegionsAndAvailabilityZones.html">
   *                            Regions, Availability Zones, and Local Zones</a>
   * @param credentialsProvider The AWS credential provider to use to initialize the RdsClient and Ec2Client.
   */
  public AuroraTestUtility(Region region, String rdsEndpoint, AwsCredentialsProvider credentialsProvider) {
    final RdsClientBuilder rdsClientBuilder = RdsClient.builder()
        .region(region)
        .credentialsProvider(credentialsProvider);

    if (!StringUtils.isNullOrEmpty(rdsEndpoint)) {
      try {
        rdsClientBuilder.endpointOverride(new URI(rdsEndpoint));
      } catch (URISyntaxException e) {
        throw new RuntimeException(e);
      }
    }

    rdsClient = rdsClientBuilder.build();
    ec2Client = Ec2Client.builder()
        .region(region)
        .credentialsProvider(credentialsProvider)
        .build();
  }

  public static AuroraTestUtility getUtility() {
    return getUtility(null);
  }

  public static AuroraTestUtility getUtility(@Nullable TestEnvironmentInfo info) {
    if (info == null) {
      info = TestEnvironment.getCurrent().getInfo();
    }

    return new AuroraTestUtility(info.getRegion(), info.getRdsEndpoint());
  }

  protected static Region getRegionInternal(String rdsRegion) {
    Optional<Region> regionOptional =
        Region.regions().stream().filter(r -> r.id().equalsIgnoreCase(rdsRegion)).findFirst();

    if (regionOptional.isPresent()) {
      return regionOptional.get();
    }
    throw new IllegalArgumentException(String.format("Unknown AWS region '%s'.", rdsRegion));
  }

  /**
   * Creates an RDS cluster based on the passed in details. After the cluster is created, this method will wait
   * until it is available, adds the current IP address to the default security group, and create a database with the
   * given name within the cluster.
   *
   * @param username      the master username for access to the database
   * @param password      the master password for access to the database
   * @param dbName        the database to create within the cluster
   * @param identifier    the cluster identifier
   * @param deployment    the engine deployment to use
   * @param region        the region that the cluster should be created in
   * @param engine        the engine to use, refer to
   *                      <a href="https://sdk.amazonaws.com/java/api/latest/software/amazon/awssdk/services/rds/model/CreateDbClusterRequest.Builder.html#engine(java.lang.String)">CreateDbClusterRequest.engine</a>
   * @param instanceClass the instance class, refer to
   *                      <a href="https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Concepts.DBInstanceClass.Support.html">Supported instance classes</a>
   * @param version       the database engine's version
   * @param numInstances  the number of instances to create for the cluster
   * @throws InterruptedException when clusters have not started after 30 minutes
   */
  public void createCluster(
      String username,
      String password,
      String dbName,
      String identifier,
      DatabaseEngineDeployment deployment,
      String region,
      String engine,
      String instanceClass,
      String version,
      @Nullable String clusterParameterGroupName,
      int numInstances)
      throws InterruptedException {

    switch (deployment) {
      case AURORA:
      case AURORA_GLOBAL:
        // The primary region of a global database is an ordinary Aurora cluster. It is promoted
        // into a global cluster afterwards, which is what creates the second region.
        createAuroraCluster(
            username, password, dbName, identifier, region, engine, instanceClass,
            version, clusterParameterGroupName, numInstances);
        break;
      case RDS_MULTI_AZ_CLUSTER:
        if (numInstances != MULTI_AZ_SIZE) {
          throw new RuntimeException(
              "A multi-az cluster with " + numInstances + " instances was requested, but multi-az clusters must have "
                  + MULTI_AZ_SIZE + " instances.");
        }
        createMultiAzCluster(
            username, password, dbName, identifier, region, engine, instanceClass, version);
        break;
      default:
        throw new UnsupportedOperationException(deployment.toString());
    }
  }

  public String createMultiAzInstance(
      String username,
      String password,
      String dbName,
      String identifier,
      DatabaseEngineDeployment deployment,
      String engine,
      String instanceClass,
      String version,
      ArrayList<TestInstanceInfo> instances) {

    if (deployment != RDS_MULTI_AZ_INSTANCE) {
      throw new UnsupportedOperationException(deployment.toString());
    }

    CreateDbInstanceResponse response = rdsClient.createDBInstance(CreateDbInstanceRequest.builder()
        .dbInstanceIdentifier(identifier)
        .publiclyAccessible(true)
        .dbName(dbName)
        .masterUsername(username)
        .masterUserPassword(password)
        .enableIAMDatabaseAuthentication(true)
        .multiAZ(true)
        .engine(engine)
        .engineVersion(version)
        .dbInstanceClass(instanceClass)
        .enablePerformanceInsights(false)
        .backupRetentionPeriod(1)
        .storageEncrypted(true)
        .storageType(DEFAULT_STORAGE_TYPE)
        .allocatedStorage(DEFAULT_ALLOCATED_STORAGE)
        .iops(DEFAULT_IOPS)
        .tags(this.getTag())
        .build());

    // Wait for all instances to be up
    final RdsWaiter waiter = rdsClient.waiter();
    WaiterResponse<DescribeDbInstancesResponse> waiterResponse =
        waiter.waitUntilDBInstanceAvailable(
            (requestBuilder) ->
                requestBuilder.filters(
                    Filter.builder().name("db-instance-id").values(identifier).build()),
            (configurationBuilder) -> configurationBuilder.maxAttempts(240).waitTimeout(Duration.ofMinutes(240)));

    if (waiterResponse.matched().exception().isPresent()) {
      deleteMultiAzInstance(identifier, false);
      throw new RuntimeException(
          "Unable to start AWS RDS Instance after waiting for 240 minutes");
    }

    DescribeDbInstancesResponse dbInstancesResult = waiterResponse.matched().response().orElse(null);
    if (dbInstancesResult == null) {
      throw new RuntimeException("Unable to get instance details.");
    }

    final String endpoint = dbInstancesResult.dbInstances().get(0).endpoint().address();
    final String rdsDomainPrefix = endpoint.substring(endpoint.indexOf('.') + 1);

    for (DBInstance instance : dbInstancesResult.dbInstances()) {
      instances.add(
          new TestInstanceInfo(
              instance.dbInstanceIdentifier(),
              instance.endpoint().address(),
              instance.endpoint().port()));
    }

    return rdsDomainPrefix;
  }

  /**
   * Creates an RDS Aurora cluster based on the passed in details. After the cluster is created, this method will wait
   * until it is available, adds the current IP address to the default security group, and create a database with the
   * given name within the cluster.
   *
   * @param username      the master username for access to the database
   * @param password      the master password for access to the database
   * @param dbName        the database to create within the cluster
   * @param identifier    the cluster identifier
   * @param region        the region that the cluster should be created in
   * @param engine        the engine to use, refer to
   *                      <a href="https://sdk.amazonaws.com/java/api/latest/software/amazon/awssdk/services/rds/model/CreateDbClusterRequest.Builder.html#engine(java.lang.String)">CreateDbClusterRequest.engine</a>
   * @param instanceClass the instance class, refer to
   *                      <a href="https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Concepts.DBInstanceClass.Support.html">Supported instance classes</a>
   * @param version       the database engine's version
   * @param numInstances  the number of instances to create for the cluster
   * @throws InterruptedException when clusters have not started after 30 minutes
   */
  public void createAuroraCluster(
      String username,
      String password,
      String dbName,
      String identifier,
      String region,
      String engine,
      String instanceClass,
      String version,
      @Nullable String clusterParameterGroupName,
      int numInstances)
      throws InterruptedException {
    final CreateDbClusterRequest dbClusterRequest =
        CreateDbClusterRequest.builder()
            .dbClusterIdentifier(identifier)
            .databaseName(dbName)
            .masterUsername(username)
            .masterUserPassword(password)
            .sourceRegion(region)
            .enableIAMDatabaseAuthentication(true)
            .engine(engine)
            .engineVersion(version)
            .storageEncrypted(true)
            .tags(this.getTag())
            .dbClusterParameterGroupName(clusterParameterGroupName)
            .build();

    rdsClient.createDBCluster(dbClusterRequest);

    // Create Instances
    for (int i = 1; i <= numInstances; i++) {
      final String instanceName = identifier + "-" + i;
      rdsClient.createDBInstance(
          CreateDbInstanceRequest.builder()
              .dbClusterIdentifier(identifier)
              .dbInstanceIdentifier(instanceName)
              .dbInstanceClass(instanceClass)
              .engine(engine)
              .engineVersion(version)
              .publiclyAccessible(true)
              .tags(this.getTag())
              .build());
    }

    // Wait for all instances to be up
    final RdsWaiter waiter = rdsClient.waiter();
    WaiterResponse<DescribeDbInstancesResponse> waiterResponse =
        waiter.waitUntilDBInstanceAvailable(
            (requestBuilder) ->
                requestBuilder.filters(
                    Filter.builder().name("db-cluster-id").values(identifier).build()),
            (configurationBuilder) -> configurationBuilder.maxAttempts(480).waitTimeout(Duration.ofMinutes(240)));

    if (waiterResponse.matched().exception().isPresent()) {
      deleteCluster(identifier, DatabaseEngineDeployment.AURORA, false);
      throw new InterruptedException(
          "Unable to start AWS RDS Cluster & Instances after waiting for 30 minutes");
    }
  }

  /**
   * Creates an RDS multi-az cluster based on the passed in details. After the cluster is created, this method will wait
   * until it is available, adds the current IP address to the default security group, and create a database with the
   * given name within the cluster.
   *
   * @param username      the master username for access to the database
   * @param password      the master password for access to the database
   * @param dbName        the database to create within the cluster
   * @param identifier    the cluster identifier
   * @param region        the region that the cluster should be created in
   * @param engine        the engine to use, refer to
   *                      <a href="https://sdk.amazonaws.com/java/api/latest/software/amazon/awssdk/services/rds/model/CreateDbClusterRequest.Builder.html#engine(java.lang.String)">CreateDbClusterRequest.engine</a>
   * @param instanceClass the instance class, refer to
   *                      <a href="https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Concepts.DBInstanceClass.Support.html">Supported instance classes</a>
   * @param version       the database engine's version
   * @throws InterruptedException when clusters have not started after 30 minutes
   */
  public void createMultiAzCluster(String username,
      String password,
      String dbName,
      String identifier,
      String region,
      String engine,
      String instanceClass,
      String version)
      throws InterruptedException {
    CreateDbClusterRequest.Builder clusterBuilder =
        CreateDbClusterRequest.builder()
            .dbClusterIdentifier(identifier)
            .publiclyAccessible(true)
            .databaseName(dbName)
            .masterUsername(username)
            .masterUserPassword(password)
            .sourceRegion(region)
            .engine(engine)
            .engineVersion(version)
            .enablePerformanceInsights(false)
            .backupRetentionPeriod(1)
            .storageEncrypted(true)
            .tags(this.getTag())
            .allocatedStorage(DEFAULT_ALLOCATED_STORAGE)
            .dbClusterInstanceClass(instanceClass)
            .storageType(DEFAULT_STORAGE_TYPE)
            .enableIAMDatabaseAuthentication(true)
            .iops(DEFAULT_IOPS);

    rdsClient.createDBCluster(clusterBuilder.build());

    // For multi-AZ deployments, the cluster instances are created automatically. Wait for all instances to be up.
    final RdsWaiter waiter = rdsClient.waiter();
    WaiterResponse<DescribeDbInstancesResponse> waiterResponse =
        waiter.waitUntilDBInstanceAvailable(
            (requestBuilder) ->
                requestBuilder.filters(
                    Filter.builder().name("db-cluster-id").values(identifier).build()),
            (configurationBuilder) -> configurationBuilder.waitTimeout(Duration.ofMinutes(30)));

    if (waiterResponse.matched().exception().isPresent()) {
      deleteCluster(identifier, DatabaseEngineDeployment.RDS_MULTI_AZ_CLUSTER, false);
      throw new InterruptedException(
          "Unable to start AWS RDS Cluster & Instances after waiting for 30 minutes");
    }
  }

  /**
   * Creates an RDS instance under the current cluster and waits until it is up.
   *
   * @param instanceClass the desired instance class of the new instance
   * @param instanceId the desired instance ID of the new instance
   * @return the instance info for the new instance
   * @throws InterruptedException if the new instance is not available within 5 minutes
   */
  public TestInstanceInfo createInstance(String instanceClass, String instanceId) throws InterruptedException {
    final TestEnvironmentInfo info = TestEnvironment.getCurrent().getInfo();

    rdsClient.createDBInstance(
        CreateDbInstanceRequest.builder()
            .dbClusterIdentifier(info.getRdsDbName())
            .dbInstanceIdentifier(instanceId)
            .dbInstanceClass(instanceClass)
            .engine(info.getDatabaseEngine())
            .engineVersion(info.getDatabaseEngineVersion())
            .publiclyAccessible(true)
            .tags(this.getTag())
            .build());

    // Wait for the instance to become available
    final RdsWaiter waiter = rdsClient.waiter();
    WaiterResponse<DescribeDbInstancesResponse> waiterResponse =
        waiter.waitUntilDBInstanceAvailable(
            (requestBuilder) ->
                requestBuilder.filters(
                    Filter.builder().name("db-instance-id").values(instanceId).build()),
            (configurationBuilder) -> configurationBuilder.waitTimeout(Duration.ofMinutes(15)));

    if (waiterResponse.matched().exception().isPresent()) {
      throw new InterruptedException(
          "Instance creation timeout for " + instanceId
              + ". The instance was not available within 5 minutes");
    }

    final DescribeDbInstancesResponse dbInstancesResult =
        rdsClient.describeDBInstances(
            (builder) ->
                builder.filters(
                    Filter.builder().name("db-instance-id").values(instanceId).build()));

    if (dbInstancesResult.dbInstances().size() != 1) {
      throw new RuntimeException(
          "The describeDBInstances request for newly created instance " + instanceId
              + " returned an unexpected number of instances: "
              + dbInstancesResult.dbInstances().size());
    }

    DBInstance instance = dbInstancesResult.dbInstances().get(0);
    return new TestInstanceInfo(
        instance.dbInstanceIdentifier(),
        instance.endpoint().address(),
        instance.endpoint().port());
  }

  public List<DBInstance> getDBInstances(String clusterId) {
    final DescribeDbInstancesResponse dbInstancesResult =
        rdsClient.describeDBInstances(
            (builder) ->
                builder.filters(Filter.builder().name("db-cluster-id").values(clusterId).build()));
    return dbInstancesResult.dbInstances();
  }

  /**
   * Deletes an RDS instance.
   *
   * @param instanceToDelete the info for the instance to delete
   * @throws InterruptedException if the instance has not been deleted within 5 minutes
   */
  public void deleteInstance(TestInstanceInfo instanceToDelete) throws InterruptedException {
    rdsClient.deleteDBInstance(
        DeleteDbInstanceRequest.builder()
            .dbInstanceIdentifier(instanceToDelete.getInstanceId())
            .skipFinalSnapshot(true)
            .build());
    final RdsWaiter waiter = rdsClient.waiter();
    WaiterResponse<DescribeDbInstancesResponse> waiterResponse = waiter.waitUntilDBInstanceDeleted(
        (requestBuilder) -> requestBuilder.filters(
            Filter.builder().name("db-instance-id").values(instanceToDelete.getInstanceId())
                .build()),
        (configurationBuilder) -> configurationBuilder.waitTimeout(Duration.ofMinutes(15)));

    if (waiterResponse.matched().exception().isPresent()) {
      throw new InterruptedException(
          "Instance deletion timeout for " + instanceToDelete.getInstanceId()
              + ". The instance was not deleted within 5 minutes");
    }
  }

  public void createCustomClusterParameterGroup(
      String groupName, String engine, String engineVersion, DatabaseEngine databaseEngine) {
    CreateDbClusterParameterGroupResponse response = rdsClient.createDBClusterParameterGroup(
                CreateDbClusterParameterGroupRequest.builder()
                .dbClusterParameterGroupName(groupName)
                .description("Test custom cluster parameter group for BGD.")
                .dbParameterGroupFamily(this.getAuroraParameterGroupFamily(engine, engineVersion))
                .build());

    if (!response.sdkHttpResponse().isSuccessful()) {
      throw new RuntimeException("Error creating custom cluster parameter group. " + response.sdkHttpResponse());
    }

    ModifyDbClusterParameterGroupResponse response2;
    switch (databaseEngine) {
      case MYSQL:
        response2 = rdsClient.modifyDBClusterParameterGroup(
            ModifyDbClusterParameterGroupRequest.builder()
                .dbClusterParameterGroupName(groupName)
                .parameters(Parameter.builder()
                    .parameterName("binlog_format")
                    .parameterValue("ROW")
                    .applyMethod(ApplyMethod.PENDING_REBOOT)
                    .build())
                .build());
        break;
      case PG:
        response2 = rdsClient.modifyDBClusterParameterGroup(
            ModifyDbClusterParameterGroupRequest.builder()
                .dbClusterParameterGroupName(groupName)
                .parameters(Parameter.builder()
                    .parameterName("rds.logical_replication")
                    .parameterValue("true")
                    .applyMethod(ApplyMethod.PENDING_REBOOT)
                    .build())
                .build());
        break;
      default:
        throw new UnsupportedOperationException(databaseEngine.toString());
    }

    if (!response2.sdkHttpResponse().isSuccessful()) {
      throw new RuntimeException("Error updating parameter. " + response2.sdkHttpResponse());
    }
  }

  public void deleteCustomClusterParameterGroup(String groupName) {
    rdsClient.deleteDBClusterParameterGroup(
        DeleteDbClusterParameterGroupRequest.builder()
            .dbClusterParameterGroupName(groupName)
            .build()
    );
  }

  /**
   * Gets the public IP address for the current machine.
   *
   * @return the public IP address for the current machine
   * @throws UnknownHostException when checkip.amazonaws.com isn't available
   */
  public String getPublicIPAddress() throws UnknownHostException {
    String ip;
    try {
      URL ipChecker = new URL("https://checkip.amazonaws.com");
      BufferedReader reader = new BufferedReader(new InputStreamReader(ipChecker.openStream()));
      ip = reader.readLine();
    } catch (Exception e) {
      throw new UnknownHostException("Unable to get IP");
    }
    return ip;
  }

  /**
   * Adds the given IP address to the default security group for RDS access.
   *
   * @param ipAddress the IP address to add to the default security group
   */
  public void ec2AuthorizeIP(String ipAddress) {
    if (StringUtils.isNullOrEmpty(ipAddress)) {
      return;
    }

    if (ipExists(ipAddress)) {
      return;
    }

    try {
      IpRange ipRange = IpRange.builder()
          .cidrIp(ipAddress + "/32")
          .description("Test run at " + Instant.now())
          .build();
      IpPermission ipPermission = IpPermission.builder()
          .ipRanges(ipRange)
          .ipProtocol("-1") // All protocols
          .fromPort(0) // For all ports
          .toPort(65535)
          .build();
      ec2Client.authorizeSecurityGroupIngress(
          (builder) -> builder.groupName(DEFAULT_SECURITY_GROUP).ipPermissions(ipPermission));
    } catch (Ec2Exception exception) {
      if (!DUPLICATE_IP_ERROR_CODE.equalsIgnoreCase(exception.awsErrorDetails().errorCode())) {
        throw exception;
      }
    }
  }

  private boolean ipExists(String ipAddress) {
    final DescribeSecurityGroupsResponse response =
        ec2Client.describeSecurityGroups(
            (builder) ->
                builder
                    .groupNames(DEFAULT_SECURITY_GROUP)
                    .filters(
                        software.amazon.awssdk.services.ec2.model.Filter.builder()
                            .name("ip-permission.cidr")
                            .values(ipAddress + "/32")
                            .build()));

    return response != null && !response.securityGroups().isEmpty();
  }

  /**
   * Removes the given IP address from the default security group.
   *
   * @param ipAddress the IP address to remove from the default security group.
   */
  public void ec2DeauthorizesIP(String ipAddress) {
    if (StringUtils.isNullOrEmpty(ipAddress)) {
      return;
    }
    try {
      ec2Client.revokeSecurityGroupIngress(
          (builder) ->
              builder
                  .groupName(DEFAULT_SECURITY_GROUP)
                  .cidrIp(ipAddress + "/32")
                  .ipProtocol("-1") // All protocols
                  .fromPort(0) // For all ports
                  .toPort(65535));
    } catch (Ec2Exception exception) {
      // Ignore
    }
  }

  /**
   * Deletes the specified cluster and removes the current IP address from the default security group.
   *
   * @param identifier the cluster identifier for the cluster to delete
   * @param deployment the engine deployment for the cluster to delete
   * @param waitForCompletion if true, wait for cluster completely deleted
   */
  public void deleteCluster(String identifier, DatabaseEngineDeployment deployment, boolean waitForCompletion) {
    switch (deployment) {
      case AURORA:
      case AURORA_GLOBAL:
        // A global database's regional members are ordinary Aurora clusters once detached from
        // the global cluster, which is what the caller must do first.
        this.deleteAuroraCluster(identifier, waitForCompletion);
        break;
      case RDS_MULTI_AZ_CLUSTER:
        this.deleteMultiAzCluster(identifier, waitForCompletion);
        break;
      default:
        throw new UnsupportedOperationException(deployment.toString());
    }
  }

  /** How long to wait between delete attempts, for both instances and clusters. */
  private static final int DELETE_POLL_SECONDS = 30;
  /** Attempts the cluster delete gets, spaced by {@link #DELETE_POLL_SECONDS}. */
  private static final int CLUSTER_DELETE_ATTEMPTS = 10;
  /** How long one instance gets to reach a state RDS will accept a delete in. */
  private static final int INSTANCE_DELETE_TIMEOUT_MINUTES = 15;

  /**
   * Issue the delete for one instance, waiting out any state that forbids it.
   *
   * <p>A rejected attempt is retried rather than dropped. An instance fresh out of a failover is
   * rebooting rather than available, and the last instance of a cluster that still has a replica
   * cluster is refused until that replica is gone — the latter arrives as a <em>cluster</em> state
   * error even though a single instance was the target.
   */
  private void deleteInstanceUntilAccepted(String instanceId) {
    final long deadline =
        System.nanoTime() + TimeUnit.MINUTES.toNanos(INSTANCE_DELETE_TIMEOUT_MINUTES);

    while (true) {
      try {
        rdsClient.deleteDBInstance(
            DeleteDbInstanceRequest.builder()
                .dbInstanceIdentifier(instanceId)
                .skipFinalSnapshot(true)
                .build());
        return;
      } catch (DbInstanceNotFoundException ex) {
        return;
      } catch (InvalidDbInstanceStateException | InvalidDbClusterStateException ex) {
        // The same error covers "already deleting", which needs nothing more, and "busy with
        // something else", which needs another attempt. Only the status tells them apart.
        if (isInstanceDeletingOrGone(instanceId)) {
          return;
        }
        if (System.nanoTime() >= deadline) {
          LOGGER.warning("Instance '" + instanceId + "' never reached a state its delete would "
              + "be accepted in, so the cluster delete is expected to fail: " + ex.getMessage());
          return;
        }
        LOGGER.info("Instance '" + instanceId + "' cannot be deleted yet; retrying.");
        sleepSeconds(DELETE_POLL_SECONDS);
      } catch (Exception ex) {
        LOGGER.warning("Error deleting instance '" + instanceId + "': " + ex);
        return;
      }
    }
  }

  /**
   * Whether the instance is already being deleted, or is gone.
   *
   * <p>Queries RDS directly rather than through {@code getDBInstance}, which fails the test when
   * it cannot read the instance — not what a teardown step wants when the instance disappearing
   * is the outcome it is hoping for.
   */
  private boolean isInstanceDeletingOrGone(String instanceId) {
    try {
      DescribeDbInstancesResponse response =
          rdsClient.describeDBInstances((builder) -> builder.dbInstanceIdentifier(instanceId));
      // An empty list means gone, which `allMatch` already reports as true.
      return response.dbInstances().stream()
          .allMatch(instance -> "deleting".equalsIgnoreCase(instance.dbInstanceStatus()));
    } catch (DbInstanceNotFoundException ex) {
      return true;
    } catch (Exception ex) {
      LOGGER.finest("Could not read the state of instance '" + instanceId + "': " + ex);
      return false;
    }
  }

  /** Sleep, turning an interrupt into an unchecked failure so teardown signatures stay unchanged. */
  private void sleepSeconds(int seconds) {
    try {
      TimeUnit.SECONDS.sleep(seconds);
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(ex);
    }
  }

  /**
   * Deletes the specified Aurora cluster and removes the current IP address from the default security group.
   *
   * @param identifier the cluster identifier for the cluster to delete
   * @param waitForCompletion if true, wait for cluster completely deleted
   */
  public void deleteAuroraCluster(String identifier, boolean waitForCompletion) {
    DBCluster dbCluster = getDBCluster(identifier);
    if (dbCluster == null) {
      return;
    }
    List<DBClusterMember> members = dbCluster.dbClusterMembers();

    // Tear down instances. The cluster delete below cannot succeed while the cluster still
    // holds an instance that is not itself deleting, so each delete is pressed until accepted.
    for (DBClusterMember member : members) {
      deleteInstanceUntilAccepted(member.dbInstanceIdentifier());
    }

    // Tear down cluster
    int remainingAttempts = CLUSTER_DELETE_ATTEMPTS;
    while (--remainingAttempts > 0) {
      try {
        DeleteDbClusterResponse response = rdsClient.deleteDBCluster(
            (builder -> builder.skipFinalSnapshot(true).dbClusterIdentifier(identifier)));
        if (response.sdkHttpResponse().isSuccessful()) {
          break;
        }
        TimeUnit.SECONDS.sleep(DELETE_POLL_SECONDS);

      } catch (DbClusterNotFoundException ex) {
        // ignore
        return;
      } catch (InvalidDbClusterStateException ex) {
        // The instances are on their way out but have not gone yet. This is the condition the
        // retry above exists for, so spend the attempts before reporting a leak.
        if (remainingAttempts <= 1) {
          throw new RuntimeException("Error deleting db cluster " + identifier, ex);
        }
        LOGGER.warning(
            "Cluster " + identifier + " is not ready to be deleted yet: " + ex.getMessage());
        sleepSeconds(DELETE_POLL_SECONDS);
      } catch (Exception ex) {
        LOGGER.warning("Error deleting db cluster " + identifier + ": " + ex);
        return;
      }
    }

    if (waitForCompletion) {
      final RdsWaiter waiter = rdsClient.waiter();
      WaiterResponse<DescribeDbClustersResponse> waiterResponse =
          waiter.waitUntilDBClusterDeleted(
              (requestBuilder) ->
                  requestBuilder.filters(
                      Filter.builder().name("db-cluster-id").values(identifier).build()),
              (configurationBuilder) -> configurationBuilder.waitTimeout(Duration.ofMinutes(60)));

      if (waiterResponse.matched().exception().isPresent()) {
        throw new RuntimeException(
            "Unable to delete AWS Aurora Cluster after waiting for 60 minutes");
      }
    }
  }

  /**
   * Deletes the specified multi-az cluster and removes the current IP address from the default security group.
   *
   * @param identifier the cluster identifier for the cluster to delete
   * @param waitForCompletion if true, wait for cluster completely deleted
   */
  public void deleteMultiAzCluster(String identifier, boolean waitForCompletion) {
    // Tear down cluster
    int remainingAttempts = 5;
    while (--remainingAttempts > 0) {
      try {
        DeleteDbClusterResponse response = rdsClient.deleteDBCluster(
            (builder -> builder.skipFinalSnapshot(true).dbClusterIdentifier(identifier)));
        if (response.sdkHttpResponse().isSuccessful()) {
          break;
        }
        TimeUnit.SECONDS.sleep(30);

      } catch (DbClusterNotFoundException ex) {
        // ignore
        return;
      } catch (Exception ex) {
        LOGGER.warning("Error deleting db cluster " + identifier + ": " + ex);
        return;
      }
    }

    if (waitForCompletion) {
      final RdsWaiter waiter = rdsClient.waiter();
      WaiterResponse<DescribeDbClustersResponse> waiterResponse =
          waiter.waitUntilDBClusterDeleted(
              (requestBuilder) ->
                  requestBuilder.filters(
                      Filter.builder().name("db-cluster-id").values(identifier).build()),
              (configurationBuilder) -> configurationBuilder.waitTimeout(Duration.ofMinutes(60)));

      if (waiterResponse.matched().exception().isPresent()) {
        throw new RuntimeException(
            "Unable to delete RDS MultiAz Cluster after waiting for 60 minutes");
      }
    }
  }

  public void deleteMultiAzInstance(final String identifier, boolean waitForCompletion) {
    // Tear down MultiAz Instance
    int remainingAttempts = 5;
    while (--remainingAttempts > 0) {
      try {
        DeleteDbInstanceResponse response = rdsClient.deleteDBInstance(
            builder -> builder.skipFinalSnapshot(true).dbInstanceIdentifier(identifier).build());
        if (response.sdkHttpResponse().isSuccessful()) {
          break;
        }
        TimeUnit.SECONDS.sleep(30);

      } catch (InvalidDbInstanceStateException invalidDbInstanceStateException) {
        // Instance is already being deleted.
        // ignore it
        LOGGER.finest("MultiAz Instance " + identifier + " is already being deleted. "
            + invalidDbInstanceStateException);
        break;
      } catch (DbInstanceNotFoundException ex) {
        // ignore
        LOGGER.warning("Error deleting db MultiAz Instance " + identifier + ". Instance not found: " + ex);
        break;
      } catch (Exception ex) {
        LOGGER.warning("Error deleting db MultiAz Instance " + identifier + ": " + ex);
      }
    }

    if (waitForCompletion) {
      final RdsWaiter waiter = rdsClient.waiter();
      WaiterResponse<DescribeDbInstancesResponse> waiterResponse =
          waiter.waitUntilDBInstanceDeleted(
              (requestBuilder) ->
                  requestBuilder.filters(
                      Filter.builder().name("db-instance-id").values(identifier).build()),
              (configurationBuilder) -> configurationBuilder.waitTimeout(Duration.ofMinutes(60)));

      if (waiterResponse.matched().exception().isPresent()) {
        throw new RuntimeException(
            "Unable to delete RDS MultiAz Instance after waiting for 60 minutes");
      }
    }
  }

  public void promoteClusterToStandalone(String clusterArn) {
    if (StringUtils.isNullOrEmpty(clusterArn)) {
      return;
    }

    DBCluster clusterInfo = getClusterByArn(clusterArn);

    if (clusterInfo == null || StringUtils.isNullOrEmpty(clusterInfo.replicationSourceIdentifier())) {
      return;
    }

    PromoteReadReplicaDbClusterResponse response = rdsClient.promoteReadReplicaDBCluster(
        PromoteReadReplicaDbClusterRequest.builder().dbClusterIdentifier(clusterInfo.dbClusterIdentifier()).build());
    if (!response.sdkHttpResponse().isSuccessful()) {
      LOGGER.warning("Error promoting DB cluster to standalone cluster: "
          + response.sdkHttpResponse().statusCode()
          + " "
          + response.sdkHttpResponse().statusText().orElse("<null>"));
    }
  }

  public void promoteInstanceToStandalone(String instanceArn) {
    if (StringUtils.isNullOrEmpty(instanceArn)) {
      return;
    }

    DBInstance instanceInfo = getRdsInstanceInfoByArn(instanceArn);

    if (instanceInfo == null || StringUtils.isNullOrEmpty(instanceInfo.readReplicaSourceDBInstanceIdentifier())) {
      return;
    }

    PromoteReadReplicaResponse response = rdsClient.promoteReadReplica(
        PromoteReadReplicaRequest.builder().dbInstanceIdentifier(instanceInfo.dbInstanceIdentifier()).build());
    if (!response.sdkHttpResponse().isSuccessful()) {
      LOGGER.warning("Error promoting DB instance to standalone instance: "
          + response.sdkHttpResponse().statusCode()
          + " "
          + response.sdkHttpResponse().statusText().orElse("<null>"));
    }
  }

  public boolean doesClusterExist(final String clusterId) {
    final DescribeDbClustersRequest request =
        DescribeDbClustersRequest.builder().dbClusterIdentifier(clusterId).build();
    try {
      rdsClient.describeDBClusters(request);
    } catch (DbClusterNotFoundException ex) {
      return false;
    }
    return true;
  }

  public boolean doesInstanceExist(final String instanceId) {
    final DescribeDbInstancesRequest request =
        DescribeDbInstancesRequest.builder().dbInstanceIdentifier(instanceId).build();
    try {
      DescribeDbInstancesResponse response = rdsClient.describeDBInstances(request);
      return response.sdkHttpResponse().isSuccessful();
    } catch (DbInstanceNotFoundException ex) {
      return false;
    }
  }

  public DBCluster getClusterInfo(final String clusterId) {
    final DescribeDbClustersRequest request =
        DescribeDbClustersRequest.builder().dbClusterIdentifier(clusterId).build();
    final DescribeDbClustersResponse response = rdsClient.describeDBClusters(request);
    if (!response.hasDbClusters()) {
      throw new RuntimeException("Cluster " + clusterId + " not found.");
    }

    return response.dbClusters().get(0);
  }

  public DBCluster getClusterByArn(final String clusterArn) {
    final DescribeDbClustersRequest request =
        DescribeDbClustersRequest.builder()
            .filters(Filter.builder().name("db-cluster-id").values(clusterArn).build())
            .build();
    final DescribeDbClustersResponse response = rdsClient.describeDBClusters(request);
    if (!response.hasDbClusters()) {
      return null;
    }

    return response.dbClusters().get(0);
  }

  public DBInstance getRdsInstanceInfo(final String instanceId) {
    final DescribeDbInstancesRequest request =
        DescribeDbInstancesRequest.builder().dbInstanceIdentifier(instanceId).build();
    final DescribeDbInstancesResponse response = rdsClient.describeDBInstances(request);
    if (!response.hasDbInstances()) {
      throw new RuntimeException("RDS Instance " + instanceId + " not found.");
    }

    return response.dbInstances().get(0);
  }

  public DBInstance getRdsInstanceInfoByArn(final String instanceArn) {
    final DescribeDbInstancesRequest request =
        DescribeDbInstancesRequest.builder().filters(
            Filter.builder().name("db-instance-id").values(instanceArn).build())
            .build();
    final DescribeDbInstancesResponse response = rdsClient.describeDBInstances(request);
    if (!response.hasDbInstances()) {
      return null;
    }

    return response.dbInstances().get(0);
  }

  public DatabaseEngine getClusterEngine(final DBCluster cluster) {
    switch (cluster.engine()) {
      case "aurora-postgresql":
      case "postgres":
        return DatabaseEngine.PG;
      case "aurora-mysql":
      case "mysql":
        return DatabaseEngine.MYSQL;
      default:
        throw new UnsupportedOperationException(cluster.engine());
    }
  }

  public String getDbInstanceClass(TestEnvironmentRequest request) {
    switch (request.getDatabaseEngineDeployment()) {
      case AURORA:
        return request.getFeatures().contains(TestEnvironmentFeatures.BLUE_GREEN_DEPLOYMENT)
            ? "db.r7g.2xlarge"
            : "db.r5.large";
      case AURORA_GLOBAL:
        // The same class both regions' instances use. Blue/green never combines with a global
        // database, so the larger class that pairing needs does not apply.
        return "db.r5.large";
      case RDS:
      case RDS_MULTI_AZ_INSTANCE:
      case RDS_MULTI_AZ_CLUSTER:
        return "db.m5d.large";
      default:
        throw new NotImplementedException(request.getDatabaseEngineDeployment().toString());
    }
  }

  public DatabaseEngine getRdsInstanceEngine(final DBInstance instance) {
    switch (instance.engine()) {
      case "postgres":
        return DatabaseEngine.PG;
      case "mysql":
        return DatabaseEngine.MYSQL;
      default:
        throw new UnsupportedOperationException(instance.engine());
    }
  }

  public String getAuroraParameterGroupFamily(String engine, String engineVersion) {
    switch (engine) {
      case "aurora-postgresql":
        if (StringUtils.isNullOrEmpty(engineVersion) || engineVersion.startsWith("17.")) {
          return "aurora-postgresql17";
        }
        return "aurora-postgresql16";
      case "aurora-mysql":
        if (StringUtils.isNullOrEmpty(engineVersion) || engineVersion.contains("8.0")) {
          return "aurora-mysql8.0";
        }
        return "aurora-mysql5.7";
      default:
        throw new UnsupportedOperationException(engine);
    }
  }

  public List<TestInstanceInfo> getTestInstancesInfo(final String clusterId) {
    List<DBInstance> dbInstances = getDBInstances(clusterId);
    List<TestInstanceInfo> instancesInfo = new ArrayList<>();
    for (DBInstance dbInstance : dbInstances) {
      instancesInfo.add(
          new TestInstanceInfo(
              dbInstance.dbInstanceIdentifier(),
              dbInstance.endpoint().address(),
              dbInstance.endpoint().port()));
    }

    return instancesInfo;
  }

  public List<TestInstanceInfo> getTestInstancesInfo(final String clusterId, DatabaseEngineDeployment deployment) {
    return getTestInstancesInfo(clusterId);
  }

  public void waitUntilClusterHasRightState(String clusterId) throws InterruptedException {
    waitUntilClusterHasRightState(clusterId, "available");
  }

  public void waitUntilClusterHasRightState(String clusterId, String... allowedStatuses) throws InterruptedException {
    String status = getDBCluster(clusterId).status();
    LOGGER.finest("Cluster status: " + status + ", waiting for status: " + String.join(", ", allowedStatuses));
    final Set<String> allowedStatusSet = Arrays.stream(allowedStatuses)
        .map(String::toLowerCase)
        .collect(Collectors.toSet());
    final long waitTillNanoTime = System.nanoTime() + TimeUnit.MINUTES.toNanos(15);
    while (!allowedStatusSet.contains(status.toLowerCase()) && waitTillNanoTime > System.nanoTime()) {
      TimeUnit.MILLISECONDS.sleep(1000);
      String tmpStatus = getDBCluster(clusterId).status();
      if (!tmpStatus.equalsIgnoreCase(status)) {
        LOGGER.finest("Cluster status (waiting): " + tmpStatus);
      }
      status = tmpStatus;
    }
    LOGGER.finest("Cluster status (after wait): " + status);
  }

  public DBCluster getDBCluster(String clusterId) {
    DescribeDbClustersResponse dbClustersResult = null;
    int remainingTries = 5;
    while (remainingTries-- > 0) {
      try {
        dbClustersResult = rdsClient.describeDBClusters((builder) -> builder.dbClusterIdentifier(clusterId));
        break;
      } catch (DbClusterNotFoundException ex) {
        return null;
      } catch (SdkClientException sdkClientException) {
        if (remainingTries == 0) {
          throw sdkClientException;
        }
      }
    }

    if (dbClustersResult == null) {
      fail("Unable to get DB cluster info for cluster with ID " + clusterId);
    }

    final List<DBCluster> dbClusterList = dbClustersResult.dbClusters();
    return dbClusterList.get(0);
  }

  public DBInstance getDBInstance(String instanceId) {
    DescribeDbInstancesResponse dbInstanceResult = null;
    int remainingTries = 5;
    while (remainingTries-- > 0) {
      try {
        dbInstanceResult = rdsClient.describeDBInstances((builder) -> builder.dbInstanceIdentifier(instanceId));
        break;
      } catch (SdkClientException sdkClientException) {
        if (remainingTries == 0) {
          throw sdkClientException;
        }

        try {
          TimeUnit.SECONDS.sleep(30);
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          throw new RuntimeException(ex);
        }
      }
    }

    if (dbInstanceResult == null) {
      fail("Unable to get DB instance info for instance with ID " + instanceId);
    }

    final List<DBInstance> dbClusterList = dbInstanceResult.dbInstances();
    return dbClusterList.get(0);
  }

  public void waitUntilInstanceHasRightState(String instanceId, String... allowedStatuses) throws InterruptedException {

    String status = getDBInstance(instanceId).dbInstanceStatus();
    LOGGER.finest("Instance " + instanceId + " status: " + status
        + ", waiting for status: " + String.join(", ", allowedStatuses));
    final Set<String> allowedStatusSet = Arrays.stream(allowedStatuses)
        .map(String::toLowerCase)
        .collect(Collectors.toSet());
    final long waitTillNanoTime = System.nanoTime() + TimeUnit.MINUTES.toNanos(15);
    while (!allowedStatusSet.contains(status.toLowerCase()) && waitTillNanoTime > System.nanoTime()) {
      TimeUnit.MILLISECONDS.sleep(1000);
      String tmpStatus = getDBInstance(instanceId).dbInstanceStatus();
      if (!tmpStatus.equalsIgnoreCase(status)) {
        LOGGER.finest("Instance " + instanceId + " status (waiting): " + tmpStatus);
      }
      status = tmpStatus;
    }
    LOGGER.finest("Instance " + instanceId + " status (after wait): " + status);
  }

  // The first instance in topology should be a writer!
  public List<String> getAuroraInstanceIds(
      DatabaseEngine databaseEngine,
      DatabaseEngineDeployment deployment,
      String connectionUrl,
      String userName,
      String password)
      throws SQLException {

    String retrieveTopologySql;
    switch (deployment) {
      case AURORA:
        switch (databaseEngine) {
          case MYSQL:
            retrieveTopologySql =
                "SELECT SERVER_ID, SESSION_ID FROM information_schema.replica_host_status "
                    + "ORDER BY IF(SESSION_ID = 'MASTER_SESSION_ID', 0, 1)";
            break;
          case PG:
            retrieveTopologySql =
                "SELECT SERVER_ID, SESSION_ID FROM aurora_replica_status() "
                    + "ORDER BY CASE WHEN SESSION_ID = 'MASTER_SESSION_ID' THEN 0 ELSE 1 END";
            break;
          default:
            throw new UnsupportedOperationException(databaseEngine.toString());
        }
        break;
      case RDS_MULTI_AZ_CLUSTER:
        switch (databaseEngine) {
          case MYSQL:

            final String replicaWriterId = getMultiAzMysqlReplicaWriterInstanceId(connectionUrl, userName, password);
            retrieveTopologySql =
                "SELECT SUBSTRING_INDEX(endpoint, '.', 1) as SERVER_ID FROM mysql.rds_topology"
                + " ORDER BY CASE WHEN id = "
                + (replicaWriterId == null ? "@@server_id" : String.format("'%s'", replicaWriterId))
                + " THEN 0 ELSE 1 END, SUBSTRING_INDEX(endpoint, '.', 1)";
            break;
          case PG:
            retrieveTopologySql =
                "SELECT SUBSTRING(endpoint FROM 0 FOR POSITION('.' IN endpoint)) as SERVER_ID"
                + " FROM rds_tools.show_topology()"
                + " ORDER BY CASE WHEN id ="
                + " (SELECT MAX(multi_az_db_cluster_source_dbi_resource_id) FROM"
                + " rds_tools.multi_az_db_cluster_source_dbi_resource_id())"
                  + " THEN 0 ELSE 1 END, endpoint";

            break;
          default:
            throw new UnsupportedOperationException(databaseEngine.toString());
        }
        break;
      case RDS_MULTI_AZ_INSTANCE:
        switch (databaseEngine) {
          case MYSQL:

            retrieveTopologySql =
                "SELECT SUBSTRING_INDEX(endpoint, '.', 1) as SERVER_ID FROM mysql.rds_topology";
            break;
          case PG:
            retrieveTopologySql =
                "SELECT SUBSTRING(endpoint FROM 0 FOR POSITION('.' IN endpoint)) as SERVER_ID"
                    + " FROM rds_tools.show_topology()";

            break;
          default:
            throw new UnsupportedOperationException(databaseEngine.toString());
        }
        break;
      default:
        throw new UnsupportedOperationException(deployment.toString());
    }

    ArrayList<String> auroraInstances = new ArrayList<>();

    try (final Connection conn = DriverManager.getConnection(connectionUrl, userName, password);
        final Statement stmt = conn.createStatement();
        final ResultSet resultSet = stmt.executeQuery(retrieveTopologySql)) {
      while (resultSet.next()) {
        // Get Instance endpoints
        final String hostEndpoint = resultSet.getString("SERVER_ID");
        auroraInstances.add(hostEndpoint);
      }
    }
    return auroraInstances;
  }

  private String getMultiAzMysqlReplicaWriterInstanceId(
      String connectionUrl,
      String userName,
      String password)
      throws SQLException {

    try (final Connection conn = DriverManager.getConnection(connectionUrl, userName, password);
        final Statement stmt = conn.createStatement();
        final ResultSet resultSet = stmt.executeQuery("SHOW REPLICA STATUS")) {
      if (resultSet.next()) {
        return resultSet.getString("Source_Server_id"); // like '1034958454'
      }
      return null;
    }

  }

  public Boolean isDBInstanceWriter(String instanceId) {
    return isDBInstanceWriter(
        TestEnvironment.getCurrent().getInfo().getRdsDbName(), instanceId);
  }

  public Boolean isDBInstanceWriter(String clusterId, String instanceId) {
    return getMatchedDBClusterMember(clusterId, instanceId).isClusterWriter();
  }

  public DBClusterMember getMatchedDBClusterMember(String clusterId, String instanceId) {
    final List<DBClusterMember> matchedMemberList =
        getDBClusterMemberList(clusterId).stream()
            .filter(dbClusterMember -> dbClusterMember.dbInstanceIdentifier().equals(instanceId))
            .collect(Collectors.toList());
    if (matchedMemberList.isEmpty()) {
      throw new RuntimeException(
          "Cannot find cluster member whose db instance identifier is " + instanceId);
    }
    return matchedMemberList.get(0);
  }

  public List<DBClusterMember> getDBClusterMemberList(String clusterId) {
    final DBCluster dbCluster = getDBCluster(clusterId);
    return dbCluster.dbClusterMembers();
  }

  // Attempt to run a query after the instance is down. This initiates the driver failover; the
  // first query after a failover always throws with the expected error message.
  public void assertFirstQueryThrows(Connection connection, Class<? extends SQLException> expectedSQLExceptionClass) {
    assertThrows(
        expectedSQLExceptionClass,
        () -> {
          String instanceId = queryInstanceId(
              TestEnvironment.getCurrent().getInfo().getRequest().getDatabaseEngine(),
              TestEnvironment.getCurrent().getInfo().getRequest().getDatabaseEngineDeployment(),
              connection);
          LOGGER.finest(() -> "Instance ID: " + instanceId);
        });
  }

  public void assertFirstQueryThrows(Statement stmt, Class expectedSQLExceptionClass) {
    assertThrows(
        expectedSQLExceptionClass,
        () -> {
          String instanceId = executeInstanceIdQuery(
              TestEnvironment.getCurrent().getInfo().getRequest().getDatabaseEngine(),
              TestEnvironment.getCurrent().getInfo().getRequest().getDatabaseEngineDeployment(),
              stmt);
          LOGGER.finest(() -> "Instance ID: " + instanceId);
        });
  }

  public void failoverClusterToTarget(String clusterId, @Nullable String targetInstanceId) throws InterruptedException {
    waitUntilClusterHasRightState(clusterId);

    int remainingAttempts = 10;
    while (--remainingAttempts > 0) {
      try {
        FailoverDbClusterResponse response = rdsClient.failoverDBCluster(
            (builder) -> {
              builder.dbClusterIdentifier(clusterId);
              if (!StringUtils.isNullOrEmpty(targetInstanceId)) {
                builder.targetDBInstanceIdentifier(targetInstanceId);
              }
            });
        if (!response.sdkHttpResponse().isSuccessful()) {
          LOGGER.finest(String.format("failoverDBCluster response: %d, %s",
              response.sdkHttpResponse().statusCode(),
              response.sdkHttpResponse().statusText()));
        } else {
          LOGGER.finest("failoverDBCluster request is sent");
          return;
        }
      } catch (final Exception e) {
        LOGGER.finest(String.format("failoverDBCluster request to %s failed: %s", targetInstanceId, e.getMessage()));
        TimeUnit.MILLISECONDS.sleep(1000);
      }
    }
    throw new RuntimeException("Failed to request a cluster failover.");
  }

  public void rebootCluster(String clusterName) throws InterruptedException {
    int remainingAttempts = 5;
    while (--remainingAttempts > 0) {
      try {
        RebootDbClusterResponse response = rdsClient.rebootDBCluster(
            builder -> builder.dbClusterIdentifier(clusterName).build());
        if (!response.sdkHttpResponse().isSuccessful()) {
          LOGGER.finest(String.format("rebootDBCluster response: %d, %s",
              response.sdkHttpResponse().statusCode(),
              response.sdkHttpResponse().statusText()));
        } else {
          LOGGER.finest("rebootDBCluster request is sent");
          return;
        }
      } catch (final Exception e) {
        LOGGER.finest(String.format("rebootDBCluster '%s' cluster request failed: %s", clusterName, e.getMessage()));
        TimeUnit.MILLISECONDS.sleep(1000);
      }
    }
    throw new RuntimeException("Failed to request a cluster reboot.");
  }

  public void rebootInstance(String instanceId) throws InterruptedException {
    int remainingAttempts = 5;
    while (--remainingAttempts > 0) {
      try {
        RebootDbInstanceResponse response = rdsClient.rebootDBInstance(
            builder -> builder.dbInstanceIdentifier(instanceId).build());
        if (!response.sdkHttpResponse().isSuccessful()) {
          LOGGER.finest(String.format("rebootDBInstance for %s response: %d, %s",
              instanceId,
              response.sdkHttpResponse().statusCode(),
              response.sdkHttpResponse().statusText()));
        } else {
          LOGGER.finest("rebootDBInstance for " + instanceId + " request is sent");
          return;
        }
      } catch (final Exception e) {
        LOGGER.finest(String.format("rebootDBInstance '%s' instance request failed: %s", instanceId, e.getMessage()));
        TimeUnit.MILLISECONDS.sleep(1000);
      }
    }
    throw new RuntimeException("Failed to request an instance " + instanceId + " reboot.");
  }

  public String hostToIP(String hostname) {
    return hostToIP(hostname, true);
  }

  public String hostToIP(String hostname, boolean fail) {
    int remainingTries = 5;
    while (remainingTries-- > 0) {
      try {
        final InetAddress inet = InetAddress.getByName(hostname);
        if (inet != null) {
          return inet.getHostAddress();
        }
      } catch (UnknownHostException e) {
        // do nothing
      }

      try {
        TimeUnit.SECONDS.sleep(1);
      } catch (InterruptedException e) {
        throw new RuntimeException(e);
      }
    }

    if (remainingTries == 0 && fail) {
      fail("The IP address of host " + hostname + " could not be determined");
    }

    return null;
  }

  public String getRandomDBClusterReaderInstanceId(String clusterId) {
    final List<DBClusterMember> matchedMemberList =
        getDBClusterMemberList(clusterId).stream()
            .filter(x -> !x.isClusterWriter())
            .collect(Collectors.toList());

    if (matchedMemberList.isEmpty()) {
      fail("Failed to failover cluster - a reader instance could not be found.");
    }

    return matchedMemberList.get(rand.nextInt(matchedMemberList.size())).dbInstanceIdentifier();
  }

  public String getDBClusterWriterInstanceId() {
    return getDBClusterWriterInstanceId(
        TestEnvironment.getCurrent().getInfo().getRdsDbName());
  }

  public String getDBClusterWriterInstanceId(String clusterId) {
    final List<DBClusterMember> matchedMemberList =
        getDBClusterMemberList(clusterId).stream()
            .filter(DBClusterMember::isClusterWriter)
            .collect(Collectors.toList());
    if (matchedMemberList.isEmpty()) {
      throw new RuntimeException(clusterId);
    }
    // Should be only one writer at index 0.
    return matchedMemberList.get(0).dbInstanceIdentifier();
  }

  protected String getInstanceIdSql(DatabaseEngine databaseEngine, DatabaseEngineDeployment deployment) {
    switch (deployment) {
      case AURORA:
      case AURORA_GLOBAL:
        switch (databaseEngine) {
          case MYSQL:
            return "SELECT @@aurora_server_id as id";
          case PG:
            return "SELECT aurora_db_instance_identifier()";
          default:
            throw new UnsupportedOperationException(databaseEngine.toString());
        }
      case RDS_MULTI_AZ_CLUSTER:
      case RDS_MULTI_AZ_INSTANCE:
        switch (databaseEngine) {
          case MYSQL:
            return "SELECT SUBSTRING_INDEX(endpoint, '.', 1) as id FROM mysql.rds_topology WHERE id=@@server_id";
          case PG:
            return "SELECT SUBSTRING(endpoint FROM 0 FOR POSITION('.' IN endpoint)) as id "
                    + "FROM rds_tools.show_topology() "
                    + "WHERE id IN (SELECT dbi_resource_id FROM rds_tools.dbi_resource_id())";
          default:
            throw new UnsupportedOperationException(databaseEngine.toString());
        }
      default:
        throw new UnsupportedOperationException(deployment.toString());
    }
  }

  public String queryInstanceId(Connection connection) throws SQLException {
    return queryInstanceId(
        TestEnvironment.getCurrent().getInfo().getRequest().getDatabaseEngine(),
        TestEnvironment.getCurrent().getInfo().getRequest().getDatabaseEngineDeployment(),
        connection);
  }

  public String queryInstanceId(
      DatabaseEngine databaseEngine, DatabaseEngineDeployment deployment, Connection connection)
      throws SQLException {
    try (final Statement stmt = connection.createStatement()) {
      return executeInstanceIdQuery(databaseEngine, deployment, stmt);
    }
  }

  protected String executeInstanceIdQuery(
      DatabaseEngine databaseEngine, DatabaseEngineDeployment deployment, Statement stmt)
      throws SQLException {
    try (final ResultSet rs = stmt.executeQuery(getInstanceIdSql(databaseEngine, deployment))) {
      if (rs.next()) {
        return rs.getString(1);
      }
    }
    return null;
  }

  public void createUser(Connection conn, String username, String password) throws SQLException {
    DatabaseEngine engine = TestEnvironment.getCurrent().getInfo().getRequest().getDatabaseEngine();
    String dropUserSql = getCreateUserSql(engine, username, password);
    try (Statement stmt = conn.createStatement()) {
      stmt.execute(dropUserSql);
    }
  }

  protected String getCreateUserSql(DatabaseEngine engine, String username, String password) {
    switch (engine) {
      case MYSQL:
        return "CREATE USER " + username + " identified by '" + password + "'";
      case PG:
        return "CREATE USER " + username + " with password '" + password + "'";
      default:
        throw new UnsupportedOperationException(engine.toString());
    }
  }

  public void addAuroraAwsIamUser(
      DatabaseEngine databaseEngine,
      String connectionUrl,
      String userName,
      String password,
      String dbUser,
      String databaseName,
      boolean useRdsTools)
      throws SQLException {

    try (final Connection conn = DriverManager.getConnection(connectionUrl, userName, password);
        final Statement stmt = conn.createStatement()) {

      switch (databaseEngine) {
        case MYSQL:
          stmt.execute("DROP USER IF EXISTS " + dbUser + ";");
          stmt.execute(
              "CREATE USER " + dbUser + " IDENTIFIED WITH AWSAuthenticationPlugin AS 'RDS';");
          if (!StringUtils.isNullOrEmpty(databaseName)) {
            stmt.execute("GRANT ALL PRIVILEGES ON " + databaseName + ".* TO '" + dbUser + "'@'%';");
          } else {
            stmt.execute("GRANT ALL PRIVILEGES ON `%`.* TO '" + dbUser + "'@'%';");
          }

          // BG switchover status needs it.
          stmt.execute("GRANT SELECT ON mysql.* TO '" + dbUser + "'@'%';");
          break;
        case PG:
          stmt.execute("DROP USER IF EXISTS " + dbUser + ";");
          stmt.execute("CREATE USER " + dbUser + ";");
          stmt.execute("GRANT rds_iam TO " + dbUser + ";");
          if (!StringUtils.isNullOrEmpty(databaseName)) {
            stmt.execute("GRANT ALL PRIVILEGES ON DATABASE " + databaseName + " TO " + dbUser + ";");
          }

          if (useRdsTools) {
            // BG switchover status needs it.
            stmt.execute("GRANT USAGE ON SCHEMA rds_tools TO " + dbUser + ";");
            stmt.execute("GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA rds_tools TO " + dbUser + ";");
          }
          break;
        default:
          throw new UnsupportedOperationException(databaseEngine.toString());
      }
    }
  }

  public List<String> getEngineVersions(String engine) {
    final List<String> res = new ArrayList<>();
    final DescribeDbEngineVersionsResponse versions = rdsClient.describeDBEngineVersions(
        DescribeDbEngineVersionsRequest.builder().engine(engine).build()
    );
    for (DBEngineVersion version : versions.dbEngineVersions()) {
      res.add(version.engineVersion());
    }
    return res;
  }

  public String getLatestVersion(String engine) {
    return getEngineVersions(engine).stream()
        .filter(version -> !version.contains("limitless"))
        .max(Comparator.naturalOrder())
        .orElse(null);
  }

  public String getDefaultVersion(String engine) {
    final DescribeDbEngineVersionsResponse versions = rdsClient.describeDBEngineVersions(
        DescribeDbEngineVersionsRequest.builder().defaultOnly(true).engine(engine).build()
    );
    if (!versions.dbEngineVersions().isEmpty()) {
      return versions.dbEngineVersions().get(0).engineVersion();
    }
    throw new RuntimeException("Failed to find default version");
  }

  public static <T> T executeWithTimeout(final Callable<T> callable, long timeoutMs) throws Throwable {
    final ExecutorService executorService = Executors.newSingleThreadExecutor();
    Future<T> future = executorService.submit(callable);
    try {
      return future.get(timeoutMs, TimeUnit.MILLISECONDS);
    } catch (ExecutionException executionException) {
      if (executionException.getCause() != null) {
        throw executionException.getCause();
      }
      throw executionException;
    } catch (TimeoutException timeoutException) {
      future.cancel(true);
      throw new RuntimeException("Task is cancelled after " + timeoutMs + " ms.");
    } finally {
      executorService.shutdownNow();
    }
  }

  public static void executeWithTimeout(final Runnable runnable, long timeoutMs) throws Throwable {
    final ExecutorService executorService = Executors.newSingleThreadExecutor();
    Future<?> future = executorService.submit(runnable);
    try {
      future.get(timeoutMs, TimeUnit.MILLISECONDS);
    } catch (ExecutionException executionException) {
      if (executionException.getCause() != null) {
        throw executionException.getCause();
      }
      throw executionException;
    } catch (TimeoutException timeoutException) {
      future.cancel(true);
      throw new RuntimeException("Task is cancelled after " + timeoutMs + " ms.");
    } finally {
      executorService.shutdownNow();
    }
  }

  public String createBlueGreenDeployment(String name, String sourceArn) {

    final String blueGreenName = "bgd-" + name;

    CreateBlueGreenDeploymentResponse response = null;
    int count = 10;
    while (response == null && count-- > 0) {
      try {
        response = rdsClient.createBlueGreenDeployment(
            CreateBlueGreenDeploymentRequest.builder()
                .blueGreenDeploymentName(blueGreenName)
                .source(sourceArn)
                .tags(this.getTag())
                .build());
      } catch (RdsException ex) {
        if (ex.statusCode() != 500 || count == 0) {
          throw ex;
        }

        LOGGER.finest("Can't send createBlueGreenDeployment request. Wait 1min and try again.");

        try {
          TimeUnit.MINUTES.sleep(1);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new RuntimeException(e);
        }
      }
    }

    if (response == null) {
      throw new RuntimeException("Can't send createBlueGreenDeployment request.");
    }

    if (!response.sdkHttpResponse().isSuccessful()) {
      LOGGER.finest(String.format("createBlueGreenDeployment response: %d, %s",
          response.sdkHttpResponse().statusCode(),
          response.sdkHttpResponse().statusText()));
      throw new RuntimeException(response.sdkHttpResponse().statusText().orElse("Unspecified error."));
    } else {
      LOGGER.finest("createBlueGreenDeployment request is sent");
    }

    String blueGreenId = response.blueGreenDeployment().blueGreenDeploymentIdentifier();

    BlueGreenDeployment blueGreenDeployment = getBlueGreenDeployment(blueGreenId);
    long end = System.nanoTime() + TimeUnit.MINUTES.toNanos(240);
    while ((blueGreenDeployment == null || !blueGreenDeployment.status().equalsIgnoreCase("available"))
        && System.nanoTime() < end) {
      try {
        TimeUnit.SECONDS.sleep(60);
      } catch (InterruptedException e) {
        throw new RuntimeException(e);
      }
      blueGreenDeployment = getBlueGreenDeployment(blueGreenId);
    }

    if (blueGreenDeployment == null || !blueGreenDeployment.status().equalsIgnoreCase("available")) {
      throw new RuntimeException("BlueGreen Deployment " + blueGreenId + " isn't available.");
    }

    return blueGreenId;
  }

  public void waitUntilBlueGreenDeploymentHasRightState(String blueGreenId, String... allowedStatuses) {

    String status = getBlueGreenDeployment(blueGreenId).status();
    LOGGER.finest("BGD status: " + status + ", waiting for status: " + String.join(", ", allowedStatuses));
    final Set<String> allowedStatusSet = Arrays.stream(allowedStatuses)
        .map(String::toLowerCase)
        .collect(Collectors.toSet());
    final long waitTillNanoTime = System.nanoTime() + TimeUnit.MINUTES.toNanos(15);
    while (!allowedStatusSet.contains(status.toLowerCase()) && waitTillNanoTime > System.nanoTime()) {
      try {
        TimeUnit.MILLISECONDS.sleep(1000);
      } catch (InterruptedException ex) {
        throw new RuntimeException(ex);
      }
      String tmpStatus = getBlueGreenDeployment(blueGreenId).status();
      if (!tmpStatus.equalsIgnoreCase(status)) {
        LOGGER.finest("BGD status (waiting): " + tmpStatus);
      }
      status = tmpStatus;
    }
    LOGGER.finest("BGD status (after wait): " + status);

    if (!allowedStatusSet.contains(status.toLowerCase())) {
      throw new RuntimeException("BlueGreen Deployment " + blueGreenId + " has wrong status.");
    }
  }

  public void switchoverBlueGreenDeployment(String blueGreenId) {
    SwitchoverBlueGreenDeploymentResponse response = rdsClient.switchoverBlueGreenDeployment(
        SwitchoverBlueGreenDeploymentRequest.builder()
            .blueGreenDeploymentIdentifier(blueGreenId)
            .build());

    if (!response.sdkHttpResponse().isSuccessful()) {
      LOGGER.finest(String.format("switchoverBlueGreenDeployment response: %d, %s",
          response.sdkHttpResponse().statusCode(),
          response.sdkHttpResponse().statusText()));
      throw new RuntimeException(response.sdkHttpResponse().statusText().orElse("Unspecified error."));
    } else {
      LOGGER.finest("switchoverBlueGreenDeployment request is sent");
    }
  }

  public boolean doesBlueGreenDeploymentExist(String blueGreenId) {
    try {
      DescribeBlueGreenDeploymentsResponse response = rdsClient.describeBlueGreenDeployments(
          builder -> builder.blueGreenDeploymentIdentifier(blueGreenId));
      return response.blueGreenDeployments() != null && !response.blueGreenDeployments().isEmpty();
    } catch (BlueGreenDeploymentNotFoundException ex) {
      LOGGER.finest("blueGreenDeployments not found");
      return false;
    }
  }

  public BlueGreenDeployment getBlueGreenDeployment(String blueGreenId) {
    try {
      DescribeBlueGreenDeploymentsResponse response = rdsClient.describeBlueGreenDeployments(
          builder -> builder.blueGreenDeploymentIdentifier(blueGreenId));
      if (response.hasBlueGreenDeployments()) {
        return response.blueGreenDeployments().get(0);
      }
      return null;
    } catch (BlueGreenDeploymentNotFoundException ex) {
      return null;
    }
  }

  public BlueGreenDeployment getBlueGreenDeploymentBySource(String sourceArn) {
    try {
      DescribeBlueGreenDeploymentsResponse response = rdsClient.describeBlueGreenDeployments(
          builder -> builder.filters(f -> f.name("source").values(sourceArn)));
      if (!response.blueGreenDeployments().isEmpty()) {
        return response.blueGreenDeployments().get(0);
      }
      return null;
    } catch (BlueGreenDeploymentNotFoundException ex) {
      return null;
    }
  }

  public void deleteBlueGreenDeployment(String blueGreenId, boolean waitForCompletion) {

    if (!doesBlueGreenDeploymentExist(blueGreenId)) {
      return;
    }

    waitUntilBlueGreenDeploymentHasRightState(blueGreenId, "available", "switchover_completed");

    DeleteBlueGreenDeploymentResponse response = rdsClient.deleteBlueGreenDeployment(
        DeleteBlueGreenDeploymentRequest.builder()
            .blueGreenDeploymentIdentifier(blueGreenId)
            .build());

    if (!response.sdkHttpResponse().isSuccessful()) {
      LOGGER.finest(String.format("deleteBlueGreenDeployment response: %d, %s",
          response.sdkHttpResponse().statusCode(),
          response.sdkHttpResponse().statusText()));
      throw new RuntimeException(response.sdkHttpResponse().statusText().orElse("Unspecified error."));
    } else {
      LOGGER.finest("deleteBlueGreenDeployment request is sent");
    }

    if (waitForCompletion) {
      long endTimeNano = System.nanoTime() + TimeUnit.MINUTES.toNanos(120);
      while (doesBlueGreenDeploymentExist(blueGreenId) && endTimeNano > System.nanoTime()) {
        try {
          TimeUnit.MINUTES.sleep(1);
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          return;
        }
      }

      if (doesBlueGreenDeploymentExist(blueGreenId)) {
        throw new RuntimeException(
            "Unable to delete Blue/Green Deployment after waiting for 120 minutes");
      }
    }
  }

  /**
   * Returns the ARN of a regional cluster, which is how every global-cluster operation identifies
   * its members.
   *
   * @param clusterId the regional cluster identifier
   * @return the cluster ARN
   */
  public String getClusterArn(final String clusterId) {
    DBCluster cluster = getClusterInfo(clusterId);
    if (cluster == null) {
      throw new RuntimeException("Cluster not found: " + clusterId);
    }
    return cluster.dbClusterArn();
  }

  /**
   * Promotes an existing regional cluster into a new Aurora global cluster, making it the global
   * cluster's writer member.
   *
   * <p>Sends no engine, engine version, database name or encryption setting: RDS rejects any of
   * them alongside a source cluster, because it takes all four from that cluster.
   *
   * @param globalClusterId   the global cluster identifier to create
   * @param sourceClusterArn  the ARN of the regional cluster to promote
   */
  public void createGlobalCluster(String globalClusterId, String sourceClusterArn) {
    rdsClient.createGlobalCluster(
        CreateGlobalClusterRequest.builder()
            .globalClusterIdentifier(globalClusterId)
            .sourceDBClusterIdentifier(sourceClusterArn)
            .build());
  }

  public boolean doesGlobalClusterExist(final String globalClusterId) {
    return describeGlobalCluster(globalClusterId) != null;
  }

  /**
   * Returns the global cluster, or null when it does not exist.
   *
   * @param globalClusterId the global cluster identifier
   * @return the global cluster, or null
   */
  public @Nullable GlobalCluster describeGlobalCluster(final String globalClusterId) {
    try {
      DescribeGlobalClustersResponse response =
          rdsClient.describeGlobalClusters(
              DescribeGlobalClustersRequest.builder()
                  .globalClusterIdentifier(globalClusterId)
                  .build());
      return response.globalClusters().isEmpty() ? null : response.globalClusters().get(0);
    } catch (GlobalClusterNotFoundException ex) {
      return null;
    }
  }

  /**
   * Waits until the global cluster reports {@code available}.
   *
   * @param globalClusterId the global cluster identifier
   * @param timeoutMinutes  how long to wait
   */
  public void waitUntilGlobalClusterAvailable(String globalClusterId, int timeoutMinutes)
      throws InterruptedException {
    final long waitTillNanoTime = System.nanoTime() + TimeUnit.MINUTES.toNanos(timeoutMinutes);
    while (System.nanoTime() < waitTillNanoTime) {
      GlobalCluster globalCluster = describeGlobalCluster(globalClusterId);
      if (globalCluster != null && "available".equalsIgnoreCase(globalCluster.status())) {
        LOGGER.finest("Global cluster " + globalClusterId + " is available");
        return;
      }
      LOGGER.finest("Global cluster status (waiting): "
          + (globalCluster == null ? "not found" : globalCluster.status()));
      TimeUnit.SECONDS.sleep(15);
    }
    throw new RuntimeException("Global cluster " + globalClusterId
        + " did not become available within " + timeoutMinutes + " minutes.");
  }

  /**
   * Returns the global cluster's own endpoint, which resolves to whichever region currently holds
   * the writer.
   *
   * @param globalClusterId the global cluster identifier
   * @return the endpoint, or null when this global cluster published none
   */
  public @Nullable String getGlobalClusterEndpoint(final String globalClusterId) {
    GlobalCluster globalCluster = describeGlobalCluster(globalClusterId);
    return globalCluster == null ? null : globalCluster.endpoint();
  }

  /**
   * Creates a secondary-region member of an existing global cluster, plus its instances.
   *
   * <p>Must be called on a utility bound to the secondary region, since {@code CreateDBCluster}
   * is regional. No master credentials are passed: a secondary member inherits them from the
   * global cluster and rejects its own.
   *
   * @param secondaryClusterId the cluster identifier to create in this utility's region
   * @param globalClusterId    the global cluster to join
   * @param engine             the engine, which must match the global cluster's
   * @param engineVersion      the engine version, which must match the global cluster's
   * @param instanceClass      the instance class for the cluster's instances
   * @param numInstances       how many instances to create
   * @throws InterruptedException if the instances do not come up in time
   */
  public void createSecondaryCluster(
      String secondaryClusterId,
      String globalClusterId,
      String engine,
      String engineVersion,
      String instanceClass,
      int numInstances)
      throws InterruptedException {
    rdsClient.createDBCluster(
        CreateDbClusterRequest.builder()
            .dbClusterIdentifier(secondaryClusterId)
            .globalClusterIdentifier(globalClusterId)
            .engine(engine)
            .engineVersion(engineVersion)
            .enableIAMDatabaseAuthentication(true)
            .storageEncrypted(true)
            // A cross-region member of an encrypted global cluster needs a key in its own region;
            // the source cluster's key is not reachable from here.
            .kmsKeyId("alias/aws/rds")
            .tags(this.getTag())
            .build());

    for (int i = 1; i <= numInstances; i++) {
      rdsClient.createDBInstance(
          CreateDbInstanceRequest.builder()
              .dbClusterIdentifier(secondaryClusterId)
              .dbInstanceIdentifier(secondaryClusterId + "-" + i)
              .dbInstanceClass(instanceClass)
              .engine(engine)
              .engineVersion(engineVersion)
              .publiclyAccessible(true)
              .tags(this.getTag())
              .build());
    }

    final RdsWaiter waiter = rdsClient.waiter();
    WaiterResponse<DescribeDbInstancesResponse> waiterResponse =
        waiter.waitUntilDBInstanceAvailable(
            (requestBuilder) ->
                requestBuilder.filters(
                    Filter.builder().name("db-cluster-id").values(secondaryClusterId).build()),
            (configurationBuilder) ->
                configurationBuilder.maxAttempts(480).waitTimeout(Duration.ofMinutes(240)));

    if (waiterResponse.matched().exception().isPresent()) {
      throw new InterruptedException(
          "Secondary cluster " + secondaryClusterId + " instances did not become available.");
    }
  }

  /**
   * Detaches a regional cluster from its global cluster, leaving it standalone.
   *
   * <p>Required before either can be deleted: RDS refuses to delete a global cluster that still
   * has members, and refuses to delete a member while the global cluster holds it.
   *
   * @param globalClusterId the global cluster identifier
   * @param clusterArn      the ARN of the member to detach
   */
  public void removeClusterFromGlobalCluster(String globalClusterId, String clusterArn) {
    try {
      rdsClient.removeFromGlobalCluster(
          RemoveFromGlobalClusterRequest.builder()
              .globalClusterIdentifier(globalClusterId)
              .dbClusterIdentifier(clusterArn)
              .build());
    } catch (GlobalClusterNotFoundException | DbClusterNotFoundException ex) {
      // Already gone; nothing to detach.
    }
  }

  /**
   * Waits until {@code clusterArn} is no longer a member of the global cluster.
   *
   * <p>{@code RemoveFromGlobalCluster} returns before the membership change is visible, and RDS
   * refuses to delete a cluster it still considers attached. The global cluster's member list is
   * the authoritative signal: the member cluster's own status stays {@code available} throughout
   * the detach.
   *
   * @param globalClusterId the global cluster identifier
   * @param clusterArn      the ARN of the member being detached
   * @param timeoutMinutes  how long to wait
   * @return true once the member is gone, false if it was still attached at the deadline
   */
  public boolean waitUntilClusterDetached(
      String globalClusterId, String clusterArn, int timeoutMinutes) throws InterruptedException {
    final long waitTillNanoTime = System.nanoTime() + TimeUnit.MINUTES.toNanos(timeoutMinutes);
    while (System.nanoTime() < waitTillNanoTime) {
      GlobalCluster globalCluster = describeGlobalCluster(globalClusterId);
      if (globalCluster == null) {
        return true;
      }
      boolean stillAttached = false;
      for (GlobalClusterMember member : globalCluster.globalClusterMembers()) {
        if (clusterArn.equals(member.dbClusterArn())) {
          stillAttached = true;
          break;
        }
      }
      if (!stillAttached) {
        LOGGER.finest("Cluster " + clusterArn + " is no longer a member of " + globalClusterId);
        return true;
      }
      TimeUnit.SECONDS.sleep(5);
    }
    LOGGER.warning("Cluster " + clusterArn + " was still a member of " + globalClusterId
        + " after " + timeoutMinutes + " minutes; the deletions that follow will likely fail.");
    return false;
  }

  /**
   * Deletes an empty global cluster. Detach every member first.
   *
   * @param globalClusterId the global cluster identifier
   */
  public void deleteGlobalCluster(String globalClusterId) {
    try {
      rdsClient.deleteGlobalCluster(
          DeleteGlobalClusterRequest.builder()
              .globalClusterIdentifier(globalClusterId)
              .build());
    } catch (GlobalClusterNotFoundException ex) {
      // Already gone.
    }
  }

  private Tag getTag() {
    ZoneId zoneId = ZoneId.of("America/Los_Angeles");
    ZonedDateTime zdt = Instant.now().atZone(zoneId);
    String timeStr = zdt.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss zzz"));
    return Tag.builder()
        .key("env").value("test-runner")
        .key("created").value(timeStr)
        .build();
  }
}
