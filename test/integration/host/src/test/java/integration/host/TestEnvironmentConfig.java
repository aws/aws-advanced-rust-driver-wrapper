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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import integration.host.TestEnvironmentProvider.EnvPreCreateInfo;
import integration.host.util.AuroraTestUtility;
import integration.host.util.ContainerHelper;
import java.io.IOException;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

import integration.host.util.StringUtils;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.ToxiproxyContainer;
import org.apache.commons.lang3.NotImplementedException;
import software.amazon.awssdk.services.rds.model.BlueGreenDeployment;
import software.amazon.awssdk.services.rds.model.DBCluster;
import software.amazon.awssdk.services.rds.model.DBInstance;

public class TestEnvironmentConfig implements AutoCloseable {

  private static final Logger LOGGER = Logger.getLogger(TestEnvironmentConfig.class.getName());
  private static final int NUM_OR_ENV_PRE_CREATE = 1; // create this number of environments in advance

  private static final ExecutorService envPreCreateExecutor = Executors.newCachedThreadPool();

  private static final String DATABASE_CONTAINER_NAME_PREFIX = "database-container-";
  private static final String TEST_CONTAINER_NAME = "test-container";
  private static final String TELEMETRY_XRAY_CONTAINER_NAME = "xray-daemon";
  private static final String TELEMETRY_OTLP_CONTAINER_NAME = "otlp-daemon";
  private static final String PROXIED_DOMAIN_NAME_SUFFIX = ".proxied";
  // Prefix that turns the RDS domain into an RDS-Proxy-shaped hostname, e.g.
  // "test-proxy.proxy-XYZ.us-west-2.rds.amazonaws.com". Must match the prefix the
  // Rust failover test uses to rebuild this name.
  private static final String RDS_PROXY_SHAPED_ALIAS_PREFIX = "test-proxy.proxy-";
  protected static final int PROXY_CONTROL_PORT = 8474;
  protected static final int PROXY_PORT = 8666;

  private static final TestEnvironmentConfiguration config = new TestEnvironmentConfiguration();
  private static final boolean USE_OTLP_CONTAINER_FOR_TRACES = true;

  private static final AtomicInteger ipAddressUsageRefCount = new AtomicInteger(0);

  private final TestEnvironmentInfo info =
      new TestEnvironmentInfo(); // only this info is passed to test container

  // The following variables are local to host portion of test environment. They are not shared with a
  // test container.

  private int numOfInstances;
  private boolean reuseDb;
  private String rdsDbName; // "cluster-mysql", "instance-name", "rds-multi-az-cluster-name"
  private String rdsDbDomain; // "XYZ.us-west-2.rds.amazonaws.com"
  private String rdsEndpoint; // optional RDS API endpoint override

  private String awsAccessKeyId;
  private String awsSecretAccessKey;
  private String awsSessionToken;

  private GenericContainer<?> testContainer;
  private final ArrayList<GenericContainer<?>> databaseContainers = new ArrayList<>();
  private ArrayList<ToxiproxyContainer> proxyContainers;
  private GenericContainer<?> telemetryXRayContainer;
  private GenericContainer<?> telemetryOtlpContainer;

  private String runnerIP;

  private final Network network = Network.newNetwork();

  private AuroraTestUtility auroraUtil;

  // The secondary region of an AURORA_GLOBAL environment, and a utility bound to it; null for
  // every other deployment. Separate because RDS and EC2 clients are built per region.
  private AuroraTestUtility secondaryAuroraUtil;
  private String secondaryRdsDbName;
  private String secondaryRdsDbDomain;

  private TestEnvironmentConfig(TestEnvironmentRequest request) {
    this.info.setRequest(request);
  }

  public static TestEnvironmentConfig build(TestEnvironmentRequest request) throws IOException, URISyntaxException {

    LOGGER.finest("Building test env: " + request.getEnvPreCreateIndex());
    preCreateEnvironment(request.getEnvPreCreateIndex());

    TestEnvironmentConfig env;

    DatabaseEngineDeployment deployment = request.getDatabaseEngineDeployment();
    switch (deployment) {
      case DOCKER:
        env = new TestEnvironmentConfig(request);
        initDatabaseParams(env);
        createDatabaseContainers(env);

        if (request.getFeatures().contains(TestEnvironmentFeatures.IAM)) {
          throw new UnsupportedOperationException(TestEnvironmentFeatures.IAM.toString());
        }

        if (request.getFeatures().contains(TestEnvironmentFeatures.FAILOVER_SUPPORTED)) {
          throw new UnsupportedOperationException(
              TestEnvironmentFeatures.FAILOVER_SUPPORTED.toString());
        }

        if (request.getFeatures().contains(TestEnvironmentFeatures.BLUE_GREEN_DEPLOYMENT)) {
          throw new UnsupportedOperationException(
              TestEnvironmentFeatures.BLUE_GREEN_DEPLOYMENT.toString());
        }
        break;
      case AURORA:
      case AURORA_GLOBAL:
      case RDS_MULTI_AZ_CLUSTER:
      case RDS_MULTI_AZ_INSTANCE:

        env = createAuroraOrMultiAzEnvironment(request);

        if (request.getFeatures().contains(TestEnvironmentFeatures.BLUE_GREEN_DEPLOYMENT)) {
          createBlueGreenDeployment(env);
        }

        break;
      default:
        throw new NotImplementedException(request.getDatabaseEngineDeployment().toString());
    }

    if (request.getFeatures().contains(TestEnvironmentFeatures.NETWORK_OUTAGES_ENABLED)) {
      createProxyContainers(env);
    }

    if (!USE_OTLP_CONTAINER_FOR_TRACES
        && request.getFeatures().contains(TestEnvironmentFeatures.TELEMETRY_TRACES_ENABLED)) {
      createTelemetryXRayContainer(env);
    }

    if ((USE_OTLP_CONTAINER_FOR_TRACES
        && request.getFeatures().contains(TestEnvironmentFeatures.TELEMETRY_TRACES_ENABLED))
        || request.getFeatures().contains(TestEnvironmentFeatures.TELEMETRY_METRICS_ENABLED)) {
      createTelemetryOtlpContainer(env);
    }

    createTestContainer(env);

    return env;
  }

  private static void authorizeRunnerIpAddress(TestEnvironmentConfig env) {
    DatabaseEngineDeployment deployment = env.info.getRequest().getDatabaseEngineDeployment();
    if (deployment == DatabaseEngineDeployment.AURORA
        || deployment == DatabaseEngineDeployment.AURORA_GLOBAL
        || deployment == DatabaseEngineDeployment.RDS
        || deployment == DatabaseEngineDeployment.RDS_MULTI_AZ_INSTANCE
        || deployment == DatabaseEngineDeployment.RDS_MULTI_AZ_CLUSTER) {
      // These environment require creating external database cluster that should be publicly available.
      // Corresponding AWS Security Groups should be configured and the test task runner IP address
      // should be whitelisted.

      if (env.info.getRequest().getFeatures().contains(TestEnvironmentFeatures.AWS_CREDENTIALS_ENABLED)) {
        if (ipAddressUsageRefCount.incrementAndGet() == 1) {
          authorizeIP(env);
        } else {
          LOGGER.finest("IP usage count: " + ipAddressUsageRefCount.get());
        }
      }
    }
  }

  private static TestEnvironmentConfig createAuroraOrMultiAzEnvironment(TestEnvironmentRequest request) {

    EnvPreCreateInfo preCreateInfo =
        TestEnvironmentProvider.preCreateInfos.get(request.getEnvPreCreateIndex());

    if (preCreateInfo.envPreCreateFuture != null) {
      /*
       This environment has being created in advance.
       We need to wait for results and apply details of newly created environment to the current
       environment.
      */
      Object result;
      try {
        // Effectively waits till the future completes and returns results.
        final long startTime = System.nanoTime();
        result = preCreateInfo.envPreCreateFuture.get();
        final long duration = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - startTime);
        LOGGER.finest(() ->
            String.format("Additional wait time for test environment to be ready (pre-create): %d sec", duration));
      } catch (ExecutionException | InterruptedException ex) {
        throw new RuntimeException("Test environment create error.", ex);
      }

      preCreateInfo.envPreCreateFuture = null;

      if (result == null) {
        throw new RuntimeException("Test environment create error. Results are empty.");
      }
      if (result instanceof Exception) {
        throw new RuntimeException((Exception) result);
      }
      if (result instanceof TestEnvironmentConfig) {
        TestEnvironmentConfig resultTestEnvironment = (TestEnvironmentConfig) result;
        final DatabaseEngineDeployment deployment =
            resultTestEnvironment.info.getRequest().getDatabaseEngineDeployment();
        if (deployment == DatabaseEngineDeployment.AURORA
            || deployment == DatabaseEngineDeployment.RDS_MULTI_AZ_CLUSTER) {
          LOGGER.finer(() -> String.format("Use pre-created DB cluster: %s.cluster-%s",
              resultTestEnvironment.rdsDbName, resultTestEnvironment.rdsDbDomain));
        } else {
          LOGGER.finer(() -> String.format("Use pre-created DB : %s.%s",
              resultTestEnvironment.rdsDbName, resultTestEnvironment.rdsDbDomain));
        }

        return resultTestEnvironment;
      }
      throw new RuntimeException(
          "Test environment create error. Unrecognized result type: " + result.getClass().getName());

    } else {
      TestEnvironmentConfig env = new TestEnvironmentConfig(request);
      initRandomBase(env);
      initDatabaseParams(env);
      initAwsCredentials(env);

      switch (request.getDatabaseEngineDeployment()) {
        case RDS_MULTI_AZ_INSTANCE:
          initEnv(env);
          authorizeRunnerIpAddress(env);
          createMultiAzInstance(env);
          configureIamAccess(env);
          break;
        case RDS_MULTI_AZ_CLUSTER:
          initEnv(env);
          authorizeRunnerIpAddress(env);
          createDbCluster(env);
          configureIamAccess(env);
          break;
        case AURORA:
          initEnv(env);
          authorizeRunnerIpAddress(env);

          if (!env.reuseDb
              && env.info.getRequest().getFeatures().contains(TestEnvironmentFeatures.BLUE_GREEN_DEPLOYMENT)) {
            createCustomClusterParameterGroup(env);
          }
          createDbCluster(env);
          configureIamAccess(env);
          break;
        case AURORA_GLOBAL:
          initEnv(env);
          initSecondaryRegion(env);
          // Both regions: the secondary region's security group is a separate resource, and a
          // region that does not allow the runner provisions healthily then times out.
          authorizeRunnerIpAddress(env);
          // This method must delete what it created if it throws: try-with-resources never binds
          // the environment on failure, so close() never runs and nothing else cleans up.
          boolean provisioned = false;
          try {
            createDbCluster(env);
            // Granted on the primary writer and reaching the secondary by replication, so it
            // must run before the second region exists: a secondary cluster is read-only.
            configureIamAccess(env);
            createGlobalDatabase(env);
            provisioned = true;
          } finally {
            if (!provisioned) {
              abortGlobalProvisioning(env);
            }
          }
          break;
        default:
          throw new NotImplementedException(request.getDatabaseEngineDeployment().toString());
      }

      return env;
    }

  }

  private static void createBlueGreenDeployment(TestEnvironmentConfig env) {

    if (env.info.getRequest().getDatabaseEngineDeployment() == DatabaseEngineDeployment.AURORA) {
      DBCluster clusterInfo = env.auroraUtil.getClusterInfo(env.rdsDbName);
      if (env.reuseDb) {
        BlueGreenDeployment bgDeployment = env.auroraUtil.getBlueGreenDeploymentBySource(clusterInfo.dbClusterArn());
        if (bgDeployment != null) {
          env.info.setBlueGreenDeploymentId(bgDeployment.blueGreenDeploymentIdentifier());
          waitForBlueGreenClustersHaveRightState(env, bgDeployment);
          return;
        }
      }

      // otherwise, create a new BG deployment
      final String blueGreenId = env.auroraUtil.createBlueGreenDeployment(
          env.rdsDbName, clusterInfo.dbClusterArn());
      env.info.setBlueGreenDeploymentId(blueGreenId);

      BlueGreenDeployment bgDeployment = env.auroraUtil.getBlueGreenDeployment(blueGreenId);
      if (bgDeployment != null) {
        waitForBlueGreenClustersHaveRightState(env, bgDeployment);
      }

    } else if (env.info.getRequest().getDatabaseEngineDeployment() == DatabaseEngineDeployment.RDS_MULTI_AZ_INSTANCE) {
      DBInstance instanceInfo = env.auroraUtil.getRdsInstanceInfo(env.rdsDbName);
      if (env.reuseDb) {
        BlueGreenDeployment bgDeployment = env.auroraUtil.getBlueGreenDeploymentBySource(instanceInfo.dbInstanceArn());
        if (bgDeployment != null) {
          env.info.setBlueGreenDeploymentId(bgDeployment.blueGreenDeploymentIdentifier());
          waitForBlueGreenInstancesHaveRightState(env, bgDeployment);
          return;
        }
      }

      // otherwise, create a new BG deployment
      final String blueGreenId = env.auroraUtil.createBlueGreenDeployment(
          env.rdsDbName, instanceInfo.dbInstanceArn());
      env.info.setBlueGreenDeploymentId(blueGreenId);

      BlueGreenDeployment bgDeployment = env.auroraUtil.getBlueGreenDeployment(blueGreenId);
      if (bgDeployment != null) {
        waitForBlueGreenInstancesHaveRightState(env, bgDeployment);
      }

    } else {
      LOGGER.warning("BG Deployments are supported for RDS MultiAz Instances and Aurora clusters only."
          + " Proceed without creating BG Deployment.");
    }
  }

  private static void waitForBlueGreenClustersHaveRightState(TestEnvironmentConfig env, BlueGreenDeployment bgDeployment) {

    DBCluster blueClusterInfo = env.auroraUtil.getClusterByArn(bgDeployment.source());
    if (blueClusterInfo != null) {
      try {
        env.auroraUtil.waitUntilClusterHasRightState(blueClusterInfo.dbClusterIdentifier());
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(ex);
      }
    }

    DBCluster greenClusterInfo = env.auroraUtil.getClusterByArn(bgDeployment.target());
    if (greenClusterInfo != null) {
      try {
        env.auroraUtil.waitUntilClusterHasRightState(greenClusterInfo.dbClusterIdentifier());
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(ex);
      }
    }
  }

  private static void waitForBlueGreenInstancesHaveRightState(TestEnvironmentConfig env, BlueGreenDeployment bgDeployment) {

    DBInstance blueInstanceInfo = env.auroraUtil.getRdsInstanceInfoByArn(bgDeployment.source());
    if (blueInstanceInfo != null) {
      try {
        env.auroraUtil.waitUntilInstanceHasRightState(
            blueInstanceInfo.dbInstanceIdentifier(), "available");
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(ex);
      }
    }

    DBInstance greenInstanceInfo = env.auroraUtil.getRdsInstanceInfoByArn(bgDeployment.target());
    if (greenInstanceInfo != null) {
      try {
        env.auroraUtil.waitUntilInstanceHasRightState(
            greenInstanceInfo.dbInstanceIdentifier(), "available");
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(ex);
      }
    }
  }

  private static void createCustomClusterParameterGroup(TestEnvironmentConfig env) {
    String groupName = String.format("test-cpg-%s", env.info.getRandomBase());
    String engine = getDbEngine(env.info.getRequest());
    String engineVersion = getDbEngineVersion(engine, env);
    env.auroraUtil.createCustomClusterParameterGroup(
        groupName, engine, engineVersion, env.info.getRequest().getDatabaseEngine());
    env.info.setClusterParameterGroupName(groupName);
  }

  private static void createDatabaseContainers(TestEnvironmentConfig env) {
    ContainerHelper containerHelper = new ContainerHelper();

    switch (env.info.getRequest().getDatabaseInstances()) {
      case SINGLE_INSTANCE:
        env.numOfInstances = 1;
        break;
      case MULTI_INSTANCE:
        env.numOfInstances = env.info.getRequest().getNumOfInstances();
        if (env.numOfInstances < 1 || env.numOfInstances > 15) {
          LOGGER.warning(
              env.numOfInstances + " instances were requested but the requested number must be "
                  + "between 1 and 15. 5 instances will be used as a default.");
          env.numOfInstances = 5;
        }
        break;
      default:
        throw new NotImplementedException(env.info.getRequest().getDatabaseInstances().toString());
    }

    switch (env.info.getRequest().getDatabaseEngine()) {
      case MYSQL:
        for (int i = 1; i <= env.numOfInstances; i++) {
          env.databaseContainers.add(
              containerHelper.createMysqlContainer(
                  env.network,
                  DATABASE_CONTAINER_NAME_PREFIX + i,
                  env.info.getDatabaseInfo().getDefaultDbName(),
                  env.info.getDatabaseInfo().getUsername(),
                  env.info.getDatabaseInfo().getPassword()));
          env.databaseContainers.get(i - 1).start();

          env.info
              .getDatabaseInfo()
              .getInstances()
              .add(
                  new TestInstanceInfo(
                      DATABASE_CONTAINER_NAME_PREFIX + i,
                      DATABASE_CONTAINER_NAME_PREFIX + i,
                      3306));
        }
        break;

      case PG:
        for (int i = 1; i <= env.numOfInstances; i++) {
          env.databaseContainers.add(
              containerHelper.createPostgresContainer(
                  env.network,
                  DATABASE_CONTAINER_NAME_PREFIX + i,
                  env.info.getDatabaseInfo().getDefaultDbName(),
                  env.info.getDatabaseInfo().getUsername(),
                  env.info.getDatabaseInfo().getPassword()));
          env.databaseContainers.get(i - 1).start();

          env.info
              .getDatabaseInfo()
              .getInstances()
              .add(
                  new TestInstanceInfo(
                      DATABASE_CONTAINER_NAME_PREFIX + i,
                      DATABASE_CONTAINER_NAME_PREFIX + i,
                      5432));
        }
        break;

      default:
        throw new NotImplementedException(env.info.getRequest().getDatabaseEngine().toString());
    }
  }

  private static void createDbCluster(TestEnvironmentConfig env) {

    switch (env.info.getRequest().getDatabaseInstances()) {
      case SINGLE_INSTANCE:
        initAwsCredentials(env);
        env.numOfInstances = 1;
        createDbCluster(env, 1);
        break;
      case MULTI_INSTANCE:
        initAwsCredentials(env);

        env.numOfInstances = env.info.getRequest().getNumOfInstances();
        if (env.info.getRequest().getDatabaseEngineDeployment() == DatabaseEngineDeployment.AURORA) {
          if (env.numOfInstances < 1 || env.numOfInstances > 15) {
            LOGGER.warning(
                env.numOfInstances + " instances were requested but the requested number must be "
                    + "between 1 and 15. 5 instances will be used as a default.");
            env.numOfInstances = 5;
          }
        }
        if (env.info.getRequest().getDatabaseEngineDeployment() == DatabaseEngineDeployment.RDS_MULTI_AZ_CLUSTER) {
          if (env.numOfInstances != 3) {
            LOGGER.warning(
                env.numOfInstances + " instances were requested but the requested number must be 3. "
                    + "3 instances will be used as a default.");
            env.numOfInstances = 3;
          }
        }

        createDbCluster(env, env.numOfInstances);
        break;
      default:
        throw new NotImplementedException(env.info.getRequest().getDatabaseEngine().toString());
    }
  }

  private static void createDbCluster(TestEnvironmentConfig env, int numOfInstances) {

    if (env.reuseDb) {
      if (StringUtils.isNullOrEmpty(env.rdsDbDomain)) {
        throw new RuntimeException("Environment variable RDS_DB_DOMAIN is required.");
      }
      if (StringUtils.isNullOrEmpty(env.rdsDbName)) {
        throw new RuntimeException("Environment variable RDS_DB_NAME is required.");
      }

      if (!env.auroraUtil.doesClusterExist(env.rdsDbName)) {
        throw new RuntimeException(
            "It's requested to reuse existing DB cluster but it doesn't exist: "
                + env.rdsDbName
                + ".cluster-"
                + env.rdsDbDomain);
      }
      LOGGER.finer(
          "Reuse existing cluster " + env.rdsDbName + ".cluster-" + env.rdsDbDomain);

      DBCluster clusterInfo = env.auroraUtil.getClusterInfo(env.rdsDbName);

      DatabaseEngine existingClusterDatabaseEngine = env.auroraUtil.getClusterEngine(clusterInfo);
      if (existingClusterDatabaseEngine != env.info.getRequest().getDatabaseEngine()) {
        throw new RuntimeException(
            "Existing cluster is "
                + existingClusterDatabaseEngine
                + " cluster. "
                + env.info.getRequest().getDatabaseEngine()
                + " is expected.");
      }

      env.info.setDatabaseEngine(clusterInfo.engine());
      env.info.setDatabaseEngineVersion(clusterInfo.engineVersion());
    } else {
      if (StringUtils.isNullOrEmpty(env.rdsDbName)) {
        int remainingTries = 5;
        boolean clusterExists = false;
        while (remainingTries-- > 0) {
          env.rdsDbName = getRandomName(env);
          if (env.auroraUtil.doesClusterExist(env.rdsDbName)) {
            clusterExists = true;
            env.info.setRandomBase(null);
            initRandomBase(env);
            LOGGER.finest("Cluster " + env.rdsDbName + " already exists. Pick up another name.");
          } else {
            clusterExists = false;
            LOGGER.finer("Cluster to create: " + env.rdsDbName);
            break;
          }
        }
        if (clusterExists) {
          throw new RuntimeException("Can't pick up a cluster name.");
        }
      }

      try {
        String engine = getDbEngine(env.info.getRequest());
        String engineVersion = getDbEngineVersion(engine, env);
        if (StringUtils.isNullOrEmpty(engineVersion)) {
          throw new RuntimeException("Failed to get engine version.");
        }
        String instanceClass = env.auroraUtil.getDbInstanceClass(env.info.getRequest());

        LOGGER.finer("Using " + engine + " " + engineVersion);

        env.auroraUtil.createCluster(
            env.info.getDatabaseInfo().getUsername(),
            env.info.getDatabaseInfo().getPassword(),
            env.info.getDatabaseInfo().getDefaultDbName(),
            env.rdsDbName,
            env.info.getRequest().getDatabaseEngineDeployment(),
            env.info.getRegion(),
            engine,
            instanceClass,
            engineVersion,
            env.info.getClusterParameterGroupName(),
            numOfInstances);

        List<DBInstance> dbInstances = env.auroraUtil.getDBInstances(env.rdsDbName);
        if (dbInstances.isEmpty()) {
          throw new RuntimeException("Failed to get instance information for cluster " + env.rdsDbName);
        }

        final String instanceEndpoint = dbInstances.get(0).endpoint().address();
        env.rdsDbDomain = instanceEndpoint.substring(instanceEndpoint.indexOf(".") + 1);
        env.info.setDatabaseEngine(engine);
        env.info.setDatabaseEngineVersion(engineVersion);
        LOGGER.finer(
            "Created a new cluster " + env.rdsDbName + ".cluster-" + env.rdsDbDomain);
      } catch (Exception e) {

        LOGGER.finer("Error creating a cluster " + env.rdsDbName + ". " + e.getMessage());

        // remove cluster and instances
        LOGGER.finer("Deleting cluster " + env.rdsDbName);
        env.auroraUtil.deleteCluster(env.rdsDbName, env.info.getRequest().getDatabaseEngineDeployment(), false);
        LOGGER.finer("Deleted cluster " + env.rdsDbName);

        throw new RuntimeException(e);
      }
    }

    env.info.setRdsDbName(env.rdsDbName);

    int port = getPort(env.info.getRequest());

    env.info
        .getDatabaseInfo()
        .setClusterEndpoint(env.rdsDbName + ".cluster-" + env.rdsDbDomain, port);
    env.info
        .getDatabaseInfo()
        .setClusterReadOnlyEndpoint(
            env.rdsDbName + ".cluster-ro-" + env.rdsDbDomain, port);
    env.info.getDatabaseInfo().setInstanceEndpointSuffix(env.rdsDbDomain, port);

    List<TestInstanceInfo> instances = env.auroraUtil.getTestInstancesInfo(env.rdsDbName, env.info.getRequest().getDatabaseEngineDeployment());
    env.info.getDatabaseInfo().getInstances().clear();
    env.info.getDatabaseInfo().getInstances().addAll(instances);

    // Make sure the cluster is available and accessible.
    try {
      env.auroraUtil.waitUntilClusterHasRightState(env.rdsDbName);
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(ex);
    }

    // Create an 'rds_tools' extension for RDS PG
    final DatabaseEngineDeployment deployment = env.info.getRequest().getDatabaseEngineDeployment();
    final DatabaseEngine engine = env.info.getRequest().getDatabaseEngine();
    if ((DatabaseEngineDeployment.RDS_MULTI_AZ_CLUSTER.equals(deployment)
            || DatabaseEngineDeployment.RDS_MULTI_AZ_INSTANCE.equals(deployment))
        && DatabaseEngine.PG.equals(engine)) {
      DriverHelper.registerDriver(engine);

      try (Connection conn = DriverHelper.getDriverConnection(env.info);
          Statement stmt = conn.createStatement()) {
        stmt.execute("CREATE EXTENSION IF NOT EXISTS rds_tools");
      } catch (SQLException e) {
        throw new RuntimeException("An exception occurred while creating the rds_tools extension.", e);
      }
    }
  }

  private static void initEnv(TestEnvironmentConfig env) {
        env.info.setRegion(
                !StringUtils.isNullOrEmpty(config.rdsDbRegion)
                        ? config.rdsDbRegion
                        : "us-east-2");
        
        LOGGER.info("Using AWS Region: " + env.info.getRegion());

        env.reuseDb = config.reuseRdsDb;
        env.rdsDbName = config.rdsDbName; // "cluster-mysql"
        env.rdsDbDomain = config.rdsDbDomain; // "XYZ.us-west-2.rds.amazonaws.com"
        env.rdsEndpoint = config.rdsEndpoint; // "XYZ.us-west-2.rds.amazonaws.com"
        env.info.setRdsEndpoint(env.rdsEndpoint);

        env.auroraUtil =
                new AuroraTestUtility(
                        env.info.getRegion(),
                        env.rdsEndpoint,
                        env.awsAccessKeyId,
                        env.awsSecretAccessKey,
                        env.awsSessionToken);
  }

  /**
   * Resolves the secondary region of a global database and builds a utility bound to it. Required
   * rather than defaulted, because the pairing decides the cross-region latency and replication
   * lag the tests observe.
   */
  private static void initSecondaryRegion(TestEnvironmentConfig env) {
    if (StringUtils.isNullOrEmpty(config.gdbSecondaryRegion)) {
      throw new RuntimeException(
          "Environment variable GDB_SECONDARY_REGION is required for the AURORA_GLOBAL deployment.");
    }
    if (config.gdbSecondaryRegion.equalsIgnoreCase(env.info.getRegion())) {
      throw new RuntimeException(
          "GDB_SECONDARY_REGION (" + config.gdbSecondaryRegion + ") must differ from the primary "
              + "region. A global database spanning one region is not a global database.");
    }

    env.info.setSecondaryRegion(config.gdbSecondaryRegion);
    env.secondaryAuroraUtil =
        new AuroraTestUtility(
            config.gdbSecondaryRegion,
            env.rdsEndpoint,
            env.awsAccessKeyId,
            env.awsSecretAccessKey,
            env.awsSessionToken);

    LOGGER.info("Global database secondary region: " + config.gdbSecondaryRegion);
  }

  /**
   * Promotes the primary cluster into a global cluster and adds a secondary-region member. Runs
   * after the primary cluster exists, because a global cluster is created <em>from</em> one; the
   * primary therefore stays the ordinary Aurora cluster every other path already handles.
   */
  private static void createGlobalDatabase(TestEnvironmentConfig env) {
    final String engine = getDbEngine(env.info.getRequest());
    final String engineVersion = env.info.getDatabaseEngineVersion();
    final String instanceClass = env.auroraUtil.getDbInstanceClass(env.info.getRequest());
    final int port = getPort(env.info.getRequest());

    String globalClusterId = config.gdbGlobalClusterIdentifier;
    if (StringUtils.isNullOrEmpty(globalClusterId)) {
      globalClusterId = "gdb-" + env.info.getRandomBase();
    }

    // Recorded before anything is created rather than after, because teardown can only delete
    // what the info block names, and both waits below can time out once the resources exist.
    env.info.setGlobalClusterIdentifier(globalClusterId);

    if (env.reuseDb) {
      if (!env.auroraUtil.doesGlobalClusterExist(globalClusterId)) {
        // Teardown skips everything when reusing, so provisioning here would leave clusters
        // running in two regions under a generated name no later run can reuse.
        throw new RuntimeException(
            "REUSE_RDS_DB is set but global cluster '" + globalClusterId + "' does not exist. "
                + "Point GDB_GLOBAL_CLUSTER_IDENTIFIER at an existing global cluster, or unset "
                + "REUSE_RDS_DB to provision a new one.");
      }
      LOGGER.finer("Reusing existing global cluster " + globalClusterId);
      env.secondaryRdsDbName = config.gdbSecondaryClusterIdentifier;
      if (StringUtils.isNullOrEmpty(env.secondaryRdsDbName)) {
        throw new RuntimeException(
            "GDB_SECONDARY_CLUSTER_IDENTIFIER is required when reusing global cluster "
                + globalClusterId + ": its secondary member cannot be guessed.");
      }
      env.info.setSecondaryClusterIdentifier(env.secondaryRdsDbName);
    } else {
      LOGGER.finer("Creating global cluster " + globalClusterId + " from " + env.rdsDbName);
      env.secondaryRdsDbName = env.rdsDbName + "-secondary";
      env.info.setSecondaryClusterIdentifier(env.secondaryRdsDbName);
      env.auroraUtil.createGlobalCluster(
          globalClusterId, env.auroraUtil.getClusterArn(env.rdsDbName));

      try {
        env.auroraUtil.waitUntilGlobalClusterAvailable(globalClusterId, 20);

        LOGGER.finer("Creating secondary cluster " + env.secondaryRdsDbName
            + " in " + env.info.getSecondaryRegion());
        env.secondaryAuroraUtil.createSecondaryCluster(
            env.secondaryRdsDbName,
            globalClusterId,
            engine,
            engineVersion,
            instanceClass,
            env.numOfInstances);
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(ex);
      }
    }

    // Null on engine versions that publish no global endpoint. Recorded as-is rather than being
    // treated as an error, so a test that needs it can skip while the rest of the suite runs.
    final String globalEndpoint = env.auroraUtil.getGlobalClusterEndpoint(globalClusterId);
    env.info.setGlobalClusterEndpoint(globalEndpoint);
    LOGGER.finer("Global cluster endpoint: " + globalEndpoint);

    populateSecondaryDatabaseInfo(env, port);
  }

  /**
   * Publishes the secondary region's endpoints and instances to the test container.
   *
   * <p>The credentials are the primary's, because a secondary member of a global cluster inherits
   * the master credentials and cannot be given its own.
   */
  private static void populateSecondaryDatabaseInfo(TestEnvironmentConfig env, int port) {
    final List<TestInstanceInfo> instances =
        env.secondaryAuroraUtil.getTestInstancesInfo(env.secondaryRdsDbName);
    if (instances.isEmpty()) {
      throw new RuntimeException(
          "Failed to get instance information for secondary cluster " + env.secondaryRdsDbName);
    }

    // The secondary region's instance endpoint suffix, which differs from the primary's. This is
    // the value the GDB host templates are built from, and it cannot be derived from the primary.
    final String instanceEndpoint = instances.get(0).getHost();
    env.secondaryRdsDbDomain = instanceEndpoint.substring(instanceEndpoint.indexOf(".") + 1);

    final TestDatabaseInfo secondary = new TestDatabaseInfo();
    secondary.setUsername(env.info.getDatabaseInfo().getUsername());
    secondary.setPassword(env.info.getDatabaseInfo().getPassword());
    secondary.setDefaultDbName(env.info.getDatabaseInfo().getDefaultDbName());
    secondary.setClusterEndpoint(
        env.secondaryRdsDbName + ".cluster-" + env.secondaryRdsDbDomain, port);
    secondary.setClusterReadOnlyEndpoint(
        env.secondaryRdsDbName + ".cluster-ro-" + env.secondaryRdsDbDomain, port);
    secondary.setInstanceEndpointSuffix(env.secondaryRdsDbDomain, port);
    secondary.getInstances().addAll(instances);
    env.info.setSecondaryDatabaseInfo(secondary);

    try {
      env.secondaryAuroraUtil.waitUntilClusterHasRightState(env.secondaryRdsDbName);
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(ex);
    }

    LOGGER.finer("Secondary cluster " + env.secondaryRdsDbName + " ready with "
        + instances.size() + " instance(s) in " + env.info.getSecondaryRegion());
  }

  private static void createMultiAzInstance(TestEnvironmentConfig env) {

    env.auroraUtil =
        new AuroraTestUtility(
            env.info.getRegion(),
            env.rdsEndpoint,
            env.awsAccessKeyId,
            env.awsSecretAccessKey,
            env.awsSessionToken);

    ArrayList<TestInstanceInfo> instances = new ArrayList<>();

    if (env.reuseDb) {
      if (StringUtils.isNullOrEmpty(env.rdsDbDomain)) {
        throw new RuntimeException("Environment variable RDS_DB_DOMAIN is required.");
      }
      if (StringUtils.isNullOrEmpty(env.rdsDbName)) {
        throw new RuntimeException("Environment variable RDS_DB_NAME is required.");
      }

      if (!env.auroraUtil.doesInstanceExist(env.rdsDbName)) {
        throw new RuntimeException(
            "It's requested to reuse existing RDS instance but it doesn't exist: "
                + env.rdsDbName
                + "."
                + env.rdsDbDomain);
      }
      LOGGER.finer(
          "Reuse existing RDS Instance " + env.rdsDbName + "." + env.rdsDbDomain);

      DBInstance instanceInfo = env.auroraUtil.getRdsInstanceInfo(env.rdsDbName);

      DatabaseEngine existingRdsInstanceDatabaseEngine = env.auroraUtil.getRdsInstanceEngine(instanceInfo);
      if (existingRdsInstanceDatabaseEngine != env.info.getRequest().getDatabaseEngine()) {
        throw new RuntimeException(
            "Existing RDS Instance is "
                + existingRdsInstanceDatabaseEngine
                + " instance. "
                + env.info.getRequest().getDatabaseEngine()
                + " is expected.");
      }

      env.info.setDatabaseEngine(instanceInfo.engine());
      env.info.setDatabaseEngineVersion(instanceInfo.engineVersion());
      instances.add(new TestInstanceInfo(
          instanceInfo.dbInstanceIdentifier(),
          instanceInfo.endpoint().address(),
          instanceInfo.endpoint().port()));

    } else {
      if (StringUtils.isNullOrEmpty(env.rdsDbName)) {
        env.rdsDbName = getRandomName(env);
        LOGGER.finer("RDS Instance to create: " + env.rdsDbName);
      }

      try {
        String engine = getDbEngine(env.info.getRequest());
        String engineVersion = getDbEngineVersion(engine, env);
        if (StringUtils.isNullOrEmpty(engineVersion)) {
          throw new RuntimeException("Failed to get engine version.");
        }
        String instanceClass = env.auroraUtil.getDbInstanceClass(env.info.getRequest());

        LOGGER.finer("Using " + engine + " " + engineVersion);

        env.rdsDbDomain =
            env.auroraUtil.createMultiAzInstance(
                env.info.getDatabaseInfo().getUsername(),
                env.info.getDatabaseInfo().getPassword(),
                env.info.getDatabaseInfo().getDefaultDbName(),
                env.rdsDbName,
                env.info.getRequest().getDatabaseEngineDeployment(),
                engine,
                instanceClass,
                engineVersion,
                instances);

        env.info.setDatabaseEngine(engine);
        env.info.setDatabaseEngineVersion(engineVersion);
        LOGGER.finer(
            "Created a new RDS Instance " + env.rdsDbName + "." + env.rdsDbDomain);
      } catch (Exception e) {

        LOGGER.finer("Error creating a RDS Instance " + env.rdsDbName + ". " + e);

        // remove RDS instance
        LOGGER.finer("Deleting RDS Instance " + env.rdsDbName);
        env.auroraUtil.deleteMultiAzInstance(env.rdsDbName, false);
        LOGGER.finer("Deleted RDS Instance " + env.rdsDbName);

        throw new RuntimeException(e);
      }
    }

    int port = getPort(env.info.getRequest());
    env.info.getDatabaseInfo().setInstanceEndpointSuffix(env.rdsDbDomain, port);

    env.info.getDatabaseInfo().getInstances().clear();
    env.info.getDatabaseInfo().getInstances().addAll(instances);

    final DatabaseEngineDeployment deployment = env.info.getRequest().getDatabaseEngineDeployment();
    final DatabaseEngine engine = env.info.getRequest().getDatabaseEngine();

    // Create 'rds_tools' extension for RDS Instance.
    if (DatabaseEngineDeployment.RDS_MULTI_AZ_INSTANCE.equals(deployment) && DatabaseEngine.PG.equals(engine)) {
      DriverHelper.registerDriver(engine);

      try (Connection conn = DriverHelper.getDriverConnection(env.info);
          Statement stmt = conn.createStatement()) {
        stmt.execute("CREATE EXTENSION IF NOT EXISTS rds_tools");
      } catch (SQLException e) {
        throw new RuntimeException("An exception occurred while creating the rds_tools extension.", e);
      }
    }
  }

  private static void authorizeIP(TestEnvironmentConfig env) {
    try {
      env.runnerIP = env.auroraUtil.getPublicIPAddress();
      LOGGER.finest("Test runner IP: " + env.runnerIP);
    } catch (UnknownHostException e) {
      throw new RuntimeException(e);
    }
    env.auroraUtil.ec2AuthorizeIP(env.runnerIP);
    LOGGER.finest(String.format("Test runner IP %s authorized. Usage count: %d",
        env.runnerIP, ipAddressUsageRefCount.get()));

    // Once per region, because a security group is regional: a runner not whitelisted in the
    // secondary region reaches a healthy cluster it cannot connect to.
    if (env.secondaryAuroraUtil != null) {
      env.secondaryAuroraUtil.ec2AuthorizeIP(env.runnerIP);
      LOGGER.finest(String.format("Test runner IP %s authorized in secondary region %s",
          env.runnerIP, env.info.getSecondaryRegion()));
    }
  }

  private static void deAuthorizeIP(TestEnvironmentConfig env) {
    if (ipAddressUsageRefCount.decrementAndGet() == 0) {
      if (env.runnerIP == null) {
        try {
          env.runnerIP = env.auroraUtil.getPublicIPAddress();
        } catch (UnknownHostException e) {
          throw new RuntimeException(e);
        }
      }
      env.auroraUtil.ec2DeauthorizesIP(env.runnerIP);
      LOGGER.finest(String.format("Test runner IP %s de-authorized. Usage count: %d",
          env.runnerIP, ipAddressUsageRefCount.get()));

      // Per region too. A rule left behind in the secondary region is invisible from the
      // primary, and accumulates against that group's rule quota until a later run fails.
      if (env.secondaryAuroraUtil != null) {
        env.secondaryAuroraUtil.ec2DeauthorizesIP(env.runnerIP);
        LOGGER.finest(String.format("Test runner IP %s de-authorized in secondary region %s",
            env.runnerIP, env.info.getSecondaryRegion()));
      }
    } else {
      LOGGER.finest("IP usage count: " + ipAddressUsageRefCount.get());
    }
  }

  private static void initRandomBase(TestEnvironmentConfig env) {
    String randomBase = env.info.getRandomBase();
    if (StringUtils.isNullOrEmpty(randomBase)) {
      env.info.setRandomBase(generateRandom(10));
    }
  }

  private static String getRandomName(TestEnvironmentConfig env) {

    switch (env.info.getRequest().getDatabaseEngine()) {
      case MYSQL:
        return "test-mysql-" + env.info.getRandomBase();
      case PG:
        return "test-pg-" + env.info.getRandomBase();
      default:
        return env.info.getRandomBase();
    }
  }

  private static String generateRandom(int length) {
    String alphabet = "0123456789abcdefghijklmnopqrstuvwxyz";

    int n = alphabet.length();
    StringBuilder result = new StringBuilder();
    Random r = new Random();

    for (int i = 0; i < length; i++) {
      result.append(alphabet.charAt(r.nextInt(n)));
    }

    return result.toString();
  }

  private static String getDbEngine(TestEnvironmentRequest request) {
    switch (request.getDatabaseEngineDeployment()) {
      case AURORA:
      case AURORA_GLOBAL:
        return getAuroraDbEngine(request);
      case RDS:
      case RDS_MULTI_AZ_CLUSTER:
      case RDS_MULTI_AZ_INSTANCE:
        return getRdsEngine(request);
      default:
        throw new NotImplementedException(request.getDatabaseEngineDeployment().toString());
    }
  }

  private static String getAuroraDbEngine(TestEnvironmentRequest request) {
    switch (request.getDatabaseEngine()) {
      case MYSQL:
        return "aurora-mysql";
      case PG:
        return "aurora-postgresql";
      default:
        throw new NotImplementedException(request.getDatabaseEngine().toString());
    }
  }

  private static String getRdsEngine(TestEnvironmentRequest request) {
    switch (request.getDatabaseEngine()) {
      case MYSQL:
        return "mysql";
      case PG:
        return "postgres";
      default:
        throw new NotImplementedException(request.getDatabaseEngine().toString());
    }
  }

  private static String getDbEngineVersion(String engineName, TestEnvironmentConfig env) {
    String systemPropertyVersion;
    TestEnvironmentRequest request = env.info.getRequest();
    switch (request.getDatabaseEngine()) {
      case MYSQL:
        systemPropertyVersion = config.mysqlVersion;
        break;
      case PG:
        systemPropertyVersion = config.pgVersion;
        break;
      default:
        throw new NotImplementedException(request.getDatabaseEngine().toString());
    }
    return findEngineVersion(env, engineName, systemPropertyVersion);
  }

  private static String findEngineVersion(
      TestEnvironmentConfig env,
      String engineName,
      String systemPropertyVersion) {

    if (StringUtils.isNullOrEmpty(systemPropertyVersion)) {
      return env.auroraUtil.getDefaultVersion(engineName);
    }
    switch (systemPropertyVersion.toLowerCase()) {
      case "default":
        return env.auroraUtil.getDefaultVersion(engineName);
      case "latest":
        return env.auroraUtil.getLatestVersion(engineName);
      default:
        return systemPropertyVersion;
    }
  }

  private static int getPort(TestEnvironmentRequest request) {
    switch (request.getDatabaseEngine()) {
      case MYSQL:
        return 3306;
      case PG:
        return 5432;
      default:
        throw new NotImplementedException(request.getDatabaseEngine().toString());
    }
  }

  private static void initDatabaseParams(TestEnvironmentConfig env) {
    final String dbName =
        config.dbName == null
            ? "test_database"
            : config.dbName.trim();

    final String dbUsername =
        !StringUtils.isNullOrEmpty(config.dbUsername)
            ? config.dbUsername
            : "test_user";
    final String dbPassword =
        !StringUtils.isNullOrEmpty(config.dbPassword)
            ? config.dbPassword
            : "secret_password";

    env.info.setDatabaseInfo(new TestDatabaseInfo());
    env.info.getDatabaseInfo().setUsername(dbUsername);
    env.info.getDatabaseInfo().setPassword(dbPassword);
    env.info.getDatabaseInfo().setDefaultDbName(dbName);
  }

  private static void initAwsCredentials(TestEnvironmentConfig env) {
    env.awsAccessKeyId = config.awsAccessKeyId;
    env.awsSecretAccessKey = config.awsSecretAccessKey;
    env.awsSessionToken = config.awsSessionToken;

    if (StringUtils.isNullOrEmpty(env.awsAccessKeyId)) {
      throw new RuntimeException("Environment variable AWS_ACCESS_KEY_ID is required.");
    }
    if (StringUtils.isNullOrEmpty(env.awsSecretAccessKey)) {
      throw new RuntimeException("Environment variable AWS_SECRET_ACCESS_KEY is required.");
    }

    if (env.info
        .getRequest()
        .getFeatures()
        .contains(TestEnvironmentFeatures.AWS_CREDENTIALS_ENABLED)) {
      env.info.setAwsAccessKeyId(env.awsAccessKeyId);
      env.info.setAwsSecretAccessKey(env.awsSecretAccessKey);
      if (!StringUtils.isNullOrEmpty(env.awsSessionToken)) {
        env.info.setAwsSessionToken(env.awsSessionToken);
      }
    }
  }

  private static void createProxyContainers(TestEnvironmentConfig env) throws IOException {
    ContainerHelper containerHelper = new ContainerHelper();

    int port = getPort(env.info.getRequest());

    env.info.setProxyDatabaseInfo(new TestProxyDatabaseInfo());
    env.info.getProxyDatabaseInfo().setControlPort(PROXY_CONTROL_PORT);
    env.info.getProxyDatabaseInfo().setUsername(env.info.getDatabaseInfo().getUsername());
    env.info.getProxyDatabaseInfo().setPassword(env.info.getDatabaseInfo().getPassword());
    env.info.getProxyDatabaseInfo().setDefaultDbName(env.info.getDatabaseInfo().getDefaultDbName());

    env.proxyContainers = new ArrayList<>();

    boolean firstInstance = true;
    for (TestInstanceInfo instance : env.info.getDatabaseInfo().getInstances()) {
      // The first instance's proxy also answers to an RDS-Proxy-shaped hostname, so
      // tests can reach a real database through a name the wrapper classifies as an
      // RDS Proxy endpoint (which must disable failover). No RDS Proxy resource is
      // involved: the classification is a hostname regex. The container test derives
      // the same name from instanceEndpointSuffix, so keep the two in sync.
      final String[] extraAliases =
          firstInstance && !StringUtils.isNullOrEmpty(env.rdsDbDomain)
              ? new String[] {RDS_PROXY_SHAPED_ALIAS_PREFIX + env.rdsDbDomain}
              : new String[0];
      firstInstance = false;

      ToxiproxyContainer container =
          containerHelper.createProxyContainer(
              env.network, instance, PROXIED_DOMAIN_NAME_SUFFIX, extraAliases);

      container.start();
      env.proxyContainers.add(container);
      final ToxiproxyClient toxiproxyClient = new ToxiproxyClient(
          container.getHost(),
          container.getMappedPort(PROXY_CONTROL_PORT));

      containerHelper.createProxy(
          toxiproxyClient,
          instance.getHost(),
          instance.getPort());
    }

    if (!StringUtils.isNullOrEmpty(env.info.getDatabaseInfo().getClusterEndpoint())) {
      env.proxyContainers.add(
          containerHelper.createAndStartProxyContainer(
              env.network,
              "proxy-cluster",
              env.info.getDatabaseInfo().getClusterEndpoint() + PROXIED_DOMAIN_NAME_SUFFIX,
              env.info.getDatabaseInfo().getClusterEndpoint(),
              port));

      env.info
          .getProxyDatabaseInfo()
          .setClusterEndpoint(
              env.info.getDatabaseInfo().getClusterEndpoint() + PROXIED_DOMAIN_NAME_SUFFIX,
              PROXY_PORT);
    }

    if (!StringUtils.isNullOrEmpty(env.info.getDatabaseInfo().getClusterReadOnlyEndpoint())) {
      env.proxyContainers.add(
          containerHelper.createAndStartProxyContainer(
              env.network,
              "proxy-ro-cluster",
              env.info.getDatabaseInfo().getClusterReadOnlyEndpoint() + PROXIED_DOMAIN_NAME_SUFFIX,
              env.info.getDatabaseInfo().getClusterReadOnlyEndpoint(),
              port));

      env.info
          .getProxyDatabaseInfo()
          .setClusterReadOnlyEndpoint(
              env.info.getDatabaseInfo().getClusterReadOnlyEndpoint() + PROXIED_DOMAIN_NAME_SUFFIX,
              PROXY_PORT);
    }

    if (!StringUtils.isNullOrEmpty(env.info.getDatabaseInfo().getInstanceEndpointSuffix())) {
      env.info
          .getProxyDatabaseInfo()
          .setInstanceEndpointSuffix(
              env.info.getDatabaseInfo().getInstanceEndpointSuffix() + PROXIED_DOMAIN_NAME_SUFFIX,
              PROXY_PORT);
    }

    for (TestInstanceInfo instanceInfo : env.info.getDatabaseInfo().getInstances()) {
      TestInstanceInfo proxyInstanceInfo =
          new TestInstanceInfo(
              instanceInfo.getInstanceId(),
              instanceInfo.getHost() + PROXIED_DOMAIN_NAME_SUFFIX,
              PROXY_PORT);
      env.info.getProxyDatabaseInfo().getInstances().add(proxyInstanceInfo);
    }

    if (env.info.getSecondaryDatabaseInfo() != null) {
      createSecondaryProxyContainers(env, containerHelper, port);
    }
  }

  /**
   * Stands up Toxiproxy containers for the secondary region of a global database, which needs its
   * own because the tests cut connectivity there: in-region failover runs between two
   * secondary-region readers, and a region-wide outage takes that region's endpoints down. No
   * RDS-Proxy-shaped alias, unlike the primary pass — no secondary-region test points at one.
   */
  private static void createSecondaryProxyContainers(
      TestEnvironmentConfig env, ContainerHelper containerHelper, int port) throws IOException {

    final TestDatabaseInfo secondaryReal = env.info.getSecondaryDatabaseInfo();

    final TestProxyDatabaseInfo secondaryProxy = new TestProxyDatabaseInfo();
    secondaryProxy.setControlPort(PROXY_CONTROL_PORT);
    secondaryProxy.setUsername(secondaryReal.getUsername());
    secondaryProxy.setPassword(secondaryReal.getPassword());
    secondaryProxy.setDefaultDbName(secondaryReal.getDefaultDbName());

    for (TestInstanceInfo instance : secondaryReal.getInstances()) {
      ToxiproxyContainer container =
          containerHelper.createProxyContainer(env.network, instance, PROXIED_DOMAIN_NAME_SUFFIX);
      container.start();
      env.proxyContainers.add(container);

      final ToxiproxyClient toxiproxyClient =
          new ToxiproxyClient(container.getHost(), container.getMappedPort(PROXY_CONTROL_PORT));
      containerHelper.createProxy(toxiproxyClient, instance.getHost(), instance.getPort());
    }

    if (!StringUtils.isNullOrEmpty(secondaryReal.getClusterEndpoint())) {
      env.proxyContainers.add(
          containerHelper.createAndStartProxyContainer(
              env.network,
              "proxy-secondary-cluster",
              secondaryReal.getClusterEndpoint() + PROXIED_DOMAIN_NAME_SUFFIX,
              secondaryReal.getClusterEndpoint(),
              port));
      secondaryProxy.setClusterEndpoint(
          secondaryReal.getClusterEndpoint() + PROXIED_DOMAIN_NAME_SUFFIX, PROXY_PORT);
    }

    if (!StringUtils.isNullOrEmpty(secondaryReal.getClusterReadOnlyEndpoint())) {
      env.proxyContainers.add(
          containerHelper.createAndStartProxyContainer(
              env.network,
              "proxy-secondary-ro-cluster",
              secondaryReal.getClusterReadOnlyEndpoint() + PROXIED_DOMAIN_NAME_SUFFIX,
              secondaryReal.getClusterReadOnlyEndpoint(),
              port));
      secondaryProxy.setClusterReadOnlyEndpoint(
          secondaryReal.getClusterReadOnlyEndpoint() + PROXIED_DOMAIN_NAME_SUFFIX, PROXY_PORT);
    }

    if (!StringUtils.isNullOrEmpty(secondaryReal.getInstanceEndpointSuffix())) {
      secondaryProxy.setInstanceEndpointSuffix(
          secondaryReal.getInstanceEndpointSuffix() + PROXIED_DOMAIN_NAME_SUFFIX, PROXY_PORT);
    }

    for (TestInstanceInfo instanceInfo : secondaryReal.getInstances()) {
      secondaryProxy.getInstances().add(
          new TestInstanceInfo(
              instanceInfo.getInstanceId(),
              instanceInfo.getHost() + PROXIED_DOMAIN_NAME_SUFFIX,
              PROXY_PORT));
    }

    env.info.setSecondaryProxyDatabaseInfo(secondaryProxy);
  }

  private static void createTestContainer(TestEnvironmentConfig env) {
    final ContainerHelper containerHelper = new ContainerHelper();

    env.testContainer = containerHelper.createTestContainer(
        "aws/rds-test-container",
        getContainerBaseImageName(env.info.getRequest()));

    env.testContainer
        .withNetworkAliases(TEST_CONTAINER_NAME)
        .withNetwork(env.network)
        .withEnv("TEST_ENV_INFO_JSON", getEnvironmentInfoAsString(env))
        .withEnv("TEST_ENV_DESCRIPTION", env.info.getRequest().getDisplayName())
        .withEnv("BG_AUTH_MODE", config.blueGreenAuthMode);

    if (env.info
        .getRequest()
        .getFeatures()
        .contains(TestEnvironmentFeatures.AWS_CREDENTIALS_ENABLED)) {
      env.testContainer
          .withEnv("AWS_ACCESS_KEY_ID", env.awsAccessKeyId)
          .withEnv("AWS_SECRET_ACCESS_KEY", env.awsSecretAccessKey)
          .withEnv("AWS_SESSION_TOKEN", env.awsSessionToken);
    }

    // The KMS integration tests read AWS_KMS_KEY_ARN to encrypt against a real
    // KMS key; forward it into the container when the host has one.
    final String kmsKeyArn = System.getenv("AWS_KMS_KEY_ARN");
    if (!StringUtils.isNullOrEmpty(kmsKeyArn)) {
      env.testContainer.withEnv("AWS_KMS_KEY_ARN", kmsKeyArn);
    }

    // The Rust tests build their logger from RUST_LOG. Every wrapper crate logs at
    // debug by default, because the decisions a failure turns on (connection reuse,
    // host selection, plugin routing) are logged at debug and nothing else, so an
    // info-level run cannot be diagnosed without reproducing it. The crate names all
    // begin with this prefix and the filter matches on prefix, so one directive
    // covers them. A RUST_LOG set on the host wins, for a run that needs trace or
    // less noise.
    final String rustLog = System.getenv("RUST_LOG");
    env.testContainer.withEnv(
        "RUST_LOG",
        StringUtils.isNullOrEmpty(rustLog) ? "info,aws_advanced_rust_wrapper=debug" : rustLog);

    if (env.info
          .getRequest()
          .getFeatures()
          .contains(TestEnvironmentFeatures.PERFORMANCE)) {
      for (String name :
          new String[] {"PERF_RESULTS_DIR", "LOG_LEVEL", "REPEAT_TIMES", "INTER_ITERATION_SLEEP"}) {
        final String value = System.getenv(name);
        if (!StringUtils.isNullOrEmpty(value)) {
          env.testContainer.withEnv(name, value);
        }
      }
    }

    env.testContainer.start();
  }

  private static void createTelemetryXRayContainer(TestEnvironmentConfig env) {
    String xrayAwsRegion =
        !StringUtils.isNullOrEmpty(System.getenv("XRAY_AWS_REGION"))
            ? System.getenv("XRAY_AWS_REGION")
            : "us-east-2";

    LOGGER.finest("Creating XRay telemetry container");
    final ContainerHelper containerHelper = new ContainerHelper();

    env.telemetryXRayContainer = containerHelper.createTelemetryXrayContainer(
        xrayAwsRegion,
        env.network,
        TELEMETRY_XRAY_CONTAINER_NAME);

    if (!env.info
        .getRequest()
        .getFeatures()
        .contains(TestEnvironmentFeatures.AWS_CREDENTIALS_ENABLED)) {
      throw new RuntimeException("AWS_CREDENTIALS_ENABLED is required for XRay telemetry.");
    }

    env.telemetryXRayContainer
        .withEnv("AWS_ACCESS_KEY_ID", env.awsAccessKeyId)
        .withEnv("AWS_SECRET_ACCESS_KEY", env.awsSecretAccessKey)
        .withEnv("AWS_SESSION_TOKEN", env.awsSessionToken);

    env.info.setTracesTelemetryInfo(new TestTelemetryInfo(TELEMETRY_XRAY_CONTAINER_NAME, 2000));
    LOGGER.finest("Starting XRay telemetry container");
    env.telemetryXRayContainer.start();
  }

  private static void createTelemetryOtlpContainer(TestEnvironmentConfig env) {

    LOGGER.finest("Creating OTLP telemetry container");
    final ContainerHelper containerHelper = new ContainerHelper();

    env.telemetryOtlpContainer = containerHelper.createTelemetryOtlpContainer(
        env.network,
        TELEMETRY_OTLP_CONTAINER_NAME);

    if (!env.info
        .getRequest()
        .getFeatures()
        .contains(TestEnvironmentFeatures.AWS_CREDENTIALS_ENABLED)) {
      throw new RuntimeException("AWS_CREDENTIALS_ENABLED is required for OTLP telemetry.");
    }

    String otlpRegion = !StringUtils.isNullOrEmpty(System.getenv("OTLP_AWS_REGION"))
        ? System.getenv("OTLP_AWS_REGION")
        : "us-east-2";

    env.telemetryOtlpContainer
        .withEnv("AWS_ACCESS_KEY_ID", env.awsAccessKeyId)
        .withEnv("AWS_SECRET_ACCESS_KEY", env.awsSecretAccessKey)
        .withEnv("AWS_SESSION_TOKEN", env.awsSessionToken)
        .withEnv("AWS_REGION", otlpRegion);

    if (USE_OTLP_CONTAINER_FOR_TRACES) {
      env.info.setTracesTelemetryInfo(new TestTelemetryInfo(TELEMETRY_OTLP_CONTAINER_NAME, 2000));
    }
    env.info.setMetricsTelemetryInfo(new TestTelemetryInfo(TELEMETRY_OTLP_CONTAINER_NAME, 4317));

    LOGGER.finest("Starting OTLP telemetry container");
    env.telemetryOtlpContainer.start();
  }

  private static String getContainerBaseImageName(TestEnvironmentRequest request) {
      // Rust toolchain image (compile-in-container model). Debian bookworm base so the
      // glibc the tests link against matches the runtime.
      return "rust:1-bookworm";
  }

  private static void configureIamAccess(TestEnvironmentConfig env) {

    if (!env.info.getRequest().getFeatures().contains(TestEnvironmentFeatures.IAM)) {
      return;
    }

    final DatabaseEngineDeployment deployment = env.info.getRequest().getDatabaseEngineDeployment();

    env.info.setIamUsername(
        !StringUtils.isNullOrEmpty(config.iamUser)
            ? config.iamUser
            : "jane_doe");

    if (!env.reuseDb) {
      try {
        Class.forName(DriverHelper.getDriverClassname(env.info.getRequest().getDatabaseEngine()));
      } catch (ClassNotFoundException e) {
        throw new RuntimeException(
            "Driver not found: "
                + DriverHelper.getDriverClassname(env.info.getRequest().getDatabaseEngine()),
            e);
      }

      String url;
      switch (deployment) {
        case AURORA:
        case AURORA_GLOBAL:
        case RDS_MULTI_AZ_CLUSTER:
          // For a global database, the primary region's writer endpoint — the only place the
          // IAM-mapped user can be created, since a secondary region is read-only.
          url = String.format(
              "%s%s:%d/%s",
              DriverHelper.getDriverProtocol(env.info.getRequest().getDatabaseEngine()),
              env.info.getDatabaseInfo().getClusterEndpoint(),
              env.info.getDatabaseInfo().getClusterEndpointPort(),
              env.info.getDatabaseInfo().getDefaultDbName());
          break;
        case RDS_MULTI_AZ_INSTANCE:
          url = String.format(
              "%s%s:%d/%s",
              DriverHelper.getDriverProtocol(env.info.getRequest().getDatabaseEngine()),
              env.info.getDatabaseInfo().getInstances().get(0).getHost(),
              env.info.getDatabaseInfo().getInstances().get(0).getPort(),
              env.info.getDatabaseInfo().getDefaultDbName());
          break;
        default:
          throw new UnsupportedOperationException(deployment.toString());
      }

      try {
        final boolean useRdsTools = env.info.getRequest().getFeatures()
              .contains(TestEnvironmentFeatures.BLUE_GREEN_DEPLOYMENT)
            && env.info.getRequest().getDatabaseEngine() == DatabaseEngine.PG
            && env.info.getRequest().getDatabaseEngineDeployment() == DatabaseEngineDeployment.RDS_MULTI_AZ_INSTANCE;
        env.auroraUtil.addAuroraAwsIamUser(
            env.info.getRequest().getDatabaseEngine(),
            url,
            env.info.getDatabaseInfo().getUsername(),
            env.info.getDatabaseInfo().getPassword(),
            env.info.getIamUsername(),
            env.info.getDatabaseInfo().getDefaultDbName(),
            useRdsTools);

      } catch (SQLException e) {
        throw new RuntimeException("Error configuring IAM access.", e);
      }
    }
  }

  public static String getEnvironmentInfoAsString(TestEnvironmentConfig env) {
    try {
      final ObjectMapper mapper = new ObjectMapper();
      return mapper.writeValueAsString(env.info);
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Error serializing environment details.", e);
    }
  }

  public void runTests() throws IOException, InterruptedException {
    final ContainerHelper containerHelper = new ContainerHelper();
    TestEnvironmentConfiguration config = new TestEnvironmentConfiguration();
    containerHelper.runTest(this.testContainer, config.includeTags, config.excludeTags);
  }

  public void debugTests() throws IOException, InterruptedException {
    final ContainerHelper containerHelper = new ContainerHelper();
    TestEnvironmentConfiguration config = new TestEnvironmentConfiguration();
    containerHelper.debugTest(this.testContainer, config.includeTags, config.excludeTags);
  }

  @Override
  public void close() throws Exception {
    for (GenericContainer<?> container : this.databaseContainers) {
      try {
        container.stop();
      } catch (Exception ex) {
        // ignore
      }
    }
    this.databaseContainers.clear();

    if (this.telemetryXRayContainer != null) {
      this.telemetryXRayContainer.stop();
      this.telemetryXRayContainer = null;
    }

    if (this.telemetryOtlpContainer != null) {
      this.telemetryOtlpContainer.stop();
      this.telemetryOtlpContainer = null;
    }

    if (this.testContainer != null) {
      this.testContainer.stop();
      this.testContainer = null;
    }

    if (this.proxyContainers != null) {
      for (ToxiproxyContainer proxyContainer : this.proxyContainers) {
        proxyContainer.stop();
      }
      this.proxyContainers = null;
    }

    switch (this.info.getRequest().getDatabaseEngineDeployment()) {
      case AURORA:
        if (this.info.getRequest().getFeatures().contains(TestEnvironmentFeatures.BLUE_GREEN_DEPLOYMENT)
            && !StringUtils.isNullOrEmpty(this.info.getBlueGreenDeploymentId())) {
          deleteBlueGreenDeployment();
          deleteDbCluster(true);
          deleteCustomClusterParameterGroup(this.info.getClusterParameterGroupName());
        } else {
          deleteDbCluster(false);
        }
        deAuthorizeIP(this);
        break;
      case AURORA_GLOBAL:
        deleteGlobalDatabase();
        // The revoke runs even when the cluster delete fails, and the failure still propagates:
        // this run's ingress rule exists in two regions and counts against each group's quota.
        try {
          deleteDbCluster(false);
        } finally {
          deAuthorizeIP(this);
        }
        break;
      case RDS_MULTI_AZ_CLUSTER:
        deleteDbCluster(false);
        deAuthorizeIP(this);
        break;
      case RDS_MULTI_AZ_INSTANCE:
        if (this.info.getRequest().getFeatures().contains(TestEnvironmentFeatures.BLUE_GREEN_DEPLOYMENT)
            && !StringUtils.isNullOrEmpty(this.info.getBlueGreenDeploymentId())) {
          deleteBlueGreenDeployment();
        }
        deleteMultiAzInstance();
        deAuthorizeIP(this);
        break;
      case RDS:
        // not in use at the moment
        break;
      case DOCKER:
        // no external resources to dispose
        // do nothing
        break;
      default:
        throw new NotImplementedException(this.info.getRequest().getDatabaseEngineDeployment().toString());
    }
  }

  private void deleteDbCluster(boolean waitForCompletion) {
    if (!this.reuseDb) {
      LOGGER.finest("Deleting cluster " + this.rdsDbName + ".cluster-" + this.rdsDbDomain);
      auroraUtil.deleteCluster(
          this.rdsDbName, this.info.getRequest().getDatabaseEngineDeployment(), waitForCompletion);
      LOGGER.finest("Deleted cluster " + this.rdsDbName + ".cluster-" + this.rdsDbDomain);
    }
  }

  /**
   * Deletes whatever a failed global-database provision managed to create. Every step is
   * best-effort and logged: the exception that brought us here is the one worth reporting.
   * Revoking the runner IP is balanced here, because the environment's own teardown never runs.
   */
  private static void abortGlobalProvisioning(TestEnvironmentConfig env) {
    LOGGER.warning("Global database provisioning failed; deleting what it created.");
    try {
      env.deleteGlobalDatabase();
    } catch (Exception ex) {
      LOGGER.warning("Error dismantling the global database while aborting: " + ex);
    }
    try {
      env.deleteDbCluster(false);
    } catch (Exception ex) {
      LOGGER.warning("Error deleting the primary cluster while aborting: " + ex);
    }
    try {
      deAuthorizeIP(env);
    } catch (Exception ex) {
      LOGGER.warning("Error revoking the runner IP while aborting: " + ex);
    }
  }

  /**
   * Renders an exception with its cause, for teardown logging. Teardown wraps AWS failures in a
   * {@code RuntimeException} whose message names only the operation, so printing the exception
   * alone discards the service error that explains the leaked resources.
   *
   * @param ex the exception to render
   * @return the exception, followed by its cause when it has one
   */
  private static String describe(final Throwable ex) {
    return ex.getCause() == null ? ex.toString() : ex + ", caused by: " + ex.getCause();
  }

  /**
   * Dismantles the global database, leaving the primary cluster standalone for the ordinary
   * cluster teardown to delete. The order is forced: RDS refuses to delete a global cluster that
   * still has members, and refuses to delete a member while the global cluster holds it. Every
   * step is best-effort and logged, so one failure does not leave the rest billing in two regions.
   */
  private void deleteGlobalDatabase() {
    if (this.reuseDb) {
      return;
    }

    final String globalClusterId = this.info.getGlobalClusterIdentifier();
    if (StringUtils.isNullOrEmpty(globalClusterId)) {
      // Provisioning failed before the global cluster existed; the primary cluster teardown that
      // follows is all there is to do.
      return;
    }

    final String secondaryClusterId = this.info.getSecondaryClusterIdentifier();
    if (!StringUtils.isNullOrEmpty(secondaryClusterId) && this.secondaryAuroraUtil != null) {
      try {
        // The ARN is read before the detach, because it is also what confirms the detach
        // afterwards and the cluster may be gone by the time that check runs.
        final String secondaryArn = this.secondaryAuroraUtil.getClusterArn(secondaryClusterId);
        LOGGER.finest("Detaching secondary cluster " + secondaryClusterId
            + " from global cluster " + globalClusterId);
        this.auroraUtil.removeClusterFromGlobalCluster(globalClusterId, secondaryArn);
        // The detach is asynchronous, and a cluster RDS still considers attached cannot be
        // deleted; without this barrier every later teardown step is refused in turn.
        this.auroraUtil.waitUntilClusterDetached(globalClusterId, secondaryArn, 10);
      } catch (Exception ex) {
        LOGGER.warning("Error detaching secondary cluster " + secondaryClusterId
            + ": " + describe(ex));
      }

      try {
        // Waited out, because the primary's last instance cannot be deleted while a replica
        // cluster still exists. Dropping global-cluster membership does not end that
        // relationship; only the secondary actually going away does.
        LOGGER.finest("Deleting secondary cluster " + secondaryClusterId);
        this.secondaryAuroraUtil.deleteCluster(
            secondaryClusterId, DatabaseEngineDeployment.AURORA_GLOBAL, true);
      } catch (Exception ex) {
        LOGGER.warning("Error deleting secondary cluster " + secondaryClusterId
            + ": " + describe(ex));
      }
    }

    try {
      final String primaryArn = this.auroraUtil.getClusterArn(this.rdsDbName);
      LOGGER.finest("Detaching primary cluster " + this.rdsDbName
          + " from global cluster " + globalClusterId);
      this.auroraUtil.removeClusterFromGlobalCluster(globalClusterId, primaryArn);
      // Same barrier as the secondary: the global cluster cannot be deleted while RDS still
      // lists this member.
      this.auroraUtil.waitUntilClusterDetached(globalClusterId, primaryArn, 10);
    } catch (Exception ex) {
      LOGGER.warning("Error detaching primary cluster " + this.rdsDbName
          + ": " + describe(ex));
    }

    try {
      LOGGER.finest("Deleting global cluster " + globalClusterId);
      this.auroraUtil.deleteGlobalCluster(globalClusterId);
    } catch (Exception ex) {
      LOGGER.warning("Error deleting global cluster " + globalClusterId
          + ": " + describe(ex));
    }

    // Detaching leaves the primary in `modifying`, where a delete is refused outright rather
    // than retried, and the caller deletes this cluster next.
    try {
      LOGGER.finest("Waiting for primary cluster " + this.rdsDbName + " to settle after detaching");
      this.auroraUtil.waitUntilClusterHasRightState(this.rdsDbName);
    } catch (Exception ex) {
      LOGGER.warning("Primary cluster " + this.rdsDbName
          + " did not settle after detaching: " + describe(ex));
    }
  }

  private void deleteMultiAzInstance() {
    if (!this.reuseDb) {
      LOGGER.finest("Deleting MultiAz Instance " + this.rdsDbName + "." + this.rdsDbDomain);
      auroraUtil.deleteMultiAzInstance(this.rdsDbName, false);
      LOGGER.finest("Deleted MultiAz Instance " + this.rdsDbName + "." + this.rdsDbDomain);
    }
  }

  private void deleteBlueGreenDeployment() throws InterruptedException {

    BlueGreenDeployment blueGreenDeployment;

    switch (this.info.getRequest().getDatabaseEngineDeployment()) {
      case AURORA:
        if (this.reuseDb) {
          break;
        }

        blueGreenDeployment = auroraUtil.getBlueGreenDeployment(this.info.getBlueGreenDeploymentId());

        if (blueGreenDeployment == null) {
          return;
        }

        auroraUtil.deleteBlueGreenDeployment(this.info.getBlueGreenDeploymentId(), true);

        // Remove extra DB cluster

        // For BGD in AVAILABLE status: source = blue, target = green
        // For BGD in SWITCHOVER_COMPLETED: source = old1, target = blue
        LOGGER.finest("BG source: " + blueGreenDeployment.source());
        LOGGER.finest("BG target: " + blueGreenDeployment.target());

        if ("SWITCHOVER_COMPLETED".equals(blueGreenDeployment.status())) {
          // Delete old1 cluster
          DBCluster old1ClusterInfo = auroraUtil.getClusterByArn(blueGreenDeployment.source());
          if (old1ClusterInfo != null) {
            auroraUtil.waitUntilClusterHasRightState(old1ClusterInfo.dbClusterIdentifier(), "available");
            LOGGER.finest("Deleting Aurora cluster " + old1ClusterInfo.dbClusterIdentifier());
            auroraUtil.deleteCluster(
                old1ClusterInfo.dbClusterIdentifier(),
                this.info.getRequest().getDatabaseEngineDeployment(),
                true);
            LOGGER.finest("Deleted Aurora cluster " + old1ClusterInfo.dbClusterIdentifier());
          }
        } else {
          // Delete green cluster
          DBCluster greenClusterInfo = auroraUtil.getClusterByArn(blueGreenDeployment.target());
          if (greenClusterInfo != null) {
            auroraUtil.promoteClusterToStandalone(blueGreenDeployment.target());
            LOGGER.finest("Deleting Aurora cluster " + greenClusterInfo.dbClusterIdentifier());
            auroraUtil.deleteCluster(
                greenClusterInfo.dbClusterIdentifier(),
                this.info.getRequest().getDatabaseEngineDeployment(),
                true);
            LOGGER.finest("Deleted Aurora cluster " + greenClusterInfo.dbClusterIdentifier());
          }
        }
        break;
      case RDS_MULTI_AZ_INSTANCE:
        if (this.reuseDb) {
          break;
        }

        blueGreenDeployment = auroraUtil.getBlueGreenDeployment(this.info.getBlueGreenDeploymentId());

        if (blueGreenDeployment == null) {
          return;
        }

        auroraUtil.deleteBlueGreenDeployment(this.info.getBlueGreenDeploymentId(), true);

        // For BGD in AVAILABLE status: source = blue, target = green
        // For BGD in SWITCHOVER_COMPLETED: source = old1, target = blue
        LOGGER.finest("BG source: " + blueGreenDeployment.source());
        LOGGER.finest("BG target: " + blueGreenDeployment.target());

        if ("SWITCHOVER_COMPLETED".equals(blueGreenDeployment.status())) {
          // Delete old1 cluster
          DBInstance old1InstanceInfo = auroraUtil.getRdsInstanceInfoByArn(blueGreenDeployment.source());
          if (old1InstanceInfo != null) {
            LOGGER.finest("Deleting MultiAz Instance " + old1InstanceInfo.dbInstanceIdentifier());
            auroraUtil.deleteMultiAzInstance(old1InstanceInfo.dbInstanceIdentifier(), true);
            LOGGER.finest("Deleted MultiAz Instance " + old1InstanceInfo.dbInstanceIdentifier());
          }
        } else {
          // Delete green cluster
          DBInstance greenInstanceInfo = auroraUtil.getRdsInstanceInfoByArn(blueGreenDeployment.target());
          if (greenInstanceInfo != null) {
            auroraUtil.promoteInstanceToStandalone(blueGreenDeployment.target());
            LOGGER.finest("Deleting MultiAz Instance " + greenInstanceInfo.dbInstanceIdentifier());
            auroraUtil.deleteMultiAzInstance(greenInstanceInfo.dbInstanceIdentifier(), true);
            LOGGER.finest("Deleted MultiAz Instance " + greenInstanceInfo.dbInstanceIdentifier());
          }
        }
        break;
      default:
        throw new RuntimeException("Unsupported " + this.info.getRequest().getDatabaseEngineDeployment());
    }
  }

  private void deleteCustomClusterParameterGroup(String groupName) {
    try {
      this.auroraUtil.deleteCustomClusterParameterGroup(groupName);
    } catch (Exception ex) {
      LOGGER.finest(String.format("Error deleting cluster parameter group %s. %s", groupName, ex));
    }
  }

  private static void preCreateEnvironment(int currentEnvIndex) {
    int index = currentEnvIndex + 1; // inclusive
    int endIndex = index + NUM_OR_ENV_PRE_CREATE; //  exclusive
    if (endIndex > TestEnvironmentProvider.preCreateInfos.size()) {
      endIndex = TestEnvironmentProvider.preCreateInfos.size();
    }

    while (index < endIndex) {
      EnvPreCreateInfo preCreateInfo = TestEnvironmentProvider.preCreateInfos.get(index);

      if (preCreateInfo.envPreCreateFuture == null
          && (preCreateInfo.request.getDatabaseEngineDeployment() == DatabaseEngineDeployment.AURORA
            || preCreateInfo.request.getDatabaseEngineDeployment() == DatabaseEngineDeployment.RDS
            || preCreateInfo.request.getDatabaseEngineDeployment() == DatabaseEngineDeployment.RDS_MULTI_AZ_CLUSTER)) {

        // run environment creation in advance
        int finalIndex = index;
        LOGGER.finest(() -> String.format("Pre-create environment for [%d] - %s",
            finalIndex, preCreateInfo.request.getDisplayName()));

        final TestEnvironmentConfig env = new TestEnvironmentConfig(preCreateInfo.request);

        preCreateInfo.envPreCreateFuture = envPreCreateExecutor.submit(() -> {
          final long startTime = System.nanoTime();
          try {
            initRandomBase(env);
            initDatabaseParams(env);
            initAwsCredentials(env);

            switch (env.info.getRequest().getDatabaseEngineDeployment()) {
              case RDS_MULTI_AZ_INSTANCE:
                initEnv(env);
                authorizeRunnerIpAddress(env);
                createMultiAzInstance(env);
                configureIamAccess(env);
                break;
              case RDS_MULTI_AZ_CLUSTER:
                initEnv(env);
                authorizeRunnerIpAddress(env);
                createDbCluster(env);
                configureIamAccess(env);
                break;
              case AURORA:
                initEnv(env);
                authorizeRunnerIpAddress(env);

                if (env.info.getRequest().getFeatures().contains(TestEnvironmentFeatures.BLUE_GREEN_DEPLOYMENT)) {
                  createCustomClusterParameterGroup(env);
                }
                createDbCluster(env);
                configureIamAccess(env);
                break;
              default:
                throw new NotImplementedException(env.info.getRequest().getDatabaseEngineDeployment().toString());
            }
            return env;

          } catch (Exception ex) {
            return ex;
          } finally {
            final long duration = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - startTime);
            LOGGER.finest(() -> String.format(
                "Pre-create environment task [%d] run in background for %d sec.",
                finalIndex,
                duration));
          }
        });

      }
      index++;
    }
  }
}
