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

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.command.ExecCreateCmd;
import com.github.dockerjava.api.command.ExecCreateCmdResponse;
import com.github.dockerjava.api.command.InspectContainerResponse;
import com.github.dockerjava.api.exception.DockerException;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import integration.host.TestInstanceInfo;
import java.io.IOException;
import java.util.function.Consumer;
import java.util.function.Function;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.InternetProtocol;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.ToxiproxyContainer;
import org.testcontainers.containers.output.FrameConsumerResultCallback;
import org.testcontainers.containers.output.OutputFrame;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.images.builder.dockerfile.DockerfileBuilder;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import org.testcontainers.utility.TestEnvironment;

public class ContainerHelper {

  private static final String MYSQL_CONTAINER_IMAGE_NAME = "mysql:latest";
  private static final String POSTGRES_CONTAINER_IMAGE_NAME = "postgres:latest";
  // Note: this image version may need to be occasionally updated to keep it up-to-date and prevent toxiproxy issues.
  private static final DockerImageName TOXIPROXY_IMAGE =
      DockerImageName.parse("ghcr.io/shopify/toxiproxy:latest");

  private static final int PROXY_CONTROL_PORT = 8474;
  private static final int PROXY_PORT = 8666;

  private static final String XRAY_TELEMETRY_IMAGE_NAME = "amazon/aws-xray-daemon";
  private static final String OTLP_TELEMETRY_IMAGE_NAME = "amazon/aws-otel-collector";

  public Long runCmd(GenericContainer<?> container, String... cmd)
      throws IOException, InterruptedException {
    System.out.println("==== Container console feed ==== >>>>");
    Consumer<OutputFrame> consumer = new ConsoleConsumer();
    Long exitCode = execInContainer(container, consumer, cmd);
    System.out.println("==== Container console feed ==== <<<<");
    return exitCode;
  }

  public Long runCmdInDirectory(GenericContainer<?> container, String workingDirectory, String... cmd)
      throws IOException, InterruptedException {
    System.out.println("==== Container console feed ==== >>>>");
    Consumer<OutputFrame> consumer = new ConsoleConsumer();
    Long exitCode = execInContainer(container, workingDirectory, consumer, cmd);
    System.out.println("==== Container console feed ==== <<<<");
    return exitCode;
  }

  public void runTest(GenericContainer<?> container)
      throws IOException, InterruptedException {
    runTest(container, null, null);
  }

  // Cargo manifest of the integration-test crate, as seen inside the container
  // (the workspace root is mounted at /app).
  private static final String CONTAINER_TEST_MANIFEST = "/app/test/integration/container/Cargo.toml";

  // Note: engine/deployment are intentionally NOT parameters here. Unlike the .NET
  // host (which builds a `dotnet test --filter "Engine=...&Database=..."` string),
  // the Rust container runs its entire `cargo test` suite for every provisioned
  // cell and each test self-gates at runtime from TEST_ENV_INFO_JSON. Which cells
  // exist is decided upstream by the Gradle tasks' `test-no-*` flags.
  //
  // includeTags/excludeTags are accepted for parity with the sibling host runners;
  // they are not consumed yet (Rust tests self-gate rather than filter by tag).
  public void runTest(GenericContainer<?> container, String includeTags, String excludeTags)
      throws IOException, InterruptedException {
    System.out.println("==== Container console feed ==== >>>>");
    Consumer<OutputFrame> consumer = new ConsoleConsumer(true);
    execInContainer(container, consumer, "printenv", "TEST_ENV_DESCRIPTION");

    // Compile the integration tests inside the container (build first so the run
    // step's timing reflects test execution, not compilation).
    Long exitCode = execInContainer(container, consumer,
        "cargo", "build", "--tests", "--manifest-path", CONTAINER_TEST_MANIFEST);
    assertEquals(0, exitCode, "cargo build --tests failed.");

    // Run the integration tests via `cargo test`. Each test reads TEST_ENV_INFO_JSON
    // and connects to the provisioned cluster; the exit code is 0 only if all
    // (non-ignored) tests pass.
    //
    // Flags:
    //   --nocapture       stream test stdout/stderr to the ConsoleConsumer for CI logs.
    //   --test-threads=1  run serially: readable interleaved logs, and (critically for
    //                     the proxied tests) no races on shared Toxiproxy state.
    //
    // An optional FILTER env var narrows which tests run (name substring), mirroring
    // the Go/Python host runners. When unset, all non-ignored tests run.
    final String filter = System.getenv("FILTER");

    // --no-fail-fast: without it cargo stops at the first failing test binary, so one
    // broken suite hides the results of every later one.
    final java.util.List<String> command = new java.util.ArrayList<>(java.util.List.of(
        "cargo", "test", "--no-fail-fast", "--manifest-path", CONTAINER_TEST_MANIFEST));
    if (!StringUtils.isNullOrEmpty(filter)) {
      command.add(filter);
    }
    // Everything after `--` is passed to the libtest harness.
    command.add("--");
    command.add("--nocapture");
    command.add("--test-threads=1");

    exitCode = execInContainer(container, consumer, command.toArray(new String[0]));

    System.out.println("==== Container console feed ==== <<<<");
    assertEquals(0, exitCode, "Some tests failed.");
  }

  public void debugTest(GenericContainer<?> container)
      throws IOException, InterruptedException {
    debugTest(container, null, null);
  }

  public void debugTest(GenericContainer<?> container, String includeTags, String excludeTags)
      throws IOException, InterruptedException {
    System.out.println("==== Container console feed ==== >>>>");
    Consumer<OutputFrame> consumer = new ConsoleConsumer();
    execInContainer(container, consumer, "printenv", "TEST_ENV_DESCRIPTION");

    // Run the crate's inline unit tests (fast, no cluster needed) as a debug/plumbing
    // check. Full integration tests run via runTest(). (Replaces a `dotnet test` call
    // left over from the .NET fork this host was adapted from.)
    Long exitCode = execInContainer(container, consumer,
        "cargo", "test", "--lib", "--manifest-path", CONTAINER_TEST_MANIFEST);
    System.out.println("==== Container console feed ==== <<<<");
    assertEquals(0, exitCode, "Some tests failed.");
  }

  // This container supports traces to AWS XRay.
  public GenericContainer<?> createTelemetryXrayContainer(
      String xrayAwsRegion,
      Network network,
      String networkAlias) {

    return new FixedExposedPortContainer<>(
        new ImageFromDockerfile("xray-daemon", true)
            .withDockerfileFromBuilder(
                builder -> builder
                        .from(XRAY_TELEMETRY_IMAGE_NAME)
                        .entryPoint("/xray",
                          "-t", "0.0.0.0:2000",
                          "-b", "0.0.0.0:2000",
                          "--local-mode",
                          "--log-level", "debug",
                          "--region", xrayAwsRegion)
                        .build()))
        .withExposedPort(2000)
        .waitingFor(Wait.forLogMessage(".*Starting proxy http server on 0.0.0.0:2000.*", 1))
        .withNetworkAliases(networkAlias)
        .withNetwork(network);
  }

  // This container supports traces and metrics to AWS CloudWatch/XRay
  public GenericContainer<?> createTelemetryOtlpContainer(
      Network network,
      String networkAlias) {

    return new FixedExposedPortContainer<>(DockerImageName.parse(OTLP_TELEMETRY_IMAGE_NAME))
        .withExposedPort(2000)
        .withExposedPort(1777)
        .withExposedPort(4317)
        .withExposedPort(4318)
        .waitingFor(Wait.forLogMessage(".*Everything is ready. Begin running and processing data.*", 1))
        .withNetworkAliases(networkAlias)
        .withNetwork(network)
        .withCopyFileToContainer(
            MountableFile.forHostPath("./src/test/resources/otel-config.yaml"),
            "/etc/otel-config.yaml");

  }

  public GenericContainer<?> createTestContainer(String dockerImageName, String testContainerImageName) {
    return createTestContainer(
        dockerImageName,
        testContainerImageName,
        builder -> builder // Return directly, do not append extra run commands to the docker builder.
    );
  }

  // Root of the Rust cargo workspace, relative to the host runner directory
  // (test/integration/host). Three levels up lands at the repository root.
  private static final String WORKSPACE_ROOT = "../../../";

  // RDS CA bundle used by the tests to verify TLS connections to the cluster, relative to the
  // host runner directory. Bind-mounted into the container at CONTAINER_CA_BUNDLE_PATH.
  private static final String HOST_CA_BUNDLE_PATH = "../container/rds-ca-rsa2048-g1.pem";
  // Where the CA bundle lands inside the container. MUST match RDS_CA_BUNDLE in the Rust
  // harness (test/integration/container/src/lib.rs). Kept outside /app so the workspace
  // bind-mount does not shadow it.
  private static final String CONTAINER_CA_BUNDLE_PATH = "/certs/rds-ca-rsa2048-g1.pem";

  public GenericContainer<?> createTestContainer(
      String dockerImageName,
      String testContainerImageName,
      Function<DockerfileBuilder, DockerfileBuilder> appendExtraCommandsToBuilder) {
    class FixedExposedPortContainer<T extends GenericContainer<T>> extends GenericContainer<T> {

      public FixedExposedPortContainer(ImageFromDockerfile withDockerfileFromBuilder) {
        super(withDockerfileFromBuilder);
      }

      public T withFixedExposedPort(int hostPort, int containerPort) {
        super.addFixedExposedPort(hostPort, containerPort, InternetProtocol.TCP);

        return self();
      }
    }

    // Compile-in-container model (mirrors the .NET/JDBC/Go hosts): the image carries the Rust
    // toolchain, the whole cargo workspace is mounted at /app, and the integration test binary
    // is built and run at exec time (see runTest). The entrypoint just idles so the host can
    // docker-exec build/run commands into a long-lived container.
    //
    // The image is built programmatically via DockerfileBuilder (like the JDBC/Go/.NET hosts),
    // not from a checked-in Dockerfile. A programmatic build has no build context, so files
    // cannot be COPYied in; everything is delivered at run time via bind-mounts below.
    // CARGO_TARGET_DIR keeps cargo's build output off the mounted host workspace so host and
    // container build artifacts never clash.
    return new FixedExposedPortContainer<>(
        new ImageFromDockerfile(dockerImageName, true)
            .withDockerfileFromBuilder(
                builder -> appendExtraCommandsToBuilder.apply(
                    builder
                        .from(testContainerImageName)
                        .env("CARGO_TARGET_DIR", "/tmp/rust-target")
                        // Create both mount points up front. /app is the workspace mount;
                        // /certs holds the RDS CA bundle (bind-mounted below). Docker usually
                        // auto-creates missing bind-mount parents, but creating /certs
                        // explicitly avoids relying on that behavior.
                        .run("mkdir", "-p", "/app", "/certs")
                        .workDir("/app")
                        .entryPoint("/bin/sh", "-c", "while true; do sleep 30; done;"))
                    .build()))
        .withFileSystemBind(WORKSPACE_ROOT, "/app", BindMode.READ_WRITE)
        // RDS CA bundle, delivered at run time (no build context). Read from /certs by the
        // Rust harness; kept outside /app so the workspace mount above does not shadow it.
        .withFileSystemBind(HOST_CA_BUNDLE_PATH, CONTAINER_CA_BUNDLE_PATH, BindMode.READ_ONLY)
        .withPrivilegedMode(true); // it's needed to control Linux core settings like TcpKeepAlive
  }

  protected Long execInContainer(
      GenericContainer<?> container, String workingDirectory, Consumer<OutputFrame> consumer, String... command)
      throws UnsupportedOperationException, IOException, InterruptedException {
    return execInContainer(container.getContainerInfo(), consumer, workingDirectory, command);
  }

  protected Long execInContainer(
      GenericContainer<?> container,
      Consumer<OutputFrame> consumer,
      String... command)
      throws UnsupportedOperationException, IOException, InterruptedException {
    return execInContainer(container.getContainerInfo(), consumer, null, command);
  }

  protected Long execInContainer(
      InspectContainerResponse containerInfo,
      Consumer<OutputFrame> consumer,
      String workingDir,
      String... command)
      throws UnsupportedOperationException, IOException, InterruptedException {
    if (!TestEnvironment.dockerExecutionDriverSupportsExec()) {
      // at time of writing, this is the expected result in CircleCI.
      throw new UnsupportedOperationException(
          "Your docker daemon is running the \"lxc\" driver, which doesn't support \"docker exec\".");
    }

    if (!isRunning(containerInfo)) {
      throw new IllegalStateException(
          "execInContainer can only be used while the Container is running");
    }

    final String containerId = containerInfo.getId();
    final DockerClient dockerClient = DockerClientFactory.instance().client();
    final ExecCreateCmd cmd = dockerClient
        .execCreateCmd(containerId)
        .withAttachStdout(true)
        .withAttachStderr(true)
        .withCmd(command);

    if (!StringUtils.isNullOrEmpty(workingDir)) {
      cmd.withWorkingDir(workingDir);
    }

    final ExecCreateCmdResponse execCreateCmdResponse = cmd.exec();
    try (final FrameConsumerResultCallback callback = new FrameConsumerResultCallback()) {
      callback.addConsumer(OutputFrame.OutputType.STDOUT, consumer);
      callback.addConsumer(OutputFrame.OutputType.STDERR, consumer);
      dockerClient.execStartCmd(execCreateCmdResponse.getId()).exec(callback).awaitCompletion();
    }

    return dockerClient.inspectExecCmd(execCreateCmdResponse.getId()).exec().getExitCodeLong();
  }

  protected boolean isRunning(InspectContainerResponse containerInfo) {
    try {
      return containerInfo != null
          && containerInfo.getState() != null
          && containerInfo.getState().getRunning();
    } catch (DockerException e) {
      return false;
    }
  }

  public MySQLContainer<?> createMysqlContainer(
      Network network, String networkAlias, String testDbName, String username, String password) {

    return new MySQLContainer<>(MYSQL_CONTAINER_IMAGE_NAME)
        .withNetwork(network)
        .withNetworkAliases(networkAlias)
        .withDatabaseName(testDbName)
        .withPassword(password)
        .withUsername(username)
        .withEnv("MYSQL_ROOT_PASSWORD", password)
        .withCopyFileToContainer(
            MountableFile.forHostPath("./src/test/config/standard-mysql-grant-root.sql"),
            "/docker-entrypoint-initdb.d/standard-mysql-grant-root.sql")
        .withCommand(
            "--local_infile=1",
            "--max_allowed_packet=40M",
            "--max-connections=2048",
            "--secure-file-priv=/var/lib/mysql",
            "--log_bin_trust_function_creators=1",
            "--character-set-server=utf8mb4",
            "--collation-server=utf8mb4_0900_as_cs",
            "--skip-character-set-client-handshake",
            "--log-error-verbosity=4");
  }

  public PostgreSQLContainer<?> createPostgresContainer(
      Network network, String networkAlias, String testDbName, String username, String password) {

    return new PostgreSQLContainer<>(POSTGRES_CONTAINER_IMAGE_NAME)
        .withNetwork(network)
        .withNetworkAliases(networkAlias)
        .withDatabaseName(testDbName)
        .withUsername(username)
        .withPassword(password);
  }

  public ToxiproxyContainer createAndStartProxyContainer(
      final Network network,
      String networkAlias,
      String networkUrl,
      String hostname,
      int port) throws IOException {
    final ToxiproxyContainer container =
        new ToxiproxyContainer(TOXIPROXY_IMAGE)
            .withNetwork(network)
            .withNetworkAliases(networkAlias, networkUrl);
    container.start();
    final ToxiproxyClient toxiproxyClient = new ToxiproxyClient(
        container.getHost(),
        container.getMappedPort(PROXY_CONTROL_PORT));
    this.createProxy(toxiproxyClient, hostname, port);
    return container;
  }

  public void createProxy(final ToxiproxyClient client, String hostname, int port)
      throws IOException {
    client.createProxy(
        hostname + ":" + port,
        "0.0.0.0:" + PROXY_PORT,
        hostname + ":" + port);
  }

  public ToxiproxyContainer createProxyContainer(
      final Network network, TestInstanceInfo instance, String proxyDomainNameSuffix) {
    return new ToxiproxyContainer(TOXIPROXY_IMAGE)
        .withNetwork(network)
        .withNetworkAliases(
            "proxy-instance-" + instance.getInstanceId(),
            instance.getHost() + proxyDomainNameSuffix);
  }

  public static class FixedExposedPortContainer<T extends FixedExposedPortContainer<T>> extends GenericContainer<T> {

    public FixedExposedPortContainer(ImageFromDockerfile withDockerfileFromBuilder) {
      super(withDockerfileFromBuilder);
    }

    public FixedExposedPortContainer(final DockerImageName dockerImageName) {
      super(dockerImageName);
    }

    public T withFixedExposedPort(int hostPort, int containerPort, InternetProtocol protocol) {
      super.addFixedExposedPort(hostPort, containerPort, protocol);
      return self();
    }

    public T withExposedPort(Integer port) {
      super.addExposedPort(port);
      return self();
    }
  }
}
