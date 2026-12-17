// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License").
// You may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Service utility - factory functions to instantiate a FullServiceContainer
//! with the standard plugin chain.
//!
//! Physical connections are obtained through the `ConnectionProvider` abstraction
//! in the terminal `DefaultConnectionPlugin`. The default provider delegates to
//! the `driver_dialect`; pool-based providers can intercept without changing the
//! open pipeline.

use crate::App;
#[cfg(feature = "iam")]
use crate::authentication::AwsCredentialsProviderHandler;
use crate::connection_plugin_service::traits::PluginServiceTrait;
use crate::connection_plugin_service::{PartialPluginService, PluginService, PluginServiceHolder};
use crate::connection_props::ConnectionStringParser;
use crate::connection_provider::{ConnectionProvider, ConnectionProviderManager};
use crate::core_services_container::CoreServicesContainer;
use crate::database_dialect::DatabaseDialect;
use crate::driver_dialect::DriverDialect;
use crate::errors::Error;
use crate::host_info::HostSpecBuilder;
use crate::host_list_provider::{self, HostListProviderService};
use crate::pipeline_context::PipelineContext;
use crate::plugin_manager::{build_plugin_chain, run_open};
use crate::plugins::connection_plugin::chain_has_blue_green;
use crate::profile::ConfigurationProfile;
use crate::properties::Properties;
use crate::rds_utils;
use crate::service_container::FullServiceContainer;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

/// Resolve the connection provider manager. Precedence: the App custom-slot
/// provider takes priority, else the resolved profile's effective-slot provider,
/// else the default driver-backed provider. All slots are shared `Arc` instances.
fn resolve_connection_provider_manager<D>(
    connection_provider: Option<Arc<dyn ConnectionProvider<D>>>,
    configuration_profile: Option<&ConfigurationProfile<D>>,
) -> ConnectionProviderManager<D>
where
    D: DriverDialect,
{
    let provider = connection_provider
        .or_else(|| configuration_profile.and_then(|profile| profile.connection_provider()));

    match provider {
        Some(provider) => ConnectionProviderManager::<D>::with_connection_provider(provider),
        None => ConnectionProviderManager::<D>::new(),
    }
}

/// Merge a profile's property presets into the connection's properties. Presets are
/// defaults: a value the connection string already sets wins.
fn apply_property_presets(props: &mut Properties, presets: &Properties) {
    for (k, v) in presets.iter() {
        if props.get(k).is_none() {
            props.set(k, v);
        }
    }
}

/// Create a standard service container with the default plugin chain.
/// Parses the connection string into Properties, then runs the open pipeline.
///
/// The application-scoped handles (core services, credentials handler, custom
/// connection provider) come from `app`, so this signature does not change with
/// the core crate's Cargo features: a driver crate that did not enable `iam`
/// still compiles when another crate in the build turns it on.
/// `configuration_profile` is the optional per-connection profile.
pub async fn create_standard_service_container<D, P>(
    driver_dialect: D,
    parser: P,
    conn_str: &str,
    app: &App<D>,
    configuration_profile: Option<Arc<ConfigurationProfile<D>>>,
) -> Result<FullServiceContainer<D, P>, Error>
where
    D: DriverDialect + std::fmt::Debug + Clone + 'static,
    P: ConnectionStringParser + Clone + 'static,
{
    let core_services = app.core_services();
    #[cfg(feature = "iam")]
    let credentials_handler = app.credentials_handler();
    let connection_provider = app.connection_provider();
    log::debug!("[ServiceUtility] create_standard_service_container() called");

    log::debug!("[ServiceUtility] parsing connection string into Properties");

    let mut props = parser.parse(conn_str)?;
    if let Some(profile) = &configuration_profile
        && let Some(presets) = &profile.property_presets
    {
        apply_property_presets(&mut props, presets);
    }

    let plugin_service = PluginService::<D>::new(
        props.clone(),
        conn_str.to_string(),
        driver_dialect.database_family(),
        configuration_profile.as_ref().and_then(|p| p.dialect),
    )?;

    log::debug!("[ServiceUtility] building plugin chain");
    let plugins = build_plugin_chain(
        &props,
        configuration_profile.as_deref(),
        driver_dialect.network_bound_methods(),
    )?;

    // Set up the host list provider.
    let dialect_enum = PluginServiceTrait::dialect(&plugin_service);
    let dialect_arc = Arc::new(driver_dialect.clone());
    let parser_arc = Arc::new(parser.clone());
    let connect_fn = host_list_provider::build_monitoring_connect_fn(
        Arc::clone(&dialect_arc),
        Arc::clone(&parser_arc),
        conn_str.to_string(),
        dialect_enum,
        configuration_profile.clone(),
        Arc::clone(&core_services),
        #[cfg(feature = "iam")]
        credentials_handler.clone(),
    );

    // Built here because this is where the owned handles a plugin chain needs exist, and
    // installed on the shared container under this connection's `bgd_id` so every chain
    // that serves the same deployment resolves the same factory. Only a chain that holds
    // the plugin installs one, since nothing else reads it.
    if chain_has_blue_green(plugins.as_slice()) {
        core_services.set_bg_connect_factory(
            crate::plugins::blue_green_plugin::resolve_bgd_id(&props),
            || {
                crate::monitoring::blue_green::MonitorConnectContext::new(
                    Arc::clone(&dialect_arc),
                    Arc::clone(&parser_arc),
                    conn_str.to_string(),
                    configuration_profile.clone(),
                    Arc::downgrade(&core_services),
                    #[cfg(feature = "iam")]
                    credentials_handler.clone(),
                )
                .into_factory()
            },
        );
    }
    let provider = host_list_provider::create_host_list_provider(
        dialect_enum,
        &props,
        plugin_service.dialect_confirmed_flag(),
        Some(connect_fn.clone()),
        Arc::clone(&core_services),
    )?;
    plugin_service.set_host_list_provider(provider);
    plugin_service.set_monitoring_connect_fn(connect_fn);

    // The host from the connection URL, handed to the open pipeline as-is. Plugins
    // decide where the connection actually goes — substituting a cluster endpoint
    // with an instance endpoint from the topology, for example — and the host that
    // was reached is read back after the pipeline returns. Resolving a host from the
    // topology here would hide the endpoint type from those plugins and send every
    // connection to the writer.
    let mut url_host = HostSpecBuilder::from_properties(&props).build()?;
    url_host.role = rds_utils::default_role_for_endpoint(&url_host.host);
    log::debug!(
        "[ServiceUtility] connection URL host: {}:{} role={:?}",
        url_host.host,
        url_host.port,
        url_host.role
    );
    plugin_service.set_initial_connection_host_spec(url_host.clone());

    log::debug!("[ServiceUtility] refreshing host list (topology discovery)");
    // Kept non-fatal: topology is not reachable until a connection exists, and the
    // connection string host is a usable starting point. Reported at warning level
    // because the consequences are not obvious — without topology there is one known
    // host, so reader routing, failover, and blue/green host discovery all degrade to
    // that single endpoint.
    if let Err(e) = plugin_service
        .refresh_host_list(plugins.as_slice(), &props)
        .await
    {
        log::warn!(
            "[ServiceUtility] initial topology refresh failed; continuing with the \
             connection string host only, so features that depend on topology \
             (reader routing, failover, blue/green discovery) will be limited: {e}"
        );
    }

    let connection_provider_manager =
        resolve_connection_provider_manager(connection_provider, configuration_profile.as_deref());

    // Wrap the full service in a holder so it can be borrowed by the pipeline
    // context and later moved into the container.
    let holder = PluginServiceHolder::Full(plugin_service);

    // Build the pipeline context for the open call.
    let ctx = PipelineContext::new(
        props.clone(),
        &driver_dialect,
        &parser,
        &holder,
        Arc::clone(&core_services),
        &connection_provider_manager,
        #[cfg(feature = "iam")]
        credentials_handler.as_deref(),
    );

    log::debug!("[ServiceUtility] running open pipeline");
    let wrapper = run_open::<D, P>(plugins.as_slice(), &url_host, &ctx, None, true).await?;
    drop(ctx);

    // Snapshot the URL host for the metadata connection before it is moved into
    // connection registration.
    #[cfg(feature = "kms")]
    let encryption_host = url_host.clone();

    log::debug!("[ServiceUtility] post-connect: registering initial connection");
    // A plugin may have routed the connection to a different host than the one the
    // open pipeline was called with. Register the connection against the host it
    // actually landed on.
    let connected_host = holder.routed_host_spec().unwrap_or(url_host);
    let plugin_service = holder.expect_full();
    log::debug!(
        "[ServiceUtility] connection routed to {}:{} role={:?}",
        connected_host.host,
        connected_host.port,
        connected_host.role
    );
    plugin_service
        .set_initial_connection(plugins.as_slice(), wrapper, connected_host, None)
        .await;
    // The routing record has been consumed. Clear it so a later reader cannot mistake a
    // stale entry for a host the open pipeline just routed to.
    holder.set_routed_host_spec(None);

    log::debug!("[ServiceUtility] refreshing host list (post-connect topology update)");
    plugin_service
        .refresh_host_list(plugins.as_slice(), &props)
        .await?;

    // Build per-connection encryption services and hand them to the KMS plugin
    // before the container is assembled, while the owned handles a dedicated
    // metadata connection needs are still in scope. A chain without the KMS
    // plugin is left unchanged.
    #[cfg(feature = "kms")]
    attach_encryption_services(
        &plugins,
        Arc::clone(&dialect_arc),
        Arc::clone(&parser_arc),
        conn_str,
        &props,
        &encryption_host,
        PluginServiceTrait::dialect(plugin_service),
        configuration_profile.clone(),
        Arc::clone(&core_services),
        #[cfg(feature = "iam")]
        credentials_handler.clone(),
    )
    .await?;

    log::debug!("[ServiceUtility] create_standard_service_container() completed");
    let container = FullServiceContainer::new(
        plugins,
        holder,
        driver_dialect,
        parser,
        core_services,
        configuration_profile,
        connection_provider_manager,
        #[cfg(feature = "iam")]
        credentials_handler,
    );

    Ok(container)
}

/// Whether the built plugin chain contains the KMS encryption plugin.
#[cfg(feature = "kms")]
fn chain_has_kms_plugin(plugins: &crate::plugin_manager::PluginChain) -> bool {
    use crate::plugins::kms_encryption::kms_encryption_plugin::KMS_ENCRYPTION_PLUGIN_CODE;
    plugins
        .as_slice()
        .iter()
        .any(|p| p.plugin_code() == Some(KMS_ENCRYPTION_PLUGIN_CODE))
}

/// Build per-connection encryption services and attach them to the KMS plugin
/// when it is in the chain.
///
/// Builds the resolved configuration (fail-fast), an empty metadata manager, the
/// real KMS-backed data-key source, and the audit logger, then attaches a
/// metadata bootstrap carrying a dedicated metadata connection source so the
/// plugin can lazily validate the schema, load the index, and start the
/// background refresh on the first statement. When the KMS plugin is absent the
/// chain is left untouched.
#[cfg(feature = "kms")]
#[allow(clippy::too_many_arguments)]
async fn attach_encryption_services<D, P>(
    plugins: &crate::plugin_manager::PluginChain,
    dialect_arc: Arc<D>,
    parser_arc: Arc<P>,
    conn_str: &str,
    props: &Properties,
    host: &crate::host_info::HostSpec,
    db_dialect: DatabaseDialect,
    configuration_profile: Option<Arc<ConfigurationProfile<D>>>,
    core_services: Arc<CoreServicesContainer>,
    #[cfg(feature = "iam")] credentials_handler: Option<Arc<dyn AwsCredentialsProviderHandler>>,
) -> Result<(), Error>
where
    D: DriverDialect + std::fmt::Debug + Clone + 'static,
    P: ConnectionStringParser + Clone + 'static,
{
    use aws_config::BehaviorVersion;
    use aws_config::Region;

    use crate::plugins::kms_encryption::audit_logger::AuditLogger;
    use crate::plugins::kms_encryption::config::EncryptionConfig;
    use crate::plugins::kms_encryption::key_management::{DataKeyCache, KeyManager, SdkKmsClient};
    use crate::plugins::kms_encryption::metadata::{
        MetadataManager, WrapperKeyStorage, WrapperMetadataBootstrap, WrapperMetadataSource,
    };
    use crate::plugins::kms_encryption::services::{EncryptionServices, KeyManagerDataKeySource};

    if !chain_has_kms_plugin(plugins) {
        return Ok(());
    }

    // Fail-fast resolve of the configuration from this connection's properties.
    let config = EncryptionConfig::from_properties(props, |k| std::env::var(k).ok())?;
    let schema = config.encryption_metadata_schema.clone();

    // The dedicated metadata connection source, shared by the metadata executor
    // and the key storage. Its chain excludes the KMS plugin.
    let source = Arc::new(WrapperMetadataSource::new(
        dialect_arc,
        parser_arc,
        conn_str.to_string(),
        configuration_profile,
        core_services,
        db_dialect,
        host.clone(),
        props.clone(),
        schema,
        #[cfg(feature = "iam")]
        credentials_handler,
    ));

    // Load AWS config for the KMS client in the configured region.
    let sdk_config = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new(config.kms_region.clone()))
        .load()
        .await;

    let kms_client = SdkKmsClient::from_conf(&sdk_config, config.kms_endpoint.as_deref());
    let key_storage = WrapperKeyStorage::new(Arc::clone(&source));
    let cache = DataKeyCache::with_enabled(
        config.data_key_cache_max_size,
        config.data_key_cache_expiration,
        config.data_key_cache_enabled,
    );
    let key_manager = KeyManager::new(
        kms_client,
        key_storage,
        cache,
        config.key_management_max_retries,
        config.key_management_retry_backoff_base,
    );

    let background_refresh = config.background_refresh_enabled();
    let bootstrap = WrapperMetadataBootstrap::new(
        Arc::clone(&source),
        config.metadata_cache_refresh_interval,
        background_refresh,
    );

    let audit = AuditLogger::new(config.audit_logging_enabled);
    let services = EncryptionServices::new(
        config,
        MetadataManager::new(source.schema().clone()),
        Box::new(KeyManagerDataKeySource::new(key_manager)),
        audit,
    )
    .with_metadata_bootstrap(Box::new(bootstrap));

    // The chain was built for this connection a moment ago, so its KMS plugin
    // has no services yet.
    let attached =
        crate::plugins::kms_encryption::attach_encryption_services(plugins, Arc::new(services));
    debug_assert!(attached, "a freshly built KMS plugin has no services");
    Ok(())
}

/// Create a minimal service container for monitors.
///
/// Unlike [`create_standard_service_container`], this does not run the open
/// pipeline — monitors open their own connections on demand via `force_connect`.
#[allow(clippy::too_many_arguments)]
pub fn create_monitor_service_container<D, P>(
    driver_dialect: D,
    parser: P,
    props: Properties,
    original_url: &str,
    dialect: DatabaseDialect,
    core_services: Arc<CoreServicesContainer>,
    #[cfg(feature = "iam")] credentials_handler: Option<Arc<dyn AwsCredentialsProviderHandler>>,
    connection_provider: Option<Arc<dyn ConnectionProvider<D>>>,
    configuration_profile: Option<Arc<ConfigurationProfile<D>>>,
) -> Result<FullServiceContainer<D, P>, Error>
where
    D: DriverDialect + std::fmt::Debug + 'static,
    P: ConnectionStringParser + 'static,
{
    log::debug!("[ServiceUtility] create_monitor_service_container() called");

    let partial = PartialPluginService::new(props.clone(), original_url.to_string(), dialect);

    let dialect_confirmed = Arc::new(AtomicBool::new(true));
    let provider = host_list_provider::create_host_list_provider(
        dialect,
        &props,
        dialect_confirmed,
        None,
        Arc::clone(&core_services),
    )?;
    partial.set_host_list_provider(provider);

    let plugins = build_plugin_chain(
        &props,
        configuration_profile.as_deref(),
        driver_dialect.network_bound_methods(),
    )?;

    let connection_provider_manager =
        resolve_connection_provider_manager(connection_provider, configuration_profile.as_deref());

    log::debug!("[ServiceUtility] create_monitor_service_container() completed");
    Ok(FullServiceContainer::new(
        plugins,
        PluginServiceHolder::Partial(partial),
        driver_dialect,
        parser,
        core_services,
        configuration_profile,
        connection_provider_manager,
        #[cfg(feature = "iam")]
        credentials_handler,
    ))
}

#[cfg(test)]
mod preset_tests {
    use super::*;

    #[test]
    fn presets_fill_unset_properties() {
        let mut props = Properties::new();
        let mut presets = Properties::new();
        presets.set("connect_timeout", "10000");
        apply_property_presets(&mut props, &presets);
        assert_eq!(props.get("connect_timeout"), Some("10000"));
    }

    #[test]
    fn user_values_win_over_presets() {
        let mut props = Properties::new();
        props.set("connect_timeout", "2500");
        let mut presets = Properties::new();
        presets.set("connect_timeout", "10000");
        apply_property_presets(&mut props, &presets);
        assert_eq!(props.get("connect_timeout"), Some("2500"));
    }
}
