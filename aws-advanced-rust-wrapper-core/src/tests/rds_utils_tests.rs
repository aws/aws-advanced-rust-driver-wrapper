use crate::rds_utils::{RdsUrlType, RdsUtils};
use proptest::prelude::*;

#[test]
fn test_is_rds() {
    // Should return true for all RDS variants
    assert!(RdsUrlType::RdsWriterCluster.is_rds());
    assert!(RdsUrlType::RdsReaderCluster.is_rds());
    assert!(RdsUrlType::RdsCustomCluster.is_rds());
    assert!(RdsUrlType::RdsProxy.is_rds());
    assert!(RdsUrlType::RdsProxyEndpoint.is_rds());
    assert!(RdsUrlType::RdsInstance.is_rds());
    assert!(RdsUrlType::RdsAuroraLimitlessDbShardGroup.is_rds());

    // Should return false for non-RDS variants
    assert!(!RdsUrlType::IpAddress.is_rds());
    assert!(!RdsUrlType::Other.is_rds());
}

#[test]
fn test_is_rds_cluster() {
    // Should return true for cluster variants
    assert!(RdsUrlType::RdsWriterCluster.is_rds_cluster());
    assert!(RdsUrlType::RdsReaderCluster.is_rds_cluster());
    assert!(RdsUrlType::RdsCustomCluster.is_rds_cluster());

    // Should return false for non-cluster variants
    assert!(!RdsUrlType::IpAddress.is_rds_cluster());
    assert!(!RdsUrlType::RdsProxy.is_rds_cluster());
    assert!(!RdsUrlType::RdsProxyEndpoint.is_rds_cluster());
    assert!(!RdsUrlType::RdsInstance.is_rds_cluster());
    assert!(!RdsUrlType::RdsAuroraLimitlessDbShardGroup.is_rds_cluster());
    assert!(!RdsUrlType::Other.is_rds_cluster());
}

#[test]
fn test_has_region() {
    // Should return true for all RDS variants (same as is_rds)
    assert!(RdsUrlType::RdsWriterCluster.has_region());
    assert!(RdsUrlType::RdsReaderCluster.has_region());
    assert!(RdsUrlType::RdsCustomCluster.has_region());
    assert!(RdsUrlType::RdsProxy.has_region());
    assert!(RdsUrlType::RdsProxyEndpoint.has_region());
    assert!(RdsUrlType::RdsInstance.has_region());
    assert!(RdsUrlType::RdsAuroraLimitlessDbShardGroup.has_region());

    // Should return false for non-RDS variants
    assert!(!RdsUrlType::IpAddress.has_region());
    assert!(!RdsUrlType::Other.has_region());
}


// --- Tests for RdsUtils ---

#[test]
fn test_remove_port() {
    assert_eq!(RdsUtils::remove_port(""), "");
    assert_eq!(RdsUtils::remove_port("host"), "host");
    assert_eq!(RdsUtils::remove_port("host:5432"), "host");
    assert_eq!(
        RdsUtils::remove_port("my-cluster.cluster-abc123.us-east-1.rds.amazonaws.com:3306"),
        "my-cluster.cluster-abc123.us-east-1.rds.amazonaws.com"
    );
}

#[test]
fn test_identify_rds_type_empty() {
    let utils = RdsUtils::new();
    assert_eq!(utils.identify_rds_type(""), RdsUrlType::Other);
    assert_eq!(utils.identify_rds_type("   "), RdsUrlType::Other);
}

#[test]
fn test_identify_rds_type_ipv4() {
    let utils = RdsUtils::new();
    assert_eq!(utils.identify_rds_type("192.168.1.1"), RdsUrlType::IpAddress);
    assert_eq!(utils.identify_rds_type("10.0.0.1"), RdsUrlType::IpAddress);
    assert_eq!(utils.identify_rds_type("255.255.255.255"), RdsUrlType::IpAddress);
}

#[test]
fn test_identify_rds_type_ipv6() {
    let utils = RdsUtils::new();
    assert_eq!(
        utils.identify_rds_type("2001:0db8:85a3:0000:0000:8a2e:0370:7334"),
        RdsUrlType::IpAddress
    );
    assert_eq!(utils.identify_rds_type("::1"), RdsUrlType::IpAddress);
    assert_eq!(utils.identify_rds_type("[::1]"), RdsUrlType::IpAddress);
}

#[test]
fn test_identify_rds_type_writer_cluster() {
    let utils = RdsUtils::new();
    assert_eq!(
        utils.identify_rds_type("my-cluster.cluster-abc123.us-east-1.rds.amazonaws.com"),
        RdsUrlType::RdsWriterCluster
    );
    // China format
    assert_eq!(
        utils.identify_rds_type("my-cluster.cluster-abc123.rds.cn-north-1.amazonaws.com.cn"),
        RdsUrlType::RdsWriterCluster
    );
    // Old China format
    assert_eq!(
        utils.identify_rds_type("my-cluster.cluster-abc123.cn-north-1.rds.amazonaws.com.cn"),
        RdsUrlType::RdsWriterCluster
    );
    // GovCloud
    assert_eq!(
        utils.identify_rds_type(
            "my-cluster.cluster-abc123.rds.us-gov-west-1.amazonaws.com"
        ),
        RdsUrlType::RdsWriterCluster
    );
}

#[test]
fn test_identify_rds_type_reader_cluster() {
    let utils = RdsUtils::new();
    assert_eq!(
        utils.identify_rds_type("my-cluster.cluster-ro-abc123.us-east-1.rds.amazonaws.com"),
        RdsUrlType::RdsReaderCluster
    );
    // China format
    assert_eq!(
        utils.identify_rds_type(
            "my-cluster.cluster-ro-abc123.rds.cn-north-1.amazonaws.com.cn"
        ),
        RdsUrlType::RdsReaderCluster
    );
}

#[test]
fn test_identify_rds_type_custom_cluster() {
    let utils = RdsUtils::new();
    assert_eq!(
        utils.identify_rds_type(
            "my-alias.cluster-custom-abc123.us-east-1.rds.amazonaws.com"
        ),
        RdsUrlType::RdsCustomCluster
    );
}

#[test]
fn test_identify_rds_type_proxy() {
    let utils = RdsUtils::new();
    assert_eq!(
        utils.identify_rds_type("my-proxy.proxy-abc123.us-east-1.rds.amazonaws.com"),
        RdsUrlType::RdsProxy
    );
}

#[test]
fn test_identify_rds_type_proxy_endpoint() {
    let utils = RdsUtils::new();
    assert_eq!(
        utils.identify_rds_type(
            "my-endpoint.endpoint.proxy-abc123.us-east-1.rds.amazonaws.com"
        ),
        RdsUrlType::RdsProxyEndpoint
    );
}

#[test]
fn test_identify_rds_type_instance() {
    let utils = RdsUtils::new();
    assert_eq!(
        utils.identify_rds_type("my-instance.abc123.us-east-1.rds.amazonaws.com"),
        RdsUrlType::RdsInstance
    );
}

#[test]
fn test_identify_rds_type_limitless_shard_group() {
    let utils = RdsUtils::new();
    assert_eq!(
        utils.identify_rds_type("my-cluster.shardgrp-abc123.us-east-1.rds.amazonaws.com"),
        RdsUrlType::RdsAuroraLimitlessDbShardGroup
    );
}

#[test]
fn test_identify_rds_type_other() {
    let utils = RdsUtils::new();
    assert_eq!(utils.identify_rds_type("example.com"), RdsUrlType::Other);
    assert_eq!(
        utils.identify_rds_type("my-lb.elb.us-east-1.amazonaws.com"),
        RdsUrlType::Other
    );
}

#[test]
fn test_identify_rds_type_with_port() {
    let utils = RdsUtils::new();
    assert_eq!(
        utils.identify_rds_type("my-cluster.cluster-abc123.us-east-1.rds.amazonaws.com:5432"),
        RdsUrlType::RdsWriterCluster
    );
    assert_eq!(
        utils.identify_rds_type("192.168.1.1:3306"),
        RdsUrlType::IpAddress
    );
}

#[test]
fn test_identify_rds_type_fips() {
    let utils = RdsUtils::new();
    assert_eq!(
        utils.identify_rds_type(
            "my-cluster.cluster-abc123.us-east-1.rds-fips.amazonaws.com"
        ),
        RdsUrlType::RdsWriterCluster
    );
}


// =========================================================================
// Property-based tests (proptest)
// =========================================================================

/// Generates a random alphanumeric+hyphen string suitable for cluster/instance IDs.
fn arb_identifier() -> impl Strategy<Value = String> {
    "[a-z][a-z0-9\\-]{2,20}".prop_filter("no trailing hyphen", |s| !s.ends_with('-'))
}

/// Generates a random alphanumeric dns suffix (like the random ID in cluster endpoints).
fn arb_dns_suffix() -> impl Strategy<Value = String> {
    "[a-z0-9]{8,12}"
}

/// Generates a region from a realistic set.
fn arb_region() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("us-east-1".to_string()),
        Just("us-west-2".to_string()),
        Just("eu-west-1".to_string()),
        Just("ap-southeast-1".to_string()),
        Just("cn-north-1".to_string()),
        Just("cn-northwest-1".to_string()),
        Just("us-gov-west-1".to_string()),
        Just("us-gov-east-1".to_string()),
    ]
}

proptest! {
    // Feature: rds-url-utilities, Property 1: Classification Correctness
    #[test]
    fn prop_classification_correctness(
        id in arb_identifier(),
        suffix in arb_dns_suffix(),
        region in arb_region(),
    ) {
        let utils = RdsUtils::new();

        // Writer cluster
        let writer = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
        prop_assert_eq!(utils.identify_rds_type(&writer), RdsUrlType::RdsWriterCluster);

        // Reader cluster
        let reader = format!("{}.cluster-ro-{}.{}.rds.amazonaws.com", id, suffix, region);
        prop_assert_eq!(utils.identify_rds_type(&reader), RdsUrlType::RdsReaderCluster);

        // Custom cluster
        let custom = format!("{}.cluster-custom-{}.{}.rds.amazonaws.com", id, suffix, region);
        prop_assert_eq!(utils.identify_rds_type(&custom), RdsUrlType::RdsCustomCluster);

        // Proxy
        let proxy = format!("{}.proxy-{}.{}.rds.amazonaws.com", id, suffix, region);
        prop_assert_eq!(utils.identify_rds_type(&proxy), RdsUrlType::RdsProxy);

        // Proxy endpoint
        let proxy_ep = format!("{}.endpoint.proxy-{}.{}.rds.amazonaws.com", id, suffix, region);
        prop_assert_eq!(utils.identify_rds_type(&proxy_ep), RdsUrlType::RdsProxyEndpoint);

        // Instance
        let instance = format!("{}.{}.{}.rds.amazonaws.com", id, suffix, region);
        prop_assert_eq!(utils.identify_rds_type(&instance), RdsUrlType::RdsInstance);

        // Limitless shard group
        let shard = format!("{}.shardgrp-{}.{}.rds.amazonaws.com", id, suffix, region);
        prop_assert_eq!(utils.identify_rds_type(&shard), RdsUrlType::RdsAuroraLimitlessDbShardGroup);
    }

    // Feature: rds-url-utilities, Property 2: Boolean Query Consistency
    #[test]
    fn prop_boolean_query_consistency(
        id in arb_identifier(),
        suffix in arb_dns_suffix(),
        region in arb_region(),
    ) {
        let utils = RdsUtils::new();

        // Writer cluster
        let writer = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
        let rds_type = utils.identify_rds_type(&writer);
        prop_assert_eq!(rds_type, RdsUrlType::RdsWriterCluster);
        prop_assert!(utils.is_writer_cluster_dns(&writer));
        prop_assert!(utils.is_rds_cluster_dns(&writer));
        prop_assert!(utils.is_rds_dns(&writer));
        prop_assert!(!utils.is_reader_cluster_dns(&writer));
        prop_assert!(!utils.is_rds_custom_cluster_dns(&writer));
        prop_assert!(!utils.is_rds_proxy_dns(&writer));
        prop_assert!(!utils.is_rds_instance(&writer));

        // Reader cluster
        let reader = format!("{}.cluster-ro-{}.{}.rds.amazonaws.com", id, suffix, region);
        let rds_type = utils.identify_rds_type(&reader);
        prop_assert_eq!(rds_type, RdsUrlType::RdsReaderCluster);
        prop_assert!(utils.is_reader_cluster_dns(&reader));
        prop_assert!(utils.is_rds_cluster_dns(&reader));
        prop_assert!(utils.is_rds_dns(&reader));
        prop_assert!(!utils.is_writer_cluster_dns(&reader));
        prop_assert!(!utils.is_rds_instance(&reader));

        // Custom cluster
        let custom = format!("{}.cluster-custom-{}.{}.rds.amazonaws.com", id, suffix, region);
        let rds_type = utils.identify_rds_type(&custom);
        prop_assert_eq!(rds_type, RdsUrlType::RdsCustomCluster);
        prop_assert!(utils.is_rds_custom_cluster_dns(&custom));
        prop_assert!(utils.is_rds_dns(&custom));
        prop_assert!(!utils.is_writer_cluster_dns(&custom));
        prop_assert!(!utils.is_reader_cluster_dns(&custom));
        prop_assert!(!utils.is_rds_instance(&custom));

        // Proxy
        let proxy = format!("{}.proxy-{}.{}.rds.amazonaws.com", id, suffix, region);
        let rds_type = utils.identify_rds_type(&proxy);
        prop_assert_eq!(rds_type, RdsUrlType::RdsProxy);
        prop_assert!(utils.is_rds_proxy_dns(&proxy));
        prop_assert!(utils.is_rds_dns(&proxy));
        prop_assert!(!utils.is_writer_cluster_dns(&proxy));
        prop_assert!(!utils.is_rds_instance(&proxy));

        // Instance
        let instance = format!("{}.{}.{}.rds.amazonaws.com", id, suffix, region);
        let rds_type = utils.identify_rds_type(&instance);
        prop_assert_eq!(rds_type, RdsUrlType::RdsInstance);
        prop_assert!(utils.is_rds_instance(&instance));
        prop_assert!(utils.is_rds_dns(&instance));
        prop_assert!(!utils.is_writer_cluster_dns(&instance));
        prop_assert!(!utils.is_reader_cluster_dns(&instance));
        prop_assert!(!utils.is_rds_proxy_dns(&instance));

        // Limitless shard group
        let shard = format!("{}.shardgrp-{}.{}.rds.amazonaws.com", id, suffix, region);
        let rds_type = utils.identify_rds_type(&shard);
        prop_assert_eq!(rds_type, RdsUrlType::RdsAuroraLimitlessDbShardGroup);
        prop_assert!(utils.is_limitless_db_shard_group_dns(&shard));
        prop_assert!(utils.is_rds_dns(&shard));
        prop_assert!(!utils.is_rds_instance(&shard));
    }

    // Feature: rds-url-utilities, Property 3: Port Stripping Transparency
    #[test]
    fn prop_port_stripping_transparency(
        id in arb_identifier(),
        suffix in arb_dns_suffix(),
        region in arb_region(),
        port in 1u16..=65535u16,
    ) {
        let utils = RdsUtils::new();

        let host = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
        let host_with_port = format!("{}:{}", host, port);

        prop_assert_eq!(
            utils.identify_rds_type(&host_with_port),
            utils.identify_rds_type(&host)
        );

        // Also test with instance endpoint
        let instance_host = format!("{}.{}.{}.rds.amazonaws.com", id, suffix, region);
        let instance_with_port = format!("{}:{}", instance_host, port);
        prop_assert_eq!(
            utils.identify_rds_type(&instance_with_port),
            utils.identify_rds_type(&instance_host)
        );
    }

    // Feature: rds-url-utilities, Property 4: Cluster ID Round-Trip
    #[test]
    fn prop_cluster_id_round_trip(
        id in arb_identifier(),
        suffix in arb_dns_suffix(),
        region in arb_region(),
    ) {
        let utils = RdsUtils::new();

        // Writer cluster
        let writer = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
        prop_assert_eq!(utils.get_rds_cluster_id(&writer), Some(id.clone()));

        // Reader cluster
        let reader = format!("{}.cluster-ro-{}.{}.rds.amazonaws.com", id, suffix, region);
        prop_assert_eq!(utils.get_rds_cluster_id(&reader), Some(id.clone()));

        // Custom cluster
        let custom = format!("{}.cluster-custom-{}.{}.rds.amazonaws.com", id, suffix, region);
        prop_assert_eq!(utils.get_rds_cluster_id(&custom), Some(id.clone()));

        // Proxy (also has a cluster ID via dns-group)
        let proxy = format!("{}.proxy-{}.{}.rds.amazonaws.com", id, suffix, region);
        prop_assert_eq!(utils.get_rds_cluster_id(&proxy), Some(id.clone()));

        // Instance endpoint should NOT have a cluster ID
        let instance = format!("{}.{}.{}.rds.amazonaws.com", id, suffix, region);
        prop_assert_eq!(utils.get_rds_cluster_id(&instance), None);
    }

    // Feature: rds-url-utilities, Property 5: Instance ID Round-Trip
    #[test]
    fn prop_instance_id_round_trip(
        id in arb_identifier(),
        suffix in arb_dns_suffix(),
        region in arb_region(),
    ) {
        let utils = RdsUtils::new();

        // Instance endpoint should return the instance ID
        let instance = format!("{}.{}.{}.rds.amazonaws.com", id, suffix, region);
        prop_assert_eq!(utils.get_rds_instance_id(&instance), Some(id.clone()));

        // Cluster endpoints should NOT return an instance ID
        let writer = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
        prop_assert_eq!(utils.get_rds_instance_id(&writer), None);

        let reader = format!("{}.cluster-ro-{}.{}.rds.amazonaws.com", id, suffix, region);
        prop_assert_eq!(utils.get_rds_instance_id(&reader), None);
    }

    // Feature: rds-url-utilities, Property 6: Region Round-Trip
    #[test]
    fn prop_region_round_trip(
        id in arb_identifier(),
        suffix in arb_dns_suffix(),
        region in arb_region(),
    ) {
        let utils = RdsUtils::new();

        // Writer cluster
        let writer = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
        prop_assert_eq!(utils.get_rds_region(&writer), Some(region.clone()));

        // Reader cluster
        let reader = format!("{}.cluster-ro-{}.{}.rds.amazonaws.com", id, suffix, region);
        prop_assert_eq!(utils.get_rds_region(&reader), Some(region.clone()));

        // Instance
        let instance = format!("{}.{}.{}.rds.amazonaws.com", id, suffix, region);
        prop_assert_eq!(utils.get_rds_region(&instance), Some(region.clone()));

        // Non-RDS hostname should return None
        prop_assert_eq!(utils.get_rds_region("example.com"), None);
    }

    // Feature: rds-url-utilities, Property 7: Instance Host Pattern Derivation
    #[test]
    fn prop_instance_host_pattern_derivation(
        id in arb_identifier(),
        suffix in arb_dns_suffix(),
        region in arb_region(),
    ) {
        let utils = RdsUtils::new();

        // For any RDS hostname, get_rds_instance_host_pattern should return "?." + domain
        let writer = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
        let pattern = utils.get_rds_instance_host_pattern(&writer);
        prop_assert!(pattern.starts_with("?."), "Pattern should start with '?.' but got: {}", pattern);

        let expected_domain = format!("{}.{}.rds.amazonaws.com", suffix, region);
        prop_assert_eq!(pattern, format!("?.{}", expected_domain));

        // Non-RDS hostname should return "?"
        prop_assert_eq!(utils.get_rds_instance_host_pattern("example.com"), "?".to_string());
    }

    // Feature: rds-url-utilities, Property 8: DNS Pattern Validity
    #[test]
    fn prop_dns_pattern_validity(s in ".*") {
        let result = RdsUtils::is_dns_pattern_valid(&s);
        prop_assert_eq!(result, s.contains('?'));
    }

    // Feature: rds-url-utilities, Property 9: Same Region Comparison
    #[test]
    fn prop_same_region_comparison(
        id1 in arb_identifier(),
        id2 in arb_identifier(),
        suffix1 in arb_dns_suffix(),
        suffix2 in arb_dns_suffix(),
        region1 in arb_region(),
        region2 in arb_region(),
    ) {
        let utils = RdsUtils::new();

        let host1 = format!("{}.cluster-{}.{}.rds.amazonaws.com", id1, suffix1, region1);
        let host2 = format!("{}.cluster-{}.{}.rds.amazonaws.com", id2, suffix2, region2);

        if region1.eq_ignore_ascii_case(&region2) {
            prop_assert!(utils.is_same_region(&host1, &host2));
        } else {
            prop_assert!(!utils.is_same_region(&host1, &host2));
        }

        // Non-RDS host should always return false
        prop_assert!(!utils.is_same_region(&host1, "example.com"));
        prop_assert!(!utils.is_same_region("example.com", &host2));
    }

    // Feature: rds-url-utilities, Property 10: Prepare Host Function Transparency
    #[test]
    fn prop_prepare_host_function_transparency(
        id in arb_identifier(),
        suffix in arb_dns_suffix(),
        region in arb_region(),
    ) {
        // Register a deterministic transformation that uppercases the host
        let utils_with_func = RdsUtils::new();
        utils_with_func.set_prepare_host_func(|host: &str| Some(host.to_lowercase()));

        let utils_plain = RdsUtils::new();

        // Use a mixed-case hostname
        let host_mixed = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
        let host_lower = host_mixed.to_lowercase();

        // Classification with prepare_host_func(host_mixed) should equal
        // classification of the transformed host on a plain RdsUtils
        prop_assert_eq!(
            utils_with_func.identify_rds_type(&host_mixed),
            utils_plain.identify_rds_type(&host_lower)
        );
    }
}


// =========================================================================
// Real-world hostname unit tests (Task 12.3)
// =========================================================================

#[test]
fn test_real_world_hostnames() {
    let utils = RdsUtils::new();

    // Standard writer cluster
    let writer = "test-postgres.cluster-123456789012.us-east-2.rds.amazonaws.com";
    assert_eq!(utils.identify_rds_type(writer), RdsUrlType::RdsWriterCluster);
    assert!(utils.is_writer_cluster_dns(writer));
    assert!(utils.is_rds_cluster_dns(writer));
    assert!(utils.is_rds_dns(writer));

    // Standard reader cluster
    let reader = "test-postgres.cluster-ro-123456789012.us-east-2.rds.amazonaws.com";
    assert_eq!(utils.identify_rds_type(reader), RdsUrlType::RdsReaderCluster);
    assert!(utils.is_reader_cluster_dns(reader));
    assert!(utils.is_rds_cluster_dns(reader));

    // Custom cluster
    let custom = "test-postgres-alias.cluster-custom-123456789012.us-east-2.rds.amazonaws.com";
    assert_eq!(utils.identify_rds_type(custom), RdsUrlType::RdsCustomCluster);
    assert!(utils.is_rds_custom_cluster_dns(custom));

    // Instance
    let instance = "test-postgres-instance-1.123456789012.us-east-2.rds.amazonaws.com";
    assert_eq!(utils.identify_rds_type(instance), RdsUrlType::RdsInstance);
    assert!(utils.is_rds_instance(instance));

    // Proxy
    let proxy = "test-rds-proxy-name.proxy-123456789012.us-east-2.rds.amazonaws.com";
    assert_eq!(utils.identify_rds_type(proxy), RdsUrlType::RdsProxy);
    assert!(utils.is_rds_proxy_dns(proxy));

    // Proxy endpoint
    let proxy_ep = "test-custom-endpoint-name.endpoint.proxy-123456789012.us-east-2.rds.amazonaws.com";
    assert_eq!(utils.identify_rds_type(proxy_ep), RdsUrlType::RdsProxyEndpoint);
    assert!(utils.is_rds_proxy_endpoint_dns(proxy_ep));

    // China writer
    let china_writer = "test-postgres.cluster-123456789012.rds.cn-northwest-1.amazonaws.com.cn";
    assert_eq!(utils.identify_rds_type(china_writer), RdsUrlType::RdsWriterCluster);
    assert!(utils.is_writer_cluster_dns(china_writer));

    // China reader
    let china_reader = "test-postgres.cluster-ro-123456789012.rds.cn-northwest-1.amazonaws.com.cn";
    assert_eq!(utils.identify_rds_type(china_reader), RdsUrlType::RdsReaderCluster);
    assert!(utils.is_reader_cluster_dns(china_reader));

    // China instance
    let china_instance = "test-postgres-instance-1.123456789012.rds.cn-northwest-1.amazonaws.com.cn";
    assert_eq!(utils.identify_rds_type(china_instance), RdsUrlType::RdsInstance);
    assert!(utils.is_rds_instance(china_instance));
}

#[test]
fn test_real_world_region_extraction() {
    let utils = RdsUtils::new();

    // Standard endpoints
    assert_eq!(
        utils.get_rds_region("test-postgres.cluster-123456789012.us-east-2.rds.amazonaws.com"),
        Some("us-east-2".to_string())
    );
    assert_eq!(
        utils.get_rds_region("test-postgres.cluster-ro-123456789012.us-east-2.rds.amazonaws.com"),
        Some("us-east-2".to_string())
    );
    assert_eq!(
        utils.get_rds_region("test-postgres-instance-1.123456789012.us-east-2.rds.amazonaws.com"),
        Some("us-east-2".to_string())
    );
    assert_eq!(
        utils.get_rds_region("test-rds-proxy-name.proxy-123456789012.us-east-2.rds.amazonaws.com"),
        Some("us-east-2".to_string())
    );

    // China endpoints
    assert_eq!(
        utils.get_rds_region("test-postgres.cluster-123456789012.rds.cn-northwest-1.amazonaws.com.cn"),
        Some("cn-northwest-1".to_string())
    );
    assert_eq!(
        utils.get_rds_region("test-postgres-instance-1.123456789012.rds.cn-northwest-1.amazonaws.com.cn"),
        Some("cn-northwest-1".to_string())
    );
}

#[test]
fn test_real_world_cluster_id_extraction() {
    let utils = RdsUtils::new();

    // Writer cluster
    assert_eq!(
        utils.get_rds_cluster_id("test-postgres.cluster-123456789012.us-east-2.rds.amazonaws.com"),
        Some("test-postgres".to_string())
    );

    // Reader cluster
    assert_eq!(
        utils.get_rds_cluster_id("test-postgres.cluster-ro-123456789012.us-east-2.rds.amazonaws.com"),
        Some("test-postgres".to_string())
    );

    // Custom cluster
    assert_eq!(
        utils.get_rds_cluster_id("test-postgres-alias.cluster-custom-123456789012.us-east-2.rds.amazonaws.com"),
        Some("test-postgres-alias".to_string())
    );

    // Proxy
    assert_eq!(
        utils.get_rds_cluster_id("test-rds-proxy-name.proxy-123456789012.us-east-2.rds.amazonaws.com"),
        Some("test-rds-proxy-name".to_string())
    );

    // Instance should NOT have cluster ID
    assert_eq!(
        utils.get_rds_cluster_id("test-postgres-instance-1.123456789012.us-east-2.rds.amazonaws.com"),
        None
    );

    // China writer
    assert_eq!(
        utils.get_rds_cluster_id("test-postgres.cluster-123456789012.rds.cn-northwest-1.amazonaws.com.cn"),
        Some("test-postgres".to_string())
    );
}

#[test]
fn test_real_world_instance_id_extraction() {
    let utils = RdsUtils::new();

    // Instance endpoint
    assert_eq!(
        utils.get_rds_instance_id("test-postgres-instance-1.123456789012.us-east-2.rds.amazonaws.com"),
        Some("test-postgres-instance-1".to_string())
    );

    // China instance
    assert_eq!(
        utils.get_rds_instance_id("test-postgres-instance-1.123456789012.rds.cn-northwest-1.amazonaws.com.cn"),
        Some("test-postgres-instance-1".to_string())
    );

    // Cluster endpoints should NOT have instance ID
    assert_eq!(
        utils.get_rds_instance_id("test-postgres.cluster-123456789012.us-east-2.rds.amazonaws.com"),
        None
    );
    assert_eq!(
        utils.get_rds_instance_id("test-postgres.cluster-ro-123456789012.us-east-2.rds.amazonaws.com"),
        None
    );
}

#[test]
fn test_real_world_instance_host_pattern() {
    let utils = RdsUtils::new();

    // Standard writer cluster
    assert_eq!(
        utils.get_rds_instance_host_pattern("test-postgres.cluster-123456789012.us-east-2.rds.amazonaws.com"),
        "?.123456789012.us-east-2.rds.amazonaws.com"
    );

    // Standard reader cluster (same domain)
    assert_eq!(
        utils.get_rds_instance_host_pattern("test-postgres.cluster-ro-123456789012.us-east-2.rds.amazonaws.com"),
        "?.123456789012.us-east-2.rds.amazonaws.com"
    );

    // Instance endpoint
    assert_eq!(
        utils.get_rds_instance_host_pattern("test-postgres-instance-1.123456789012.us-east-2.rds.amazonaws.com"),
        "?.123456789012.us-east-2.rds.amazonaws.com"
    );

    // China endpoint
    assert_eq!(
        utils.get_rds_instance_host_pattern("test-postgres.cluster-123456789012.rds.cn-northwest-1.amazonaws.com.cn"),
        "?.123456789012.rds.cn-northwest-1.amazonaws.com.cn"
    );

    // Non-RDS hostname
    assert_eq!(
        utils.get_rds_instance_host_pattern("example.com"),
        "?"
    );
}
