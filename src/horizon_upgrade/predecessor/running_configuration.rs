//! Configured defaults of the 0.26.20 and 0.26.23 writers, carried field by field.
//! This is not the reader of an admitted job. The new session settings and
//! HomeRoot have no predecessor values.

use super::{CarryFailure, Carrying};
use datom_codec_023::Decimating as _;
use horizon_lib_023 as writer_02620;
use horizon_lib_027 as canonical;

/// A frozen value read as the canonical value of type `Canonical`.
pub(super) trait Canonicalizing<Canonical> {
    fn canonicalize(self) -> Result<Canonical, CarryFailure>;
}

macro_rules! unchanged {
    ($($kind:ty),+ $(,)?) => {$(
        impl Canonicalizing<$kind> for $kind {
            fn canonicalize(self) -> Result<$kind, CarryFailure> {
                Ok(self)
            }
        }
    )+};
}

unchanged!(String, bool, i64);

impl Canonicalizing<datom_codec::Decimal> for datom_codec_023::Decimal {
    fn canonicalize(self) -> Result<datom_codec::Decimal, CarryFailure> {
        let value = self.float();
        datom_codec::Decimal::try_from(value).map_err(|_| CarryFailure::Decimal(value))
    }
}

impl<Frozen: Canonicalizing<Canonical>, Canonical> Canonicalizing<Option<Canonical>>
    for Option<Frozen>
{
    fn canonicalize(self) -> Result<Option<Canonical>, CarryFailure> {
        self.map(Canonicalizing::canonicalize).transpose()
    }
}

impl<Frozen: Canonicalizing<Canonical>, Canonical> Canonicalizing<Vec<Canonical>> for Vec<Frozen> {
    fn canonicalize(self) -> Result<Vec<Canonical>, CarryFailure> {
        self.into_iter().map(Canonicalizing::canonicalize).collect()
    }
}

/// The frozen writer holds a scalar head as the scalar itself; the canonical
/// definition holds it as a newtype, and the receiving field chooses which.
/// Only scalar heads reachable from the frozen definition are needed.
macro_rules! scalar_newtypes {
    ($frozen:ty; $($newtype:ident),+ $(,)?) => {$(
        impl Canonicalizing<canonical::$newtype> for $frozen {
            fn canonicalize(self) -> Result<canonical::$newtype, CarryFailure> {
                Ok(canonical::$newtype(self.canonicalize()?))
            }
        }
    )+};
}

scalar_newtypes!(String;
    NodeName, ClusterName, UserName, DomainName, ModelName, Location, Interface,
    WirelessNetworkName, CountryCode, Ipv4Cidr, PciControllerAddress, UsbVendorId,
    UsbProductId, UsbDeviceRevision, UsbSerialNumber, SecretName, CertificateAuthority,
    GithubId, Keygrip, DevicePath, MountPath, SshPubKey, NixPubKey, WireguardPubKey,
    YggPubKey, YggAddress, YggSubnet, LinkLocalIp, NodeIp, TapSubnet, SiteSource,
    ServedDomain, Tree, Master, Replica,
);
scalar_newtypes!(i64;
    Percent, Low, Critical, Action, Gibibytes, LowWatermark, HighWatermark,
    UserShare, SystemShare, Days, Resume, Limit, FullEvery,
);

/// A frozen vector read as the canonical newtype over the canonical vector.
macro_rules! vector_newtypes {
    ($($newtype:ident($element:ident)),+ $(,)?) => {$(
        impl<Frozen: Canonicalizing<canonical::$element>> Canonicalizing<canonical::$newtype>
            for Vec<Frozen>
        {
            fn canonicalize(self) -> Result<canonical::$newtype, CarryFailure> {
                Ok(canonical::$newtype(self.canonicalize()?))
            }
        }
    )+};
}

vector_newtypes!(
    Capabilities(NodeCapability),
    GenericNodeNames(NodeName),
    GenericNodes(NodeDefinition),
    ClusterNodes(NodeDefinition),
    Users(UserDefinition),
    Domains(DomainDefinition),
);

macro_rules! records {
    ($($record:ident { $($field:ident),* $(,)? } $(without $removed:ident)? $(with { $($added:ident : $default:expr),+ $(,)? })?),+ $(,)?) => {$(
        impl Canonicalizing<canonical::$record> for writer_02620::$record {
            fn canonicalize(self) -> Result<canonical::$record, CarryFailure> {
                let writer_02620::$record { $($field,)* $($removed: _,)? } = self;
                Ok(canonical::$record {
                    $($field: $field.canonicalize()?,)*
                    $($($added: $default,)+)?
                })
            }
        }
    )+};
}

macro_rules! variants {
    ($($kind:ident { $($case:ident $(($payload:ident))?),+ $(,)? }),+ $(,)?) => {$(
        impl Canonicalizing<canonical::$kind> for writer_02620::$kind {
            fn canonicalize(self) -> Result<canonical::$kind, CarryFailure> {
                Ok(match self {
                    $(writer_02620::$kind::$case $(($payload))? =>
                        canonical::$kind::$case $(($payload.canonicalize()?))?,)+
                })
            }
        }
    )+};
}

records!(
    ClusterDefinition { cluster_name, cluster_nodes, generic_node_names, users, domains, cluster_trust }
    with { home_root_option: None },
    DomainConfiguration { string, domain_name_vector },
    DomainDefinition { domain_name, domain_provider },
    ClusterTrust { magnitude, cluster_trust_entry_vector, node_trust_entry_vector, user_trust_entry_vector },
    ClusterTrustEntry { cluster_name, magnitude },
    NodeTrustEntry { node_name, magnitude },
    UserTrustEntry { user_name, magnitude },
    UserPubKey { node_name, ssh_pub_key, keygrip, user_capability_vector },
    NodeDefinition {
        node_name, node_variant, first_magnitude, second_magnitude, machine_definition,
        node_environment, node_network, node_keys, boolean_option, capabilities,
        fixed_location_option,
    },
    LiveDefinition {},
    Installation { bootloader, disk_layout_vector, swap_device_vector },
    DiskLayout { device_path, mount_path, fs_type, string_vector },
    SwapDevice { device_path, integer_option },
    Metal_Data { architecture, hardware },
    VirtualMachine_Data { virtual_machine_host, hardware, integer_option },
    Cluster_Data { node_name, node_name_vector, user_name_option, architecture_option },
    External_Data { string, architecture },
    // Horizon df4e4f5 (0.24.0) intentionally removed the optional motherboard
    // position; this predecessor conversion therefore omits it rather than
    // inventing or carrying a value into the canonical definition.
    Hardware {
        integer, model_name_option, first_integer_option, second_integer_option,
        location_option,
    } without mother_board_option,
    NodeEnvironment { keyboard, compressed_swap_option },
    CompressedSwap { integer },
    NodeNetwork { link_local_ip_vector, node_ip_option, wireguard_pub_key_option, wireguard_proxy_vector, router_interfaces_option },
    WireguardProxy { wireguard_pub_key, string, node_ip },
    RouterInterfaces {
        first_interface, second_interface, wlan_band, integer, wlan_standard,
        secret_reference_option, backup_wireless_option, country_code,
    },
    BackupWireless {
        interface, wireless_network_name, wlan_band, integer, wlan_standard,
        secret_reference,
    },
    SecretReference { secret_name },
    NodeKeys { ssh_pub_key, nix_pub_key_option, yggdrasil_key_option },
    YggdrasilKey { ygg_pub_key, ygg_address, ygg_subnet },
    FixedLocation { first_decimal, second_decimal, third_decimal, fourth_decimal },
    NoSettings {},
    VmTesting_Data { boolean, string, string_option },
    TailnetController_Data {
        certificate_authority_option, tls_certificate_reference, tls_key_reference,
    },
    TlsCertificateReference { secret_name },
    TlsKeyReference { secret_name },
    VmHost_Data { tap_subnet, kvm_availability, integer_option },
    HostedSite { served_domain, site_source, site_renderer },
    UsbDownlink_Data { ipv4_cidr },
    RouterUsbParentPowerIdentity {
        pci_controller_address, integer, usb_vendor_id, usb_product_id,
        usb_device_revision, usb_serial_number,
    },
);
variants!(
    Architecture { X86_64, Arm64 },
    UserRole { Code, Multimedia, Unlimited },
    Magnitude { Zero, Min, Medium, Large, Max },
    Keyboard { Qwerty, Colemak },
    Style { Vim, Emacs },
    Editor { Codium, Emacs },
    TextSize { ExtraSmall, Small, Medium, Large, ExtraLarge },
    Bootloader { Uefi, Mbr, Uboot },
    DomainProvider { Cloudflare },
    WlanBand { TwoG, FiveG, SixG },
    WlanStandard { Wifi4, Wifi6, Wifi7 },
    KvmAvailability { Available, Absent },
    SiteRenderer { MarkdownStatic },
    FsType { Ext2, Ext3, Ext4, Btrfs, Xfs, Zfs, F2fs, Bcachefs, Vfat, Exfat, Ntfs, Tmpfs },
    PersonaCapability { GitoliteServer },
    UserCapability { AgentStack, CodexCandidate, StableCodex, NexusDevelopment },
    NodeVariant { Live(value), Installation(value) },
    MachineDefinition { Metal(value), VirtualMachine(value) },
    VirtualMachineHost { Cluster(value), External(value) },
    NodeCapability {
        BatteryPowerPolicy(value),
        Graphical(value), Center(value), LargeAi(value), Router(value), Edge(value),
        NextGeneration(value), LowPower(value), TestVm(value), VmTesting(value),
        CloudNode(value), Printing(value), HardwareVideo(value), Nordvpn(value),
        WifiCertificate(value), TailnetClient(value), TailnetController(value),
        NixBuilder(value), NixCache(value), OpenCodeTesting(value),
        PersonaDevelopment(value), VmHost(value), WebHost(value), UsbDownlink(value),
        GitServer(value), RouterUsbParentPowerOn(value), PreferredWiredInternet(value),
        Headroom(value), MemoryCeiling(value), BatteryCare(value), MediaCenter(value),
    },
);

records!(
    UserDefinition {
        user_name,
        user_role,
        magnitude,
        keyboard,
        style,
        github_id_option,
        boolean_option,
        user_pub_key_vector,
        editor_option,
        text_size_option,
        synchronization_vector,
    } with {
        microphone_volume_setters: canonical::MicrophoneVolumeSetters(Vec::new()),
        local_mounts: canonical::LocalMounts(Vec::new()),
    },
    Synchronization {
        master,
        replica,
        tree
    },
    BatteryPowerPolicy {
        low,
        critical,
        action,
        critical_power_action
    },
    Headroom {
        low_watermark,
        high_watermark
    },
    MemoryCeiling {
        user_share,
        system_share
    },
    BatteryCare {
        resume,
        limit,
        full_every
    },
);
variants!(
    CriticalPowerAction {
        HybridSleep,
        Hibernate,
        PowerOff,
        Suspend,
        Ignore
    },
    MediaCenter {
        Resident,
        Auxiliary
    },
);

impl Carrying for writer_02620::HorizonDefinition {
    type Current = canonical::HorizonDefinition;

    fn carry(self) -> Result<Self::Current, CarryFailure> {
        let configuration = self.horizon_configuration;
        Ok(canonical::HorizonDefinition {
            horizon_configuration: canonical::HorizonConfiguration {
                generic_nodes: configuration.generic_nodes.canonicalize()?,
                domain_configuration: configuration.domain_configuration.canonicalize()?,
                media_center_configuration_option: None,
                home_root_option: None,
            },
            cluster_definition: self.cluster_definition.canonicalize()?,
        })
    }
}
