#![allow(dead_code, non_camel_case_types, non_snake_case)]
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub enum InspectionRequest {
    InspectStore(InspectStore),
    TrialOpen(TrialOpen),
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub struct TrialOpen {
    pub store_path: StorePath,
}
#[rustfmt::skip]
pub type StorePath = String;
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub enum TrialOutcome {
    TrialOpened(TrialReport),
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub struct TrialReport {
    pub store_upgrade_option: std::option::Option<StoreUpgrade>,
    pub quarantine_count_vector: std::vec::Vec<QuarantineCount>,
    pub configuration_rebuilt: ConfigurationRebuilt,
    pub deploy_job_count: DeployJobCount,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub struct StoreUpgrade {
    pub source_path: SourcePath,
    pub target_path: TargetPath,
    pub byte_count: ByteCount,
}
#[rustfmt::skip]
pub type SourcePath = String;
#[rustfmt::skip]
pub type TargetPath = String;
#[rustfmt::skip]
pub type ByteCount = i64;
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub struct QuarantineCount {
    pub table_name: TableName,
    pub row_count: RowCount,
}
#[rustfmt::skip]
pub type TableName = String;
#[rustfmt::skip]
pub type RowCount = i64;
#[rustfmt::skip]
pub type ConfigurationRebuilt = bool;
#[rustfmt::skip]
pub type DeployJobCount = i64;
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub struct InspectStore {
    pub string: String,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub enum ResetStoreRequest {
    ResetStore,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub enum BootstrapRequest {
    BootstrapRun(BootstrapRun),
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub struct BootstrapRun {
    pub bootstrap_request_id: BootstrapRequestId,
    pub bootstrap_mode: BootstrapMode,
}
#[rustfmt::skip]
pub type BootstrapRequestId = String;
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub enum BootstrapMode {
    BuildOnly(BootstrapBuildOnly),
    BootOnce(BootstrapBootOnce),
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub struct BootstrapBuildOnly {
    pub bootstrap_input: BootstrapInput,
    pub bootstrap_builder: BootstrapBuilder,
    pub bootstrap_journal_parent: BootstrapJournalParent,
    pub bootstrap_gc_root_path: BootstrapGcRootPath,
    pub bootstrap_terminal_evidence_path: BootstrapTerminalEvidencePath,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub struct BootstrapBootOnce {
    pub bootstrap_input: BootstrapInput,
    pub bootstrap_builder: BootstrapBuilder,
    pub bootstrap_test_plan: BootstrapTestPlan,
    pub bootstrap_activation_backend: BootstrapActivationBackend,
    pub bootstrap_journal_parent: BootstrapJournalParent,
    pub bootstrap_gc_root_path: BootstrapGcRootPath,
    pub bootstrap_terminal_evidence_path: BootstrapTerminalEvidencePath,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub enum BootstrapInput {
    Direct(BootstrapDirectInput),
    Horizon(BootstrapHorizonInput),
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub struct BootstrapDirectInput {
    pub bootstrap_flake_reference: BootstrapFlakeReference,
    pub bootstrap_nix_system: BootstrapNixSystem,
    pub bootstrap_output_selector: BootstrapOutputSelector,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub struct BootstrapHorizonInput {
    pub bootstrap_proposal_source: BootstrapProposalSource,
    pub bootstrap_cluster_name: BootstrapClusterName,
    pub bootstrap_node_name: BootstrapNodeName,
    pub bootstrap_materialization_shape: BootstrapMaterializationShape,
    pub bootstrap_secrets_input: BootstrapSecretsInput,
    pub bootstrap_flake_reference: BootstrapFlakeReference,
    pub bootstrap_nix_system: BootstrapNixSystem,
    pub bootstrap_output_selector: BootstrapOutputSelector,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub enum BootstrapMaterializationShape {
    CompleteHost,
    BaseHost,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub enum BootstrapSecretsInput {
    NoSecrets,
    SecretsDirectory(BootstrapSecretsDirectory),
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub enum BootstrapBuilder {
    NoBuilder,
    NixBuilder(BootstrapBuilderSpec),
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub enum BootstrapTestPlan {
    NoTest,
    RunHermeticTest(BootstrapHermeticTest),
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub struct BootstrapHermeticTest {
    pub bootstrap_flake_reference: BootstrapFlakeReference,
    pub bootstrap_nix_system: BootstrapNixSystem,
    pub bootstrap_output_selector: BootstrapOutputSelector,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub enum BootstrapActivationBackend {
    RemoteNixosSystemdBootV1(BootstrapRemoteNixosSystemdBootV1),
    LocalBootstrapV1(BootstrapLocalBootstrapV1),
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub struct BootstrapRemoteNixosSystemdBootV1 {
    pub bootstrap_nix_store_uri: BootstrapNixStoreUri,
    pub bootstrap_ssh_destination: BootstrapSshDestination,
    pub bootstrap_ssh_policy: BootstrapSshPolicy,
    pub bootstrap_system_profile_path: BootstrapSystemProfilePath,
    pub bootstrap_boot_entries_directory: BootstrapBootEntriesDirectory,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub struct BootstrapSshPolicy {
    pub bootstrap_ssh_identity_file: BootstrapSshIdentityFile,
    pub bootstrap_ssh_known_hosts_file: BootstrapSshKnownHostsFile,
    pub bootstrap_strict_host_key_mode: BootstrapStrictHostKeyMode,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub enum BootstrapStrictHostKeyMode {
    RequireKnownHost,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub struct BootstrapLocalBootstrapV1 {
    pub bootstrap_system_profile_path: BootstrapSystemProfilePath,
    pub bootstrap_boot_entries_directory: BootstrapBootEntriesDirectory,
}
#[rustfmt::skip]
pub type BootstrapFlakeReference = String;
#[rustfmt::skip]
pub type BootstrapNixSystem = String;
#[rustfmt::skip]
pub type BootstrapOutputSelector = String;
#[rustfmt::skip]
pub type BootstrapProposalSource = String;
#[rustfmt::skip]
pub type BootstrapClusterName = String;
#[rustfmt::skip]
pub type BootstrapNodeName = String;
#[rustfmt::skip]
pub type BootstrapSecretsDirectory = String;
#[rustfmt::skip]
pub type BootstrapBuilderSpec = String;
#[rustfmt::skip]
pub type BootstrapJournalParent = String;
#[rustfmt::skip]
pub type BootstrapGcRootPath = String;
#[rustfmt::skip]
pub type BootstrapTerminalEvidencePath = String;
#[rustfmt::skip]
pub type BootstrapNixStoreUri = String;
#[rustfmt::skip]
pub type BootstrapSshDestination = String;
#[rustfmt::skip]
pub type BootstrapSshIdentityFile = String;
#[rustfmt::skip]
pub type BootstrapSshKnownHostsFile = String;
#[rustfmt::skip]
pub type BootstrapSystemProfilePath = String;
#[rustfmt::skip]
pub type BootstrapBootEntriesDirectory = String;
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub enum ConfigurationWriterInput {
    ConfigurationWriteRequest(ConfigurationWriteRequest),
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub struct ConfigurationWriteRequest {
    pub first_writer_path: WriterPath,
    pub first_writer_mode: WriterMode,
    pub second_writer_path: WriterPath,
    pub second_writer_mode: WriterMode,
    pub third_writer_path: WriterPath,
    pub fourth_writer_path: WriterPath,
    pub writer_cluster: WriterCluster,
    pub writer_test_defaults_choice: WriterTestDefaultsChoice,
    pub fifth_writer_path: WriterPath,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub enum WriterTestDefaultsChoice {
    NoTestDefaults,
    TestDefaults(WriterTestDefaults),
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub struct WriterTestDefaults {
    pub first_writer_cluster: WriterCluster,
    pub second_writer_cluster: WriterCluster,
    pub writer_test_mode: WriterTestMode,
    pub third_writer_cluster: WriterCluster,
    pub fourth_writer_cluster: WriterCluster,
    pub fifth_writer_cluster: WriterCluster,
    pub writer_path: WriterPath,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "datom", derive(datom_codec::Datomizable, datom_codec::Composing))]
pub enum WriterTestMode {
    Hermetic,
    Live,
}
#[rustfmt::skip]
pub type WriterPath = String;
#[rustfmt::skip]
pub type WriterMode = i64;
#[rustfmt::skip]
pub type WriterCluster = String;
