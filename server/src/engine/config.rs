/*
 * This file is a part of Skytable
 * Skytable (formerly known as TerrabaseDB or Skybase) is a free and open-source
 * NoSQL database written by Sayan Nandan ("the Author") with the
 * vision to provide flexibility in data modelling without compromising
 * on performance, queryability or scalability.
 *
 * Copyright (c) 2026, Sayan Nandan <ohsayan@outlook.com>
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <https://www.gnu.org/licenses/>.
 *
 */

use {
    crate::engine::{fractal::GENERAL_EXECUTOR_WINDOW, storage::JournalRepairMode, RuntimeResult},
    libsky::cli_utils::{
        ArgItem, CliArgsError, CliMultiCommand, CommandLineArgs, MultipleOptions, SingleOption,
    },
    serde::Deserialize,
    std::{borrow::Borrow, collections::HashMap, fmt, fs, hash::Hash, io, str::FromStr},
};

pub type CfgResult<T> = Result<T, CfgError>;

pub const ROOT_PASSWORD_MIN_LEN: usize = 16;
pub(super) const TXT_HELP: &str = include_str!(concat!(env!("OUT_DIR"), "/skyd-help"));
pub(super) const TXT_HELP_REPAIR: &str = include_str!(concat!(env!("OUT_DIR"), "/skyd-repair"));
pub(super) const TXT_HELP_COMPACT: &str = include_str!(concat!(env!("OUT_DIR"), "/skyd-compact"));
pub(super) const TXT_HELP_BACKUP: &str = include_str!(concat!(env!("OUT_DIR"), "/skyd-backup"));
pub(super) const TXT_HELP_RESTORE: &str = include_str!(concat!(env!("OUT_DIR"), "/skyd-restore"));

/// The return from parsing a configuration file
#[derive(Debug, PartialEq)]
pub enum ConfigReturn {
    /// Don't need to do anything. We've output a message and we're good to exit
    HelpMessage(String),
    /// A configuration that we have fully validated was provided
    Run(Option<Configuration>),
    // operations
    /// repair
    Repair(JournalRepairMode),
    /// compact
    Compact,
    /// backup
    Backup(BackupSettings),
    /// restore
    Restore(RestoreSettings),
}
impl ConfigReturn {
    #[cfg(test)]
    pub fn into_config(self) -> Configuration {
        match self {
            Self::Run(c) => c.unwrap(),
            _ => panic!(),
        }
    }
}

#[derive(Debug, PartialEq)]
/// Return from parsing CLI configuration
pub enum CLIConfigParseReturn<T> {
    /// no config file or config
    None,
    /// Output help menu
    Help(String),
    /// Output version
    Version,
    /// We yielded a config
    YieldedConfig(T),
    /// a repair was requested
    Repair(JournalRepairMode),
    /// a compact operation was requested
    Compact,
    /// a backup operation was requested
    Backup(BackupSettings),
    /// a restore operation was requested
    Restore(RestoreSettings),
}
impl<T> CLIConfigParseReturn<T> {
    #[cfg(test)]
    pub fn into_config(self) -> T {
        match self {
            Self::YieldedConfig(c) => c,
            _ => panic!(),
        }
    }
}

pub fn check_configuration() -> CfgResult<ConfigReturn> {
    // read in our CLI args (since that can tell us whether we need a configuration file)
    let read_cli_args = CsCli::parse_cli_args(CsCli::get_cli_from_store().into_iter())?;
    let cli_args = match read_cli_args {
        CLIConfigParseReturn::None => {
            // no options were provided in the CLI
            None
        }
        CLIConfigParseReturn::Compact => return Ok(ConfigReturn::Compact),
        CLIConfigParseReturn::Help(txt) => return Ok(ConfigReturn::HelpMessage(txt)),
        CLIConfigParseReturn::Version => {
            // just output the version
            return Ok(ConfigReturn::HelpMessage(format!(
                "Skytable Database Server (skyd) v{}",
                libsky::variables::VERSION
            )));
        }
        CLIConfigParseReturn::Repair(mode) => return Ok(ConfigReturn::Repair(mode)),
        CLIConfigParseReturn::YieldedConfig(cfg) => Some(cfg),
        CLIConfigParseReturn::Backup(bkp) => return Ok(ConfigReturn::Backup(bkp)),
        CLIConfigParseReturn::Restore(restore) => return Ok(ConfigReturn::Restore(restore)),
    };
    // see if we have a config file
    let (mut config_from_file, mut config_from_cli) = (None, None);
    if let Some(mut args) = cli_args {
        match args.take_optional_one_raw("config")? {
            Some(config_file_path) if args.0.is_empty() => {
                // only have cfg file
                let file = CsFile::get_file_from_store(&config_file_path).map_err(|e| {
                    CfgError::HighLevelError(
                        CsCli::SOURCE,
                        format!("i/o error when loading config file - {e}"),
                    )
                })?;
                match serde_yaml::from_str::<cfg_file::DecodedConfiguration>(&file) {
                    Ok(c) => config_from_file = Some(c.into_configuration()?),
                    Err(e) => {
                        return Err(CfgError::HighLevelError(
                            CsFile::SOURCE,
                            format!("config file parse error - {e}"),
                        ))
                    }
                }
            }
            Some(_) => {
                // have both cli args & cfg file
                return Err(CfgError::HighLevelError(
                    CsCli::SOURCE,
                    "either ONLY pass --config with path to config file or ONLY use CLI args"
                        .to_owned(),
                ));
            }
            None => {
                if args.0.is_empty() {
                    config_from_cli = None;
                } else {
                    config_from_cli = parse_configuration_from_argmap::<CsCli, _>(args)?;
                }
            }
        }
    }
    // read in our environment variables
    let config_from_env = match CsEnv::parse_env_args()? {
        Some(config) => parse_configuration_from_argmap::<CsEnv, _>(config)?,
        None => None,
    };
    let (has_cli, has_env, has_file) = (
        config_from_cli.is_some(),
        config_from_env.is_some(),
        config_from_file.is_some(),
    );
    let c = match config_from_cli.or(config_from_env).or(config_from_file) {
        Some(c) if !(has_cli & has_env & has_file) => {
            if has_cli {
                c.validate::<CsCli>()
            } else if has_env {
                c.validate::<CsEnv>()
            } else {
                c.validate::<CsFile>()
            }?;
            Some(c)
        },
        None if !(has_cli & has_env & has_file) => None,
        _ => return Err(CfgError::Other(format!("configuration conflict. cli present: {has_cli}, env present: {has_env}, file present: {has_file}"))),
    };
    Ok(ConfigReturn::Run(c))
}

/*
    parse
*/

/// returns config and a boolean indicating whether any values were actually used
pub fn parse_configuration_from_argmap<Cs, K>(
    mut args: ParsedRawArgs<K>,
) -> CfgResult<Option<Configuration>>
where
    Cs: ConfigSource,
    K: Borrow<str> + Eq + Hash + fmt::Debug,
{
    let start_l = args.0.len();
    // auth
    let auth_driver = args
        .take_optional_one(Cs::KEY_AUTH_DRIVER)?
        .unwrap_or(AuthDriver::Pwd);
    // sys
    let mode = args
        .take_optional_one(Cs::KEY_RUN_MODE)?
        .unwrap_or(ConfigMode::Dev);
    let sys_rs_window = args
        .take_optional_one(Cs::KEY_SERVICE_WINDOW)?
        .unwrap_or(GENERAL_EXECUTOR_WINDOW);
    let sys_autorecover = args
        .take_optional_one(Cs::KEY_AUTORECOVER)?
        .unwrap_or(AutoRecoverMode::default());
    // tls
    let tls_cert_path = args.take_optional_one_raw(Cs::KEY_TLS_CERT)?;
    let tls_pkey_path = args.take_optional_one_raw(Cs::KEY_TLS_PKEY)?;
    let tls_pass_path = args.take_optional_one_raw(Cs::KEY_TLS_PKEY_PASS)?;
    // eps
    let endpoints =
        parse_endpoints::<Cs, _>(&mut args, tls_cert_path, tls_pkey_path, tls_pass_path)?;
    let auth_root_password = args.take_optional_one_raw(Cs::KEY_AUTH_ROOT_PASSWORD)?;
    let ret = if start_l != args.0.len() {
        Some(Configuration {
            mode,
            system: ConfigSystem {
                reliability_system_window: sys_rs_window,
                auto_repair_mode: sys_autorecover,
            },
            auth: ConfigAuth {
                plugin: auth_driver,
                root_key: auth_root_password,
            },
            endpoints,
        })
    } else {
        None
    };
    args.ensure_empty::<Cs>()?;
    Ok(ret)
}

fn parse_endpoints<Cs, K>(
    args: &mut ParsedRawArgs<K>,
    tls_cert_path: Option<String>,
    tls_pkey_path: Option<String>,
    tls_pass_path: Option<String>,
) -> CfgResult<ConfigEndpoint>
where
    Cs: ConfigSource,
    K: Borrow<str> + Eq + Hash + fmt::Debug,
{
    match args.take_optional_raw(Cs::KEY_ENDPOINTS) {
        Some(eps) => {
            if eps.is_empty() {
                return Err(CfgError::ParseError(
                    Cs::KEY_ENDPOINTS,
                    format!("endpoint configuration cannot be empty"),
                ));
            }
            let mut insec = None;
            let mut sec = None;
            for ep in eps {
                let RawEndpoint {
                    protocol,
                    host,
                    port,
                } = match RawEndpoint::from_str(&ep) {
                    Ok(ep) => ep,
                    Err(e) => return Err(CfgError::ParseError(Cs::KEY_ENDPOINTS, e)),
                };
                let base_ep = ConfigEndpointTcp { host, port };
                match protocol {
                    EndpointProtocol::Tcp => {
                        if insec.replace(base_ep).is_some() {
                            return Err(CfgError::Custom(
                                Cs::KEY_ENDPOINTS,
                                "found duplicate TCP endpoint".to_owned(),
                            ));
                        }
                    }
                    EndpointProtocol::Tls => {
                        if sec.is_some() {
                            return Err(CfgError::Custom(
                                Cs::KEY_ENDPOINTS,
                                "found duplicate TLS endpoint".to_owned(),
                            ));
                        }
                        match (&tls_cert_path, &tls_pkey_path, &tls_pass_path) {
                            (Some(path_cert), Some(path_pkey), Some(path_pass)) => {
                                sec = Some(ConfigEndpointTls::load::<Cs>(base_ep, path_cert, path_pkey, path_pass)?);
                            }
                            _ => return Err(CfgError::Custom(
                                Cs::KEY_ENDPOINTS,
                                format!("to use a TLS endpoint you must provide all of `{}`, `{}`, and `{}`",
                                Cs::KEY_TLS_CERT, Cs::KEY_TLS_PKEY, Cs::KEY_TLS_PKEY_PASS
                            )))
                        }
                    }
                }
            }
            Ok(match (insec, sec) {
                (Some(insec), None) => ConfigEndpoint::Insecure(insec),
                (None, Some(sec)) => ConfigEndpoint::Secure(sec),
                (Some(insec), Some(sec)) => ConfigEndpoint::Multi(insec, sec),
                _ => unreachable!(),
            })
        }
        None => Ok(Configuration::default_ep()),
    }
}

/*
    core types
*/

#[derive(Debug, PartialEq)]
/// The final configuration that can be used to start up all services
pub struct Configuration {
    pub mode: ConfigMode,
    pub system: ConfigSystem,
    pub auth: ConfigAuth,
    pub endpoints: ConfigEndpoint,
}
impl Configuration {
    pub fn validate<Cs: ConfigSource>(&self) -> CfgResult<()> {
        if let Some(len) = self.auth.root_key.as_deref().map(|v| v.len()) {
            if len <= ROOT_PASSWORD_MIN_LEN {
                return Err(CfgError::HighLevelError(
                    Cs::SOURCE,
                    format!(
                        "invalid length for `{}` (expected >= {ROOT_PASSWORD_MIN_LEN} GOT {len})",
                        Cs::KEY_AUTH_ROOT_PASSWORD,
                    ),
                ));
            }
        }
        if self.system.reliability_system_window == 0 {
            return Err(CfgError::HighLevelError(
                Cs::SOURCE,
                format!(
                    "invalid value for `{}`. expected integer > 0",
                    Cs::KEY_SERVICE_WINDOW
                ),
            ));
        }
        Ok(())
    }
    pub fn default() -> Self {
        Self {
            mode: ConfigMode::Dev,
            system: ConfigSystem {
                reliability_system_window: GENERAL_EXECUTOR_WINDOW,
                auto_repair_mode: AutoRecoverMode::Disabled,
            },
            auth: ConfigAuth {
                plugin: AuthDriver::Pwd,
                root_key: None,
            },
            endpoints: Self::default_ep(),
        }
    }
    pub fn default_ep() -> ConfigEndpoint {
        ConfigEndpoint::Insecure(ConfigEndpointTcp {
            host: "127.0.0.1".to_owned(),
            port: 2003,
        })
    }
}

#[derive(Debug, PartialEq)]
pub enum ConfigEndpoint {
    Insecure(ConfigEndpointTcp),
    Secure(ConfigEndpointTls),
    Multi(ConfigEndpointTcp, ConfigEndpointTls),
}

#[derive(Debug, PartialEq)]
/// System configuration settings
pub struct ConfigSystem {
    /// time window in seconds for the reliability system to kick-in automatically
    pub reliability_system_window: u64,
    pub auto_repair_mode: AutoRecoverMode,
}

#[derive(Debug, PartialEq, Deserialize, Clone)]
pub struct ConfigAuth {
    pub plugin: AuthDriver,
    pub root_key: Option<String>,
}

// misc types

#[derive(Debug, PartialEq, Deserialize, Clone, Copy)]
/// The autorecover mode
pub enum AutoRecoverMode {
    #[serde(rename = "disabled")]
    Disabled,
    #[serde(rename = "conservative")]
    Conservative,
    #[serde(rename = "full")]
    Full,
}
impl AutoRecoverMode {
    pub fn into_jrnl_repair_mode(self) -> Option<JournalRepairMode> {
        match self {
            AutoRecoverMode::Disabled => None,
            AutoRecoverMode::Conservative => Some(JournalRepairMode::Conservative),
            AutoRecoverMode::Full => Some(JournalRepairMode::Full),
        }
    }
}

impl Default for AutoRecoverMode {
    fn default() -> Self {
        Self::Disabled
    }
}
impl FromStr for AutoRecoverMode {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "disabled" => Ok(Self::Disabled),
            "conservative" => Ok(Self::Conservative),
            "full" => Ok(Self::Full),
            _ => Err(format!("invalid config mode: {s}")),
        }
    }
}

#[derive(Debug, PartialEq, Deserialize, Clone, Copy)]
/// The configuration mode
pub enum ConfigMode {
    /// In [`ConfigMode::Dev`] we're allowed to be more relaxed with settings
    #[serde(rename = "dev")]
    Dev,
    /// In [`ConfigMode::Prod`] we're more stringent with settings
    #[serde(rename = "prod")]
    Prod,
}
impl FromStr for ConfigMode {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "dev" => Ok(Self::Dev),
            "prod" => Ok(Self::Prod),
            _ => Err(format!("invalid config mode: {s}")),
        }
    }
}

#[derive(Debug, PartialEq, Deserialize, Clone, Copy)]
pub enum AuthDriver {
    #[serde(rename = "pwd")]
    Pwd,
}
impl FromStr for AuthDriver {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "pwd" => Ok(Self::Pwd),
            _ => Err(format!("invalid auth driver type: {s}")),
        }
    }
}

// EPs

#[derive(Debug, PartialEq, Clone)]
/// TCP endpoint configuration
pub struct ConfigEndpointTcp {
    pub host: String,
    pub port: u16,
}
impl ConfigEndpointTcp {
    pub fn host(&self) -> &str {
        &self.host
    }
    pub fn port(&self) -> u16 {
        self.port
    }
}

#[derive(Debug, PartialEq)]
/// TLS endpoint configuration
pub struct ConfigEndpointTls {
    pub tcp: ConfigEndpointTcp,
    pub cert: String,
    pub private_key: String,
    pub pkey_pass: String,
}
impl ConfigEndpointTls {
    pub fn load<Cs: ConfigSource>(
        tcp: ConfigEndpointTcp,
        path_cert: &str,
        path_pkey: &str,
        path_pass: &str,
    ) -> CfgResult<Self> {
        Self::_load(tcp, path_cert, path_pkey, path_pass).map_err(|e| {
            CfgError::HighLevelError(
                Cs::SOURCE,
                format!(
                    "failure when fetching resources related to - {}. error - {e}",
                    Cs::KEY_ENDPOINTS
                ),
            )
        })
    }
    fn _load(
        tcp: ConfigEndpointTcp,
        path_cert: &str,
        path_pkey: &str,
        path_pass: &str,
    ) -> io::Result<Self> {
        let cert = fs::read_to_string(path_cert)?;
        let private_key = fs::read_to_string(path_pkey)?;
        let pkey_pass = fs::read_to_string(path_pass)?;
        Ok(Self {
            tcp,
            cert,
            private_key,
            pkey_pass,
        })
    }
    pub fn tcp(&self) -> &ConfigEndpointTcp {
        &self.tcp
    }
    pub fn cert(&self) -> &str {
        &self.cert
    }
    pub fn private_key(&self) -> &str {
        &self.private_key
    }
    pub fn pkey_pass(&self) -> &str {
        &self.pkey_pass
    }
}

/*
    subcommand types
*/

#[derive(Debug, PartialEq, Clone, Copy)]
pub enum BackupType {
    Direct,
}

#[derive(Debug, PartialEq)]
pub struct BackupSettings {
    pub to: String,
    pub from: Option<String>,
    pub kind: BackupType,
    pub description: Option<String>,
    pub allow_dirty: bool,
}

impl BackupSettings {
    fn new(
        to: String,
        from: Option<String>,
        kind: BackupType,
        description: Option<String>,
        allow_dirty: bool,
    ) -> Self {
        Self {
            to,
            from,
            kind,
            description,
            allow_dirty,
        }
    }
}

#[derive(Debug, PartialEq)]
pub struct RestoreSettings {
    pub from: String,
    pub to: Option<String>,
    pub flag_allow_incompatible: bool,
    pub flag_allow_different_host: bool,
    pub flag_allow_invalid_date: bool,
    pub flag_delete_on_restore_completion: bool,
    pub flag_skip_compatibility_check: bool,
}

impl RestoreSettings {
    fn new(
        from: String,
        to: Option<String>,
        flag_allow_incompatible: bool,
        flag_allow_different_host: bool,
        flag_allow_invalid_date: bool,
        flag_delete_on_restore_completion: bool,
        flag_skip_compatibility_check: bool,
    ) -> Self {
        Self {
            from,
            to,
            flag_allow_incompatible,
            flag_allow_different_host,
            flag_allow_invalid_date,
            flag_delete_on_restore_completion,
            flag_skip_compatibility_check,
        }
    }
}

/*
    errors, interfaces, etc.
*/

#[derive(Debug, PartialEq)]
pub enum CfgError {
    Duplicate(&'static str),
    Missing(&'static str),
    ParseError(&'static str, String),
    Custom(&'static str, String),
    HighLevelError(ConfigSourceName, String),
    CliArgsError(CliArgsError),
    Other(String),
}
impl fmt::Display for CfgError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CfgError::Duplicate(k) => write!(f, "duplicate values for `{k}`"),
            CfgError::Missing(k) => write!(f, "missing values for `{k}`"),
            CfgError::ParseError(k, e) => write!(f, "failed to parse `{k}` - {e}"),
            CfgError::Custom(k, e) => write!(f, "error while handling `{k}` - {e}"),
            CfgError::HighLevelError(src, e) => write!(f, "{} err - {e}", src.str()),
            CfgError::CliArgsError(e) => write!(f, "cli args error - {e}"),
            CfgError::Other(e) => write!(f, "{e}"),
        }
    }
}
direct_from!(
    CfgError => {
        CliArgsError as CliArgsError
    }
);

// sources

pub struct CsCli;
impl CsCli {
    pub fn parse_cli_args<'a, T: ArgItem>(
        src: impl Iterator<Item = T>,
    ) -> CfgResult<CLIConfigParseReturn<ParsedRawArgs<String>>> {
        let r = match libsky::cli_utils::CliMultiCommand::<MultipleOptions, SingleOption>::parse(
            src,
        )? {
            CliMultiCommand::Run(data) => {
                let opts = data.into_options_only()?;
                if opts.is_empty() {
                    CLIConfigParseReturn::None
                } else {
                    CLIConfigParseReturn::YieldedConfig(ParsedRawArgs(opts))
                }
            }
            CliMultiCommand::Help(_) => CLIConfigParseReturn::Help(TXT_HELP.to_string()),
            CliMultiCommand::SubcommandHelp(_, subcommand) => match subcommand.name() {
                "repair" => CLIConfigParseReturn::Help(TXT_HELP_REPAIR.to_owned()),
                "compact" => CLIConfigParseReturn::Help(TXT_HELP_COMPACT.to_owned()),
                "backup" => CLIConfigParseReturn::Help(TXT_HELP_BACKUP.to_owned()),
                "restore" => CLIConfigParseReturn::Help(TXT_HELP_RESTORE.to_owned()),
                _ => {
                    return Err(CfgError::HighLevelError(
                        ConfigSourceName::Cli,
                        format!("unknown subcommand {}", subcommand.name()),
                    ))
                }
            },
            CliMultiCommand::Version(_) | CliMultiCommand::SubcommandVersion(_, _) => {
                CLIConfigParseReturn::Version
            }
            CliMultiCommand::Subcommand(command, mut subcommand) => {
                command.ensure_empty()?;
                match subcommand.name() {
                    "repair" => {
                        let mode = match subcommand.settings_mut().take_option("mode")? {
                            Some(mode) if mode == "full" => JournalRepairMode::Full,
                            Some(mode) if mode == "conservative" => JournalRepairMode::Conservative,
                            None => JournalRepairMode::Conservative,
                            Some(mode) => {
                                return Err(CfgError::HighLevelError(
                                    CsCli::SOURCE,
                                    format!("unknown repair mode: {mode}"),
                                ))
                            }
                        };
                        subcommand.settings().ensure_empty()?;
                        CLIConfigParseReturn::Repair(mode)
                    }
                    "compact" => {
                        subcommand.settings().ensure_empty()?;
                        CLIConfigParseReturn::Compact
                    }
                    "backup" => {
                        let mut subcommand = subcommand;
                        let backup_to = subcommand.settings_mut().option("to")?;
                        let backup_from = subcommand.settings_mut().take_option("from")?;
                        let backup_kind = match subcommand.settings_mut().option("type")?.as_ref() {
                            "direct" => BackupType::Direct,
                            backup_scheme => {
                                return Err(CfgError::HighLevelError(
                                    CsCli::SOURCE,
                                    format!("invalid backup scheme: {backup_scheme}"),
                                ))
                            }
                        };
                        let backup_flag_allow_dirty =
                            subcommand.settings_mut().take_flag("allow-dirty")?;
                        let backup_description =
                            subcommand.settings_mut().take_option("description")?;
                        subcommand.settings().ensure_empty()?;
                        CLIConfigParseReturn::Backup(BackupSettings::new(
                            backup_to,
                            backup_from,
                            backup_kind,
                            backup_description,
                            backup_flag_allow_dirty,
                        ))
                    }
                    "restore" => {
                        let mut subcommand = subcommand;
                        let restore_from = subcommand.settings_mut().option("from")?;
                        let restore_to = subcommand.settings_mut().take_option("to")?;
                        let flag_allow_incompatible =
                            subcommand.settings_mut().take_flag("allow-incompatible")?;
                        let flag_allow_different_host = subcommand
                            .settings_mut()
                            .take_flag("allow-different-host")?;
                        let flag_allow_invalid_date =
                            subcommand.settings_mut().take_flag("allow-invalid-date")?;
                        let flag_delete_on_restore =
                            subcommand.settings_mut().take_flag("delete-on-restore")?;
                        let flag_skip_compatibility_check = subcommand
                            .settings_mut()
                            .take_flag("skip-compatibility-check")?;
                        subcommand.settings().ensure_empty()?;
                        CLIConfigParseReturn::Restore(RestoreSettings::new(
                            restore_from,
                            restore_to,
                            flag_allow_incompatible,
                            flag_allow_different_host,
                            flag_allow_invalid_date,
                            flag_delete_on_restore,
                            flag_skip_compatibility_check,
                        ))
                    }
                    _ => {
                        return Err(CfgError::HighLevelError(
                            ConfigSourceName::Cli,
                            format!("unknown subcommand {}", subcommand.name()),
                        ))
                    }
                }
            }
        };
        Ok(r)
    }
    cfg_test! {
        fn local() -> &'static std::thread::LocalKey<std::cell::RefCell<Option<Vec<String>>>> {
            local! {
                static SRC: Option<Vec<String>> = None;
            }
            &SRC
        }
        pub(super) fn set_cli_src(cli: Vec<String>) {
            Self::local().replace(Some(cli));
        }
    }
    fn get_cli_from_store() -> Vec<String> {
        let src;
        #[cfg(test)]
        {
            src = Self::local().take().unwrap_or_default();
        }
        #[cfg(not(test))]
        {
            src = std::env::args().collect();
        }
        src
    }
}
impl ConfigSource for CsCli {
    const SOURCE: ConfigSourceName = ConfigSourceName::Cli;
    const KEY_AUTH_DRIVER: &'static str = "auth-plugin";
    const KEY_AUTH_ROOT_PASSWORD: &'static str = "auth-root-password";
    const KEY_TLS_CERT: &'static str = "tlscert";
    const KEY_TLS_PKEY: &'static str = "tlskey";
    const KEY_TLS_PKEY_PASS: &'static str = "tls-passphrase";
    const KEY_ENDPOINTS: &'static str = "endpoint";
    const KEY_RUN_MODE: &'static str = "mode";
    const KEY_SERVICE_WINDOW: &'static str = "service-window";
    const KEY_AUTORECOVER: &'static str = "autorecover";
}

pub struct CsEnv;
impl CsEnv {
    cfg_test! {
        fn local() -> &'static std::thread::LocalKey<std::cell::RefCell<Option<HashMap<String, String>>>> {
            local! {
                static ENV_SRC: Option<HashMap<String, String>> = None;
            }
            &ENV_SRC
        }
        pub(super) fn set_env_src(variables: Vec<String>) {
            local_mut!(Self::local(), |env| {
                *env = Some(
                    variables
                        .into_iter()
                        .map(|var| {
                            var.split("=")
                                .map(ToString::to_string)
                                .collect::<Vec<String>>()
                        })
                        .map(|mut vars| (vars.remove(0), vars.remove(0)))
                        .collect(),
                );
            });
        }
    }
    fn get_var_from_store(name: &str) -> Result<String, std::env::VarError> {
        let var;
        #[cfg(test)]
        {
            var = local_mut!(Self::local(), |venv| {
                match venv.as_mut() {
                    None => return Err(std::env::VarError::NotPresent),
                    Some(env_store) => match env_store.remove(name) {
                        Some(var) => Ok(var),
                        None => Err(std::env::VarError::NotPresent),
                    },
                }
            });
        }
        #[cfg(not(test))]
        {
            var = std::env::var(name);
        }
        var
    }
    pub fn parse_env_args() -> CfgResult<Option<ParsedRawArgs>> {
        let mut ret = HashMap::new();
        for key in Self::ALL_KEYS {
            let var = match Self::get_var_from_store(key) {
                Ok(v) => v,
                Err(e) => match e {
                    std::env::VarError::NotPresent => continue,
                    std::env::VarError::NotUnicode(_) => {
                        return Err(CfgError::ParseError(*key, "not unicode".to_owned()))
                    }
                },
            };
            let splits: Vec<_> = var.split(",").map(ToString::to_string).collect();
            ret.insert(*key, splits);
        }
        if ret.is_empty() {
            Ok(None)
        } else {
            Ok(Some(ParsedRawArgs(ret)))
        }
    }
}
impl ConfigSource for CsEnv {
    const KEY_AUTH_DRIVER: &'static str = "SKYDB_AUTH_PLUGIN";
    const KEY_AUTH_ROOT_PASSWORD: &'static str = "SKYDB_AUTH_ROOT_PASSWORD";
    const KEY_TLS_CERT: &'static str = "SKYDB_TLS_CERT";
    const KEY_TLS_PKEY: &'static str = "SKYDB_TLS_KEY";
    const KEY_TLS_PKEY_PASS: &'static str = "SKYDB_TLS_PRIVATE_KEY_PASSWORD";
    const KEY_ENDPOINTS: &'static str = "SKYDB_ENDPOINTS";
    const KEY_RUN_MODE: &'static str = "SKYDB_RUN_MODE";
    const KEY_SERVICE_WINDOW: &'static str = "SKYDB_SERVICE_WINDOW";
    const KEY_AUTORECOVER: &'static str = "SKYDB_AUTORECOVER_MODE";
    const SOURCE: ConfigSourceName = ConfigSourceName::Env;
}

pub struct CsFile;
impl CsFile {
    cfg_test! {
        fn local() -> &'static std::thread::LocalKey<std::cell::RefCell<Option<String>>> {
            local! {
                static SRC: Option<String> = None;
            }
            &SRC
        }
        pub(super) fn set_file_src(new_src: &str) {
            local_mut!(Self::local(), |src| *src = Some(new_src.to_string()))
        }
    }
    fn get_file_from_store(filename: &str) -> RuntimeResult<String> {
        let _f = filename;
        let f;
        #[cfg(test)]
        {
            f = Ok(local_ref!(Self::local(), |f| f.clone().unwrap()));
        }
        #[cfg(not(test))]
        {
            super::fractal::context::set_dmsg("loading configuration file from disk");
            f = Ok(fs::read_to_string(filename)?);
        }
        f
    }
}
impl ConfigSource for CsFile {
    const KEY_AUTH_DRIVER: &'static str = "auth.plugin";
    const KEY_AUTH_ROOT_PASSWORD: &'static str = "auth.root_password";
    const KEY_TLS_CERT: &'static str = "endpoints.secure.cert";
    const KEY_TLS_PKEY: &'static str = "endpoints.secure.key";
    const KEY_TLS_PKEY_PASS: &'static str = "endpoints.secure.pkey_passphrase";
    const KEY_ENDPOINTS: &'static str = "endpoints";
    const KEY_RUN_MODE: &'static str = "system.mode";
    const KEY_SERVICE_WINDOW: &'static str = "system.service_window";
    const KEY_AUTORECOVER: &'static str = "system.autorecover";
    const SOURCE: ConfigSourceName = ConfigSourceName::File;
}

// sources interface

#[derive(Debug, PartialEq, Clone, Copy)]
pub enum ConfigSourceName {
    Cli,
    Env,
    File,
}
impl ConfigSourceName {
    pub const fn str(&self) -> &'static str {
        match self {
            ConfigSourceName::Cli => "cli",
            ConfigSourceName::Env => "env",
            ConfigSourceName::File => "config-file",
        }
    }
}

macro_rules! trait_items {
    ($ALL:ident: $ty:ty => [$($tyident:ident),*]) => {
        $(const $tyident: $ty;)*
        const $ALL: &[$ty] = &[
            $(Self::$tyident),*
        ];
    };
}
pub trait ConfigSource {
    const SOURCE: ConfigSourceName;
    // items
    trait_items!(
        ALL_KEYS: &'static str => [
            /*auth*/ KEY_AUTH_DRIVER, KEY_AUTH_ROOT_PASSWORD,
            /*eps*/ KEY_ENDPOINTS,
            /*tls*/ KEY_TLS_CERT, KEY_TLS_PKEY, KEY_TLS_PKEY_PASS,
            /*sys*/ KEY_AUTORECOVER, KEY_RUN_MODE, KEY_SERVICE_WINDOW
        ]
    );
}

/*
    misc
*/

pub enum EndpointProtocol {
    Tcp,
    Tls,
}

pub struct RawEndpoint {
    protocol: EndpointProtocol,
    host: String,
    port: u16,
}
impl FromStr for RawEndpoint {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        // syntax is: proto@host:port
        let segments = s.split('@').collect::<Vec<_>>();
        if segments.len() == 2 {
            // proto
            let proto = match segments[0] {
                "tcp" => EndpointProtocol::Tcp,
                "tls" => EndpointProtocol::Tls,
                x => return Err(format!("invalid endpoint protocol: {x}")),
            };
            // host:port
            let hostport = segments[1].split(':').collect::<Vec<_>>();
            if hostport.len() == 2 {
                let host = hostport[0];
                let port = match hostport[1].parse() {
                    Ok(p) => p,
                    Err(_) => {
                        return Err(format!(
                            "invalid endpoint port. supplied value: {}",
                            hostport[1]
                        ))
                    }
                };
                return Ok(RawEndpoint {
                    protocol: proto,
                    host: host.to_owned(),
                    port,
                });
            }
        }
        Err(format!(
            "invalid endpoint definition. must be proto@host:port. supplied value: {s}"
        ))
    }
}

/*
    args
*/

#[derive(Debug)]
pub struct ParsedRawArgs<K = &'static str>(pub HashMap<K, Vec<String>>);
impl<K: Eq + Hash> PartialEq for ParsedRawArgs<K> {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}
impl<K: fmt::Debug> ParsedRawArgs<K> {
    pub fn ensure_empty<Cs: ConfigSource>(&self) -> CfgResult<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(CfgError::HighLevelError(
                Cs::SOURCE,
                format!("found {} unused arguments", self.0.len()),
            ))
        }
    }
}
impl<K> ParsedRawArgs<K>
where
    K: Eq + Hash + Borrow<str> + fmt::Debug,
{
    pub fn take_optional_raw(&mut self, k: &'static str) -> Option<Vec<String>> {
        self.0.remove(k)
    }
    pub fn take_optional_one_raw(&mut self, k: &'static str) -> CfgResult<Option<String>> {
        match self.take_optional_raw(k) {
            Some(mut v) if v.len() == 1 => Ok(Some(v.remove(0))),
            Some(_) => Err(CfgError::Duplicate(k)),
            None => Ok(None),
        }
    }
    pub fn take_optional_one<T: FromStr>(&mut self, k: &'static str) -> CfgResult<Option<T>>
    where
        T::Err: fmt::Display,
    {
        match self.take_optional_one_raw(k)? {
            None => Ok(None),
            Some(v) => FromStr::from_str(&v)
                .map(Some)
                .map_err(|e| CfgError::ParseError(k, format!("{e}"))),
        }
    }
}

mod cfg_file {
    use {
        super::{
            AuthDriver, CfgResult, ConfigAuth, ConfigEndpoint, ConfigEndpointTcp,
            ConfigEndpointTls, ConfigMode, ConfigSystem, Configuration,
        },
        crate::engine::{config::AutoRecoverMode, fractal::GENERAL_EXECUTOR_WINDOW},
        serde::Deserialize,
    };

    #[derive(Debug, PartialEq, Deserialize)]
    pub struct DecodedConfiguration {
        system: Option<DecodedSystemConfig>,
        endpoints: Option<DecodedEPConfig>,
        auth: DecodedAuth,
    }
    impl DecodedConfiguration {
        pub fn into_configuration(self) -> CfgResult<Configuration> {
            let Self {
                system,
                endpoints,
                auth,
            } = self;
            let ret = Configuration {
                mode: system
                    .as_ref()
                    .map(|sys| sys.mode)
                    .flatten()
                    .unwrap_or(ConfigMode::Dev),
                system: ConfigSystem {
                    reliability_system_window: system
                        .as_ref()
                        .map(|sys| sys.rs_window)
                        .flatten()
                        .unwrap_or(GENERAL_EXECUTOR_WINDOW),
                    auto_repair_mode: system
                        .map(|sys| sys.autorecover)
                        .flatten()
                        .unwrap_or(AutoRecoverMode::default()),
                },
                auth: ConfigAuth {
                    plugin: auth.plugin.unwrap_or(AuthDriver::Pwd),
                    root_key: auth.root_pass,
                },
                endpoints: match endpoints.map(|ep| (ep.insecure, ep.secure)) {
                    Some((None, None)) | None => Configuration::default_ep(),
                    Some((Some(insec), None)) => ConfigEndpoint::Insecure(insec.into()),
                    Some((
                        insec,
                        Some(DecodedEPSecureConfig {
                            host,
                            port,
                            cert,
                            private_key,
                            pkey_passphrase,
                        }),
                    )) => {
                        let tls_ep = ConfigEndpointTls::load::<super::CsFile>(
                            ConfigEndpointTcp { host, port },
                            &cert,
                            &private_key,
                            &pkey_passphrase,
                        )?;
                        match insec {
                            Some(insec) => ConfigEndpoint::Multi(insec.into(), tls_ep),
                            None => ConfigEndpoint::Secure(tls_ep),
                        }
                    }
                },
            };
            Ok(ret)
        }
    }

    // sys
    #[derive(Debug, PartialEq, Deserialize)]
    /// Decoded system configuration
    pub struct DecodedSystemConfig {
        mode: Option<ConfigMode>,
        rs_window: Option<u64>,
        autorecover: Option<AutoRecoverMode>,
    }
    #[derive(Debug, PartialEq, Deserialize)]
    pub struct DecodedAuth {
        plugin: Option<AuthDriver>,
        root_pass: Option<String>,
    }

    // ep
    #[derive(Debug, PartialEq, Deserialize)]
    /// Decoded endpoint configuration
    pub struct DecodedEPConfig {
        secure: Option<DecodedEPSecureConfig>,
        insecure: Option<DecodedEPInsecureConfig>,
    }
    #[derive(Debug, PartialEq, Deserialize)]
    /// Decoded secure port configuration
    pub struct DecodedEPSecureConfig {
        host: String,
        port: u16,
        cert: String,
        private_key: String,
        pkey_passphrase: String,
    }

    #[derive(Debug, PartialEq, Deserialize)]
    /// Decoded insecure port configuration
    pub struct DecodedEPInsecureConfig {
        host: String,
        port: u16,
    }
    impl Into<ConfigEndpointTcp> for DecodedEPInsecureConfig {
        fn into(self) -> ConfigEndpointTcp {
            let Self { host, port } = self;
            ConfigEndpointTcp { host, port }
        }
    }
}
