/*
 * Created on Wed Nov 29 2023
 *
 * This file is a part of Skytable
 * Skytable (formerly known as TerrabaseDB or Skybase) is a free and open-source
 * NoSQL database written by Sayan Nandan ("the Author") with the
 * vision to provide flexibility in data modelling without compromising
 * on performance, queryability or scalability.
 *
 * Copyright (c) 2023, Sayan Nandan <ohsayan@outlook.com>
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

use crate::{
    engine::config::{
        self, AuthDriver, AutoRecoverMode, CLIConfigParseReturn, ConfigAuth, ConfigEndpoint,
        ConfigEndpointTcp, ConfigEndpointTls, ConfigMode, ConfigReturn, ConfigSystem,
        Configuration, CsCli, CsEnv, CsFile, ParsedRawArgs, TXT_HELP,
    },
    util::test_utils::with_files,
};

/*
    CLI tests
*/

fn extract_cli_args(payload: &str) -> ParsedRawArgs<String> {
    extract_cli_args_raw(payload).into_config()
}
fn extract_cli_args_raw(payload: &str) -> CLIConfigParseReturn<ParsedRawArgs<String>> {
    config::CsCli::parse_cli_args(payload.split_ascii_whitespace().map_while(|item| {
        let mut item = item.trim();
        if item.ends_with("\n") {
            item = &item[..item.len() - 1];
        }
        if item.is_empty() {
            None
        } else {
            Some(item)
        }
    }))
    .unwrap()
}
#[sky_macros::test]
fn parse_cli_args_simple() {
    let payload = "skyd --mode dev --endpoint tcp@localhost:2003";
    let cfg = extract_cli_args(payload);
    let expected: ParsedRawArgs<String> = ParsedRawArgs(into_dict! {
        "mode" => vec!["dev".into()],
        "endpoint" => vec!["tcp@localhost:2003".into()]
    });
    assert_eq!(cfg, expected);
}
#[sky_macros::test]
fn parse_cli_args_packed() {
    let payload = "skyd --mode=dev --endpoint=tcp@localhost:2003";
    let cfg = extract_cli_args(payload);
    let expected: ParsedRawArgs<String> = ParsedRawArgs(into_dict! {
        "mode" => vec!["dev".into()],
        "endpoint" => vec!["tcp@localhost:2003".into()]
    });
    assert_eq!(cfg, expected);
}
#[sky_macros::test]
fn parse_cli_args_multi() {
    let payload = "skyd --mode=dev --endpoint tcp@localhost:2003";
    let cfg = extract_cli_args(payload);
    let expected: ParsedRawArgs<String> = ParsedRawArgs(into_dict! {
        "mode" => vec!["dev".into()],
        "endpoint" => vec!["tcp@localhost:2003".into()]
    });
    assert_eq!(cfg, expected);
}
#[sky_macros::test]
fn parse_validate_cli_args() {
    with_files(
        [
            "__cli_args_test_private.key",
            "__cli_args_test_cert.pem",
            "__cli_args_test_passphrase.key",
        ],
        |[pkey, cert, pass]| {
            let payload = format!(
                "skyd --mode=dev \
                --endpoint tcp@127.0.0.1:2003 \
                --endpoint tls@127.0.0.2:2004 \
                --service-window=600 \
                --tlskey {pkey} \
                --tlscert {cert} \
                --tls-passphrase {pass} \
                --auth-plugin pwd \
                --auth-root-password password12345678
                "
            );
            let cfg = extract_cli_args(&payload);
            let ret = config::parse_configuration_from_argmap::<CsCli, _>(cfg)
                .unwrap()
                .unwrap();
            assert_eq!(
                ret,
                Configuration::new(
                    ConfigEndpoint::Multi(
                        ConfigEndpointTcp::new("127.0.0.1".into(), 2003),
                        ConfigEndpointTls::new(
                            ConfigEndpointTcp::new("127.0.0.2".into(), 2004),
                            "".into(),
                            "".into(),
                            "".into()
                        )
                    ),
                    ConfigMode::Dev,
                    ConfigSystem::new(600, AutoRecoverMode::default()),
                    ConfigAuth::new(AuthDriver::Pwd, "password12345678".into())
                )
            )
        },
    );
}
#[sky_macros::test]
fn parse_validate_cli_args_help_and_version() {
    let pl1 = "skyd --help";
    let pl2 = "skyd --version";
    let ret1 = extract_cli_args_raw(pl1);
    let ret2 = extract_cli_args_raw(pl2);
    assert_eq!(ret1, CLIConfigParseReturn::Help(TXT_HELP.to_owned()));
    assert_eq!(ret2, CLIConfigParseReturn::Version);
    CsCli::set_cli_src(vec!["skyd".into(), "--help".into()]);
    let ret3 = config::check_configuration().unwrap();
    CsCli::set_cli_src(vec!["skyd".into(), "--version".into()]);
    let ret4 = config::check_configuration().unwrap();
    assert_eq!(
        ret3,
        ConfigReturn::HelpMessage(config::TXT_HELP.to_string())
    );
    assert_eq!(
        ret4,
        ConfigReturn::HelpMessage(format!(
            "Skytable Database Server (skyd) v{}",
            libsky::variables::VERSION
        ))
    );
}

/*
    env tests
*/

fn vars_to_args(variables: &[String]) -> ParsedRawArgs<String> {
    ParsedRawArgs(
        variables
            .iter()
            .map(|var| {
                var.split("=")
                    .map(ToString::to_string)
                    .collect::<Vec<String>>()
            })
            .map(|mut v| {
                let key = v.remove(0);
                let values = v.remove(0).split(",").map(ToString::to_string).collect();
                (key, values)
            })
            .collect(),
    )
}
#[sky_macros::test]
fn parse_env_args_simple() {
    let variables = [
        format!("SKYDB_TLS_CERT=/var/skytable/keys/cert.pem"),
        format!("SKYDB_TLS_KEY=/var/skytable/keys/private.key"),
        format!("SKYDB_AUTH_PLUGIN=pwd"),
        format!("SKYDB_AUTH_ROOT_PASSWORD=password12345678"),
        format!("SKYDB_ENDPOINTS=tcp@localhost:8080"),
        format!("SKYDB_RUN_MODE=dev"),
        format!("SKYDB_SERVICE_WINDOW=600"),
    ];
    let expected_args = vars_to_args(&variables);
    CsEnv::set_env_src(variables.into());
    let args = CsEnv::parse_env_args().unwrap().unwrap();
    assert_eq!(args, expected_args);
}
#[sky_macros::test]
fn parse_env_args_multi() {
    let variables = [
        format!("SKYDB_TLS_CERT=/var/skytable/keys/cert.pem"),
        format!("SKYDB_TLS_KEY=/var/skytable/keys/private.key"),
        format!("SKYDB_AUTH_PLUGIN=pwd"),
        format!("SKYDB_AUTH_ROOT_PASSWORD=password12345678"),
        format!("SKYDB_ENDPOINTS=tcp@localhost:8080,tls@localhost:8081"),
        format!("SKYDB_RUN_MODE=dev"),
        format!("SKYDB_SERVICE_WINDOW=600"),
    ];
    let expected_args = vars_to_args(&variables);
    CsEnv::set_env_src(variables.into());
    CsCli::set_cli_src(intovec!["skyd"]);
    let args = CsEnv::parse_env_args().unwrap().unwrap();
    assert_eq!(args, expected_args);
}
#[sky_macros::test]
fn parse_validate_env_args() {
    with_files(
        [
            "__env_args_test_cert.pem",
            "__env_args_test_private.key",
            "__env_args_test_private.passphrase.txt",
        ],
        |[cert, key, pass]| {
            let variables = [
                format!("SKYDB_AUTH_PLUGIN=pwd"),
                format!("SKYDB_AUTH_ROOT_PASSWORD=password12345678"),
                format!("SKYDB_TLS_CERT={cert}"),
                format!("SKYDB_TLS_KEY={key}"),
                format!("SKYDB_TLS_PRIVATE_KEY_PASSWORD={pass}"),
                format!("SKYDB_ENDPOINTS=tcp@localhost:8080,tls@localhost:8081"),
                format!("SKYDB_RUN_MODE=dev"),
                format!("SKYDB_SERVICE_WINDOW=600"),
            ];
            CsEnv::set_env_src(variables.into());
            CsCli::set_cli_src(intovec!["skyd"]);
            let cfg = config::check_configuration().unwrap().into_config();
            assert_eq!(
                cfg,
                Configuration::new(
                    ConfigEndpoint::Multi(
                        ConfigEndpointTcp::new("localhost".into(), 8080),
                        ConfigEndpointTls::new(
                            ConfigEndpointTcp::new("localhost".into(), 8081),
                            "".into(),
                            "".into(),
                            "".into()
                        )
                    ),
                    ConfigMode::Dev,
                    ConfigSystem::new(600, AutoRecoverMode::default()),
                    ConfigAuth::new(AuthDriver::Pwd, "password12345678".into())
                )
            )
        },
    );
}
const CONFIG_FILE: &str = "\
system:
  mode: dev
  rs_window: 600

auth:
  plugin: pwd
  root_pass: password12345678

endpoints:
  secure:
    host: 127.0.0.1
    port: 2004
    cert: ._test_sample_cert.pem
    private_key: ._test_sample_private.key
    pkey_passphrase: ._test_sample_private.pass.txt
  insecure:
    host: 127.0.0.1
    port: 2003
    ";
#[sky_macros::test]
fn test_config_file() {
    with_files(
        [
            "._test_sample_cert.pem",
            "._test_sample_private.key",
            "._test_sample_private.pass.txt",
        ],
        |_| {
            CsCli::set_cli_src(vec!["skyd".into(), "--config=config.yml".into()]);
            CsFile::set_file_src(CONFIG_FILE);
            let cfg = config::check_configuration().unwrap().into_config();
            assert_eq!(
                cfg,
                Configuration::new(
                    ConfigEndpoint::Multi(
                        ConfigEndpointTcp::new("127.0.0.1".into(), 2003),
                        ConfigEndpointTls::new(
                            ConfigEndpointTcp::new("127.0.0.1".into(), 2004),
                            "".into(),
                            "".into(),
                            "".into()
                        )
                    ),
                    ConfigMode::Dev,
                    ConfigSystem::new(600, AutoRecoverMode::default()),
                    ConfigAuth::new(AuthDriver::Pwd, "password12345678".into())
                )
            )
        },
    )
}

#[test]
fn test_default_config() {
    CsCli::set_cli_src(intovec!["skyd"]);
    assert_eq!(
        config::check_configuration().unwrap(),
        ConfigReturn::Run(None)
    );
}

/*
    misc
*/

impl Configuration {
    pub fn new(
        endpoints: ConfigEndpoint,
        mode: ConfigMode,
        system: ConfigSystem,
        auth: ConfigAuth,
    ) -> Self {
        Self {
            mode,
            system,
            auth,
            endpoints,
        }
    }
}

impl ConfigAuth {
    pub fn new(plugin: AuthDriver, root_key: String) -> Self {
        Self {
            plugin,
            root_key: Some(root_key),
        }
    }
}
impl ConfigEndpointTcp {
    pub fn new(host: String, port: u16) -> Self {
        Self { host, port }
    }
}

impl ConfigEndpointTls {
    pub fn new(
        tcp: ConfigEndpointTcp,
        cert: String,
        private_key: String,
        pkey_pass: String,
    ) -> Self {
        Self {
            tcp,
            cert,
            private_key,
            pkey_pass,
        }
    }
}

impl ConfigSystem {
    pub fn new(reliability_system_window: u64, auto_repair_mode: AutoRecoverMode) -> Self {
        Self {
            reliability_system_window,
            auto_repair_mode,
        }
    }
}

impl<'a> PartialEq<ParsedRawArgs<String>> for ParsedRawArgs<&'a str> {
    fn eq(&self, other: &ParsedRawArgs<String>) -> bool {
        if other.0.len() == self.0.len() {
            for (k, v) in self.0.iter() {
                match other.0.get(*k) {
                    Some(lhs) if v == lhs => {}
                    _ => return false,
                }
            }
            true
        } else {
            false
        }
    }
}
impl<'a> PartialEq<ParsedRawArgs<&'a str>> for ParsedRawArgs<String> {
    fn eq(&self, other: &ParsedRawArgs<&'a str>) -> bool {
        if other.0.len() == self.0.len() {
            for (k, v) in other.0.iter() {
                match self.0.get(*k) {
                    Some(lhs) if v == lhs => {}
                    _ => return false,
                }
            }
            true
        } else {
            false
        }
    }
}
