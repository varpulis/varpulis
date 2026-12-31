//! The names of a Windows event: that of its `EventID` (`WinEvent5145`,
//! `SysmonProcessCreate`), and that of the log its `Channel` names
//! (`WindowsSecurity`), as a Sigma rule reads it.

/// Each log that has a name: its channel, and the name. The names are those
/// of Sigma's table of Windows services. A channel with two names has a line
/// for each.
static LOGS: &[(&str, &str)] = &[
    ("Security", "WindowsSecurity"),
    ("Application", "WindowsApplication"),
    ("System", "WindowsSystem"),
    ("Microsoft-Windows-Sysmon/Operational", "WindowsSysmon"),
    (
        "Microsoft-Windows-PowerShell/Operational",
        "WindowsPowershell",
    ),
    ("PowerShellCore/Operational", "WindowsPowershell"),
    ("Windows PowerShell", "WindowsPowershellClassic"),
    (
        "Microsoft-Windows-TaskScheduler/Operational",
        "WindowsTaskscheduler",
    ),
    ("Microsoft-Windows-WMI-Activity/Operational", "WindowsWmi"),
    ("DNS Server", "WindowsDnsServer"),
    (
        "Microsoft-Windows-DNS-Server/Audit",
        "WindowsDnsServerAudit",
    ),
    (
        "Microsoft-Windows-DNS-Server/Analytical",
        "WindowsDnsServerAnalytic",
    ),
    (
        "Microsoft-Windows-DriverFrameworks-UserMode/Operational",
        "WindowsDriverFramework",
    ),
    ("Microsoft-Windows-NTLM/Operational", "WindowsNtlm"),
    ("AD FS/Admin", "WindowsAdfs"),
    ("Microsoft-Windows-DHCP-Server/Operational", "WindowsDhcp"),
    ("MSExchange Management", "WindowsMsexchangeManagement"),
    (
        "Microsoft-Windows-AppLocker/MSI and Script",
        "WindowsApplocker",
    ),
    (
        "Microsoft-Windows-AppLocker/EXE and DLL",
        "WindowsApplocker",
    ),
    (
        "Microsoft-Windows-AppLocker/Packaged app-Deployment",
        "WindowsApplocker",
    ),
    (
        "Microsoft-Windows-AppLocker/Packaged app-Execution",
        "WindowsApplocker",
    ),
    (
        "Microsoft-Windows-PrintService/Admin",
        "WindowsPrintserviceAdmin",
    ),
    (
        "Microsoft-Windows-PrintService/Operational",
        "WindowsPrintserviceOperational",
    ),
    (
        "Microsoft-Windows-CodeIntegrity/Operational",
        "WindowsCodeintegrityOperational",
    ),
    (
        "Microsoft-Windows-SmbClient/Security",
        "WindowsSmbclientSecurity",
    ),
    (
        "Microsoft-Windows-SmbClient/Connectivity",
        "WindowsSmbclientConnectivity",
    ),
    (
        "Microsoft-Windows-SMBServer/Connectivity",
        "WindowsSmbserverConnectivity",
    ),
    (
        "Microsoft-Windows-Windows Firewall With Advanced Security/Firewall",
        "WindowsFirewallAs",
    ),
    (
        "Microsoft-Windows-Bits-Client/Operational",
        "WindowsBitsClient",
    ),
    (
        "Microsoft-Windows-Windows Defender/Operational",
        "WindowsWindefend",
    ),
    (
        "Microsoft-Windows-TerminalServices-LocalSessionManager/Operational",
        "WindowsTerminalservicesLocalsessionmanager",
    ),
    (
        "Microsoft-ServiceBus-Client/Operational",
        "WindowsServicebusClient",
    ),
    (
        "Microsoft-ServiceBus-Client/Admin",
        "WindowsServicebusClient",
    ),
    (
        "Microsoft-ServiceBus-Client/Operational",
        "WindowsMicrosoftServicebusClient",
    ),
    (
        "Microsoft-ServiceBus-Client/Admin",
        "WindowsMicrosoftServicebusClient",
    ),
    ("Microsoft-Windows-LDAP-Client/Debug", "WindowsLdap"),
    ("Microsoft-Windows-LDAP-Client/Debug", "WindowsLdapDebug"),
    (
        "Microsoft-Windows-Security-Mitigations/Kernel Mode",
        "WindowsSecurityMitigations",
    ),
    (
        "Microsoft-Windows-Security-Mitigations/User Mode",
        "WindowsSecurityMitigations",
    ),
    (
        "Microsoft-Windows-Diagnosis-Scripted/Operational",
        "WindowsDiagnosisScripted",
    ),
    (
        "Microsoft-Windows-Shell-Core/Operational",
        "WindowsShellCore",
    ),
    ("OpenSSH/Operational", "WindowsOpenssh"),
    (
        "Microsoft-Windows-BitLocker/BitLocker Management",
        "WindowsBitlocker",
    ),
    ("Microsoft-Windows-VHDMP/Operational", "WindowsVhdmp"),
    (
        "Microsoft-Windows-AppXDeploymentServer/Operational",
        "WindowsAppxdeploymentServer",
    ),
    ("Microsoft-Windows-LSA/Operational", "WindowsLsaServer"),
    (
        "Microsoft-Windows-AppxPackaging/Operational",
        "WindowsAppxpackagingOm",
    ),
    (
        "Microsoft-Windows-DNS Client Events/Operational",
        "WindowsDnsClient",
    ),
    (
        "Microsoft-Windows-AppModel-Runtime/Admin",
        "WindowsAppmodelRuntime",
    ),
    ("Microsoft-Windows-CAPI2/Operational", "WindowsCapi2"),
    (
        "Microsoft-Windows-CertificateServicesClient-Lifecycle-System/Operational",
        "WindowsCertificateservicesclientLifecycleSystem",
    ),
    (
        "Microsoft-Windows-Application-Experience/Program-Telemetry",
        "WindowsApplicationExperience",
    ),
    (
        "Microsoft-Windows-Application-Experience/Program-Compatibility-Assistant",
        "WindowsApplicationExperience",
    ),
    ("Microsoft-Windows-Hyper-V-Worker", "WindowsHyperVWorker"),
    (
        "Microsoft-IIS-Configuration/Operational",
        "WindowsIisConfiguration",
    ),
    (
        "Microsoft-Windows-Kernel-EventTracing",
        "WindowsKernelEventTracing",
    ),
    (
        "Microsoft-Windows-Kernel-ShimEngine/Operational",
        "WindowsKernelShimengine",
    ),
    (
        "Microsoft-Windows-Kernel-ShimEngine/Diagnostic",
        "WindowsKernelShimengine",
    ),
    ("Microsoft-Windows-Ntfs/Operational", "WindowsNtfs"),
    ("Microsoft-Windows-SENSE/Operational", "WindowsSense"),
];

/// The type of a Windows event: the event `id` of the log `channel`.
pub(super) fn windows_event_type(id: i64, channel: &str) -> String {
    if !channel.contains("Sysmon") {
        return format!("WinEvent{id}");
    }
    let name = match id {
        1 => "ProcessCreate",
        2 => "FileCreateTime",
        3 => "NetworkConnect",
        5 => "ProcessTerminate",
        7 => "ImageLoad",
        8 => "CreateRemoteThread",
        10 => "ProcessAccess",
        11 => "FileCreate",
        12 => "RegistryAddDel",
        13 => "RegistryValueSet",
        15 => "FileCreateStreamHash",
        17 => "PipeCreated",
        18 => "PipeConnected",
        22 => "DnsQuery",
        23 => "FileDelete",
        _ => return format!("Sysmon{id}"),
    };
    format!("Sysmon{name}")
}

/// The name of the log `channel`, compared without case: the first of its
/// names that `reads` takes.
pub(super) fn log_event_type(channel: &str, reads: impl Fn(&str) -> bool) -> Option<&'static str> {
    LOGS.iter()
        .filter(|(of, _)| of.eq_ignore_ascii_case(channel))
        .map(|&(_, name)| name)
        .find(|name| reads(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each channel of the table gives each of its names to a program that
    /// reads it, whatever the case the channel is written in.
    #[test]
    fn each_log_has_its_name() {
        for &(channel, name) in LOGS {
            for written in [
                channel.to_string(),
                channel.to_lowercase(),
                channel.to_uppercase(),
            ] {
                let got = log_event_type(&written, |read| read == name);
                assert_eq!(got, Some(name), "{written}");
            }
        }
        assert_eq!(log_event_type("Security", |_| false), None);
        assert_eq!(log_event_type("No such log", |_| true), None);
        assert_eq!(log_event_type("", |_| true), None);
    }

    /// A channel with two names gives the one the program reads, the first of
    /// the table when it reads both.
    #[test]
    fn a_log_with_two_names() {
        let channel = "Microsoft-Windows-LDAP-Client/Debug";
        let both = log_event_type(channel, |_| true);
        assert_eq!(both, Some("WindowsLdap"));
        let second = log_event_type(channel, |name| name == "WindowsLdapDebug");
        assert_eq!(second, Some("WindowsLdapDebug"));
    }
}
