//! The names of a Windows event: that of its `EventID` (`WinEvent5145`,
//! `SysmonProcessCreate`), and that of the log its `Channel` names
//! (`WindowsSecurity`), as a Sigma rule reads it.

use std::sync::Arc;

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

/// How a program reads the events of Windows: what a reader needs to name one
/// that names no type.
#[doc(hidden)]
#[derive(Debug, Clone, Default)]
pub struct WindowsTypes {
    /// The logs that the program reads by their name: the channel, the name.
    logs: Vec<(&'static str, &'static str)>,
    /// The types it reads that are an event's own name, those that it makes too.
    own: Vec<Box<str>>,
    /// See [`WindowsTypes::by_one_name`].
    by_one_name: u64,
}

impl WindowsTypes {
    /// For a program that reads none.
    pub const fn new() -> Self {
        Self {
            logs: Vec::new(),
            own: Vec::new(),
            by_one_name: 0,
        }
    }

    /// For a program whose streams read the types of `read`, and which makes
    /// those that are not in `from_outside` itself. An event is given the name
    /// of its log only when that one comes from outside: what a stream called
    /// `WindowsSecurity` gives is not that log.
    pub fn of<T: AsRef<str>>(read: &[T], from_outside: &[T]) -> Self {
        let is_own = |ty: &&str| ty.starts_with("WinEvent") || ty.starts_with("Sysmon");
        Self {
            logs: (LOGS.iter().copied())
                .filter(|(_, name)| from_outside.iter().any(|ty| ty.as_ref() == *name))
                .collect(),
            own: (read.iter().map(AsRef::as_ref))
                .filter(is_own)
                .map(Into::into)
                .collect(),
            by_one_name: 0,
        }
    }

    /// How many events were named that the program reads by another name too:
    /// the streams on that one do not see them.
    pub const fn by_one_name(&self) -> u64 {
        self.by_one_name
    }

    /// The type of the event `id` of the log `channel`: its own name, or that
    /// of its log when the program reads that one from outside and nothing in it
    /// reads the event's. The channel is compared without case.
    pub(super) fn type_of(&mut self, id: i64, channel: &str) -> Arc<str> {
        let own = windows_event_type(id, channel);
        let is_of = |log: &&(&str, &str)| log.0.eq_ignore_ascii_case(channel);
        let mut logs = self.logs.iter().filter(is_of);
        let Some(&(_, log)) = logs.next() else {
            return own.into();
        };
        let reads_own = self.own.iter().any(|ty| **ty == *own);
        if reads_own || logs.next().is_some() {
            self.by_one_name += 1;
        }
        if reads_own {
            own.into()
        } else {
            log.into()
        }
    }
}

/// The type of a Windows event: the event `id` of the log `channel`.
fn windows_event_type(id: i64, channel: &str) -> String {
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

#[cfg(test)]
mod tests {
    use super::*;

    /// Each channel of the table gives each of its names to a program that
    /// reads it, whatever the case the channel is written in.
    #[test]
    fn each_log_has_its_name() {
        for &(channel, name) in LOGS {
            let mut types = WindowsTypes::of(&[name], &[name]);
            for written in [
                channel.to_string(),
                channel.to_lowercase(),
                channel.to_uppercase(),
            ] {
                assert_eq!(&*types.type_of(5145, &written), name, "{written}");
            }
            assert_eq!(types.by_one_name(), 0);
        }
        let every: Vec<&str> = LOGS.iter().map(|(_, name)| *name).collect();
        let mut types = WindowsTypes::of(&every, &every);
        assert_eq!(&*types.type_of(7, "No such log"), "WinEvent7");
        assert_eq!(&*types.type_of(7, ""), "WinEvent7");
        assert_eq!(types.by_one_name(), 0);
        let mut none = WindowsTypes::new();
        assert_eq!(&*none.type_of(5145, "Security"), "WinEvent5145");
    }

    /// An event that the program reads by two names comes under one, which is
    /// its own when that is one of them, and is counted.
    #[test]
    fn an_event_that_is_read_by_two_names_counts() {
        let named = |read: &[&str], id, channel| {
            let mut types = WindowsTypes::of(read, read);
            let name = types.type_of(id, channel);
            (name.to_string(), types.by_one_name())
        };
        let ldap = "Microsoft-Windows-LDAP-Client/Debug";
        let two = ["WindowsLdapDebug", "WindowsLdap"];
        for (read, id, channel, name, count) in [
            (
                &["WindowsSecurity", "WinEvent5145"][..],
                5145,
                "security",
                "WinEvent5145",
                1,
            ),
            (
                &["WindowsSecurity", "WinEvent5145"],
                4624,
                "Security",
                "WindowsSecurity",
                0,
            ),
            (
                &["WindowsSystem", "WinEvent5145"],
                5145,
                "Security",
                "WinEvent5145",
                0,
            ),
            (&["WinEvent5145"], 5145, "Security", "WinEvent5145", 0),
            (&two, 1, ldap, "WindowsLdap", 1),
            (&two[..1], 1, ldap, "WindowsLdapDebug", 0),
        ] {
            let got = named(read, id, channel);
            assert_eq!(
                got,
                (name.to_string(), count),
                "{read:?}, {id} of {channel}"
            );
        }
        let sysmon = "Microsoft-Windows-Sysmon/Operational";
        let read = ["WindowsSysmon", "SysmonProcessCreate"];
        assert_eq!(named(&read, 1, sysmon), ("SysmonProcessCreate".into(), 1));
        assert_eq!(named(&read, 29, sysmon), ("WindowsSysmon".into(), 0));
    }
}
