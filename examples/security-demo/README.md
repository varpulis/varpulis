# Varpulis Security Demo: APT Kill Chain Detection

Rules for the steps of an APT29-style attack, from the first script to the
exfiltration, over Sysmon logs. Most of them are sequences: one event, then
another that follows it on the same host or on the next one, within a time
counted in the logs.

## Quick Start

```bash
# Run all detections (7 tests)
bash examples/security-demo/run_demo.sh

# Or run individually:
varpulis simulate -p examples/security-demo/detect_full_killchain.vpl \
  -e examples/security-demo/data/apt29_full_chain.jsonl -v -w 1
```

## Detection Rules

| Rule | MITRE ATT&CK | Pattern | Type |
|------|:------------:|---------|------|
| [Scripting -> Discovery](detect_scripting_to_discovery.vpl) | T1059.001, T1057 | PowerShell/cscript spawns recon commands | 2-step sequence |
| [Credential Dumping](detect_credential_dumping.vpl) | T1003.001 | LSASS memory access (mimikatz, procdump) | Single-event filter |
| [Lateral Movement](detect_lateral_movement.vpl) | T1021.002 | SMB connection -> remote service execution | 2-step cross-host |
| [Persistence](detect_persistence_registry.vpl) | T1547.001 | Process -> Registry Run key modification | 2-step sequence |
| [Data Staging + Exfil](detect_data_staging_exfil.vpl) | T1560, T1041 | Archive creation -> external network connection | 2-step sequence |
| [Full Kill Chain](detect_full_killchain.vpl) | T1059, T1003, T1021, T1041 | Script -> Credential -> Lateral -> Exfil | **4-step sequence** |

## How It Works

`varpulis simulate` reads Sysmon JSON Lines (MORDOR format) as they are. A line
that names no `event_type` and no `type` takes its type from its `EventID` (a
number, or a string that holds one) and its `Channel`:

| EventID | Event Type | Key Fields |
|---------|-----------|------------|
| 1 | `SysmonProcessCreate` | Image, CommandLine, ParentImage, User |
| 3 | `SysmonNetworkConnect` | SourceIp, DestinationIp, DestinationPort |
| 10 | `SysmonProcessAccess` | SourceImage, TargetImage, GrantedAccess |
| 11 | `SysmonFileCreate` | Image, TargetFilename |
| 13 | `SysmonRegistryValueSet` | Image, TargetObject, Details |

On a channel other than Sysmon's, `EventID` 4624 is a `WinEvent4624`.

A field has the type its exporter gives it. Some write a port as a number and
some as a string (`"DestinationPort": "445"`), so the rules compare
`to_int(DestinationPort)`, which takes both.

VPL rules express multi-step attack patterns as sequences over time, whose
steps compare the fields of different events. The correlation rules of Sigma
convert to such sequences with the
[Sigma converter](https://github.com/varpulis/pySigma-backend-varpulis).

## Alert Format

All rules emit a consistent JSON alert schema:

```json
{
  "event_type": "KillChainAlert",
  "rule": "full_killchain",
  "mitre": "T1059,T1003.001,T1021.002,T1041",
  "severity": "critical",
  "host": "WS01",
  "summary": "Full APT kill chain detected: execution -> credential theft -> lateral movement -> exfiltration"
}
```

## Dataset

Events are hand-crafted Sysmon JSONL based on APT29 (Cozy Bear) TTPs from the
[MORDOR / Security Datasets](https://github.com/OTRF/Security-Datasets) project.
Real MORDOR datasets can be used directly: they are in the same format.
