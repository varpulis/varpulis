---
description: Three tests that show whether a SIEM correlation engine loses alerts under load, and how to run the rules on the event stream with Varpulis, next to the SIEM you keep.
---

# Moving SIEM correlation rules onto the event stream

*Three tests that show whether your correlation engine loses alerts under load, and how to run the rules next to the SIEM you keep.*

---

If you run correlation rules on a busy SIEM, you may know the symptom that brings people to a page like this one: a rule that fires every time in the lab stays silent during the incident it was written for. Often the rule and the data are the ones from the lab, and only the volume changed.

This guide is for SIEM engineers deciding whether to keep tuning those rules or to run them somewhere else. I assume you know Sysmon and Sigma, so I'll skip the introductions.

## Where correlation breaks

A SIEM parses logs into its normalized schema, then correlates the normalized events. Parsing costs about the same per event whatever the volume. A rule with a window, though, keeps state for every partial match still waiting for its next step, so its memory grows with the matches in flight, and every new event is checked against them. It is also only as right as its input: a rule over the last ten minutes needs those ten minutes of events to reach it in time, and the engine to still hold the partial matches they complete. When a collector falls behind or memory runs short, a correlation engine can lose a match without telling anyone, and you can test whether yours does.

## Three tests for the engine you have

Here are the three ways I know a rule goes quiet without an error, each with a test for your current engine and what Varpulis does today.

### Does it drop late events, and say so?

Take a day of normalized events and inject an attack sequence that spans two sources, say a network connection from one collector and a process start from another. Replay the day twice into a test instance, once as recorded and once with the second source held back ten minutes. If the delayed replay raises fewer alerts and no counter or log line accounts for the difference, late input is dropped in silence.

Varpulis measures windows and `.within()` between the timestamps the events carry, and a [window](./reference/windows-aggregations.md#when-windows-close) fed by several event types waits for the slowest of them. A sequence waits too: a partial match stays open until the clock of an event type it still needs has passed its deadline ([Timeout Handling](./guides/sase-patterns.md#timeout-handling)), so a process start read ten minutes behind the connections still completes its match. Where the connections are the ones read ten minutes behind, the sequence still has the process starts that it read, and the match comes with the connection. A rule that ends on an absence (`-> NOT`) is judged the same way: an acknowledgement read before the alert that it answers still cancels the escalation, unless the source of the alerts was silent for longer than the idle grace. Where one host's events come behind another's, the partial matches they open stay open as much longer as they came late, so the rest of that host's events still find them. Sequences are stricter within one host: an event that lags more than those before it can find its partial match expired, or the step after it gone. Declaring `.watermark(out_of_order: 10m)` on the stream that holds the sequence keeps both ten more minutes. A step that an open partial match does not take because it is stamped before that match's latest event counts in `sequence_steps_out_of_order`. Two cases are not covered today. In a sequence with a repetition, an absence between two steps, a `.not()`, an `and` or an `or`, a step that arrives before the first one is not matched, and there is no counter for it, nor for an event that came too late for its partial match, which had expired.

### Does it evict partial matches, and say so?

Replay a noisy source (failed logons, say) at several times its usual rate, with one injected sequence whose first step sits early in the window. If the alert stops firing as the rate grows and the engine reports no eviction, it sheds partial matches in silence.

Varpulis does not evict by default. A pattern keeps at most 10 000 partial matches open (per partition with `.partition_by()`), and past that cap it opens no new ones and counts each refusal as `runs_dropped`. One exception: a partial match whose deadline is behind the latest time read gives its place to a new one at the cap, the earliest deadlines first, when nothing says that its next event is on its way, because that event type is rare or silent. It counts as `runs_dropped` too if the event comes after all. Where the source of the next step lags, the partial matches that wait for it keep their places. [Vejas](https://github.com/cpoder/vejas/blob/master/docs/book/src/concepts/detects.md#what-the-engine-loses-counted), the runtime that runs Varpulis rules on a live bus, publishes the counters of each detect unit on `/metrics` as `vejas_detect_losses_total{unit, kind}`, and reports a lost run on its log and on the bus, at most once a minute. (`filters_without_value` counts the events a `.where()` or a sequence step could not judge, a field missing or of another type.) `VEJAS_DETECT_MAX_RUNS` sets the cap. Size it as first steps per second times how long a first step waits, the `within` plus how far the source of the next step lags: 50 SMB connections a second under a two-minute `within` keep 6 000 matches open, and 9 000 where the process starts come one minute behind, at 3 to 4 KB each in a Vejas unit. Where the next step is rare, or its event type never comes, the partial matches go up to the cap and make room there ([Timeout Handling](./guides/sase-patterns.md#timeout-handling)).

### Does a heavy rule slow the light ones?

Load a deliberately expensive rule next to a cheap one (a 24-hour count of logons per user over a large directory does the job), inject the cheap rule's sequence, and measure the delay between its last event and the alert, with and without the heavy rule. If the delay grows, your rules wait in the same queue.

In Vejas, each detect unit is one `.vpl` file with its own thread and its own durable consumer, so a heavy unit falls behind on its own consumer while the others keep reading theirs. Units still share the CPU and memory of the process, and the rules inside one file share its thread, so an expensive rule goes in a file of its own.

## The SIEM keeps its job

The SIEM keeps collection, parsing, storage, search and the analyst UI. Only correlation moves, to Vejas detect units that read the normalized events, and the alerts go back into the SIEM. Varpulis is the engine inside them (its own server and cluster are retired, see [ADR-008](./adr/008-engine-only-platform-retired.md)).

```
┌───────────────────┐   normalized events   ┌──────────────────────┐
│ SIEM              │ ────────────────────> │ Vejas                │
│ collection        │     bus subjects      │ detect units (.vpl)  │
│ parsing           │                       │ Varpulis engine      │
│ storage, search   │ <──────────────────── │ losses on /metrics   │
│ analyst UI        │        alerts         │                      │
└───────────────────┘                       └──────────────────────┘
```

The seam is wherever your SIEM can hand out events after normalization and before correlation, so the fields its parsers extract come along. A [connector](https://vejas.dev/docs/connectors/catalog.html) puts the events on the Vejas bus (NATS JetStream): an HTTP POST to `http-in`, a Kafka topic, AMQP, MQTT, message queues, or NATS directly. The Kafka source is a bridge over `kcat` that keeps its offsets in Vejas, so a restart resumes where it stopped (CI tests that mechanism without a live broker, and `kcat` must be installed on the host). Alerts leave the same way, to the SIEM's API through an HTTP sink, or onto a topic or queue the SIEM reads.

### Field names, event types and event time

The rules below use plain normalized names (`host`, `dst_host`, `dst_ip`, `dst_port`, `image`, `parent_image`, `command_line`, `user`, `source_image`, `target_image`, `granted_access`, `src_host`, `logon_type`). Map each one to what your SIEM's normalized schema calls it. Each `.from()` names a subject and the event type of its payloads, and a payload with a string `event_type` field takes that type instead, so use one subject per category or let the forwarder set `event_type`.

The engine reads event time from `@timestamp` (RFC 3339), else `timestamp` (epoch milliseconds or RFC 3339), else `ts` (epoch milliseconds), and stamps a payload that has none of them when it arrives. That is acceptable for multi-minute windows on a healthy bus, and wrong as soon as a collector lags. There is no way today to name another field, so the forwarder has to put the SIEM's event time under one of those three names.

## Two rules, ported

A rule rarely translates line for line between engines, so what I port is its intent. Both rules run as they are in the [playground](https://www.varpulis-cep.com/playground/), which runs the engine in your browser with WebAssembly. Their `.from()` and `.to()` lines name the subjects a Vejas detect unit reads and writes (Vejas ignores the connector's `url`), and the playground accepts them and takes its events from its own editor.

### Lateral movement over SMB, then remote execution

A connection to port 445 on a host, then within two minutes a process started on that host by the service control manager (`services.exe`) or by the PsExec service. PsExec leaves that trace, and so do the tools that work like it, whatever their binary is called.

```vpl
connector Bus = nats (
    url: "ignored: the bus is NATS_URL"
)

event NetworkConnection:
    host: str
    dst_host: str
    dst_ip: str
    dst_port: int

event ProcessCreation:
    host: str
    image: str
    parent_image: str
    command_line: str
    user: str

stream Smb = NetworkConnection
    .from(Bus, topic: "vx.siem.network")
    .where(dst_port == 445)

stream ServiceChild = ProcessCreation
    .from(Bus, topic: "vx.siem.process")
    .where(ends_with(lower(parent_image), '\services.exe')
        or ends_with(lower(parent_image), '\psexesvc.exe'))

stream LateralMovement = Smb as smb
    -> ServiceChild where host == smb.dst_host as exec
    .within(2m)
    .emit(
        rule: "lateral_movement_smb",
        mitre: "T1021.002",
        source_host: smb.host,
        target_host: exec.host,
        target_ip: smb.dst_ip,
        image: exec.image,
        command_line: exec.command_line,
        user: exec.user
    )
    .to(Bus, topic: "vx.alerts.lateral")
```

The sample events hold one attack (ws-07 to srv-db-02) and one look-alike that must not fire: an SMB connection to a file server while a service starts on the print server. The run gives one detection, for srv-db-02.

[Run it in the playground](https://www.varpulis-cep.com/playground/#z=tVRta9swEP4rh_qhKSTGzrKNZWT0hcEGbTealFEQBMW-1mKWZO4Up6X0vw_5pXXSlnyaP0l3z91zd89Zj6IUU5E6azH1juB0zTADqzzDQFoAgDUVU5BC31lHmE3B5wirNYNmuDxZzJfXV-dSSHskrbRYofVwiX7j6O9Zk1Q7O20y5Y79FNhTc83YL98w6XLHUDryU9DWvzD8Jpci8xmhej-_NuoOe_dSEVq_3DWnzhhls2Whbd-8ZqT2Ki17QmVgblYwe91eExDdkjOD0zUPwbtSp2Fo1X3EGk1kmxApjlrsJkfCQdcdzGYwmXw86lMhVTrFs1wXGcx2G97PWDYBu4xoM15utM8HhdsgDfozORrCoZTcEHOE93jYBofPEewPLhnvkau0Ce73c648kiouXIUmKDirh6kY2KwaktG37abrgmtNw3jYrKJuYUIY3mPadaZ9ru1gbLpW0Wg_eKmc1gWG0RRNCUvT1rAM1GL4AjTaU41cJPE4ieJ4vOVmt6YUu5U1qyicen6v6A67lQ71vQOoF7xtR5c9f7uZdWh97vm2t7SG9E09ZLO4NSIcG0c3Gu9e74sqkDxH7XjqjRFDgWIqDuBcW2RQhKAtKCJdqQIcZUhf64fgGLw2GN6CTY4WtIdclSVazCJpD2DDo_gzuBItw_ziFLwDpmqUrUbxeBgSWOjvG7BX5BkUEFplMIOVtooeApIwgpNQaSTtccwAr_9DeGyfAClqYimGvUdGimfqzhGUkCKJoziaRMmzuXlwJpOP8CTt8SSQ7fx_PaatpK2CUpxNpfyjbeY2LCVX6brMlMfQY4Btv0Q76PkDezQfxtu_Ygjb3oF9JM0eSHG5gJPrxY9fVz8XN1LOb-aL7xdShNZqfZJkW5-g6q0usBYGCTZ5uKhOp04iZ2tkSdr6FhrBpQPVSfQpjG2PREnylkSBnUdx8qZK4_htlb7sV6mutc27d_SlcwVX_1Owd8n2Cyee_gE)

The join `host == smb.dst_host` keeps the look-alike quiet. Each SMB connection opens its own partial match, so a client that opens several raises one alert per connection, and a unit that crashes may raise an alert again when it restarts (alerts are at least once). Deduplicate on source and target where the alerts land.

[The same rule with the target's events arriving late](https://www.varpulis-cep.com/playground/#z=hVTva9swEP1XDu1DE0iM46UMPDLahsEGbTealFEQBMW-xmKWZHSyk1H6vw_5R-KkLfEn-XRP797p6V5YwWKWGK0xccbCTUkwAy0cwYBrAIDS5jFwJjfaWExjcBnCuiSQBPfXy8Xq8eGWM66HXHONFWoH9-i2xv6dN4dKo-PmpMyQi4GcbX5Tcqt3QrI4CRTGuhikdgeG39YkSDS3KD4-Xyqxwd5_ISxqtzoNJ0YpodNVLnU_XBLa9pdrchaFgoVaw-ytvAYQPFujBjcljcCZQia-adUuIIkq0A2Es2Gbu83Q4qBTB7MZTKeXwz4V2komOM9knsLsVPB5xqIBnDKiTmm1lS4b5GaLdtDvyXAEF5xTQ0wB7vCiBfvPWDgPLgh3SFXSgPt6boVDK_I7U6HyNzirmykISK0bkvG3Y9F1wfWd-vaQWgedYTwMd5h0yqTLpB5EqpOKSrrBoXJb5uhbkzclrFRbw8pTs9EhUUln68zlJIwmQRhGR9tkSptgZ1m1Dvyqt--E3WBnaV_fBwm1wVs5sujtt86sofW6t3fs0jqlH-plNsatM_yy2eha48xbv4gcraOgbU_tGDZiyGL2CW6lRgJhEaQGYa2sRA7Gpmi_1oPgCpxU6GfBNkMN0kEmigI1pgHXn2CZISQmz5vZYjSQrcbpehxGkIsNxSAdQWtVqJ_2CMgJVWAK0xBo5A-paX0Vzw4tCA2LuxtI9q9vD4jCECjg-iokgLevFF7aAcHZlsbhF85GvRHE2b60bsPfE2eTMAiDaTDZh5txNJ1ewivXV1EY0jmuA7bP9SxzpHE4eZcuCt-nm3ptJ8OgR3akobUTZ_OY8z9Sp2ZLnFOVlEUqHPo36tOOx-JJ9uIfOVSfo-O54GHHhjxH0piSs_slXD8uf_x6-Ll84nzxtFh-v-PMS2Ov_wE) is the first test seen from the inside: the process start, stamped 40 s, arrives after an SMB connection stamped 200 s, past the end of the two minutes, and the rule fires: the partial match waits for the process starts, whatever has been read of the connections.

### Credential dump, then remote use

A process opens LSASS with an access mask that includes reading its memory, and within the hour the same machine logs on to another one over the network. The first step is the usual single-event rule with an exclusion list, and the sequence adds the question an analyst asks next, whether that machine then logged on somewhere else.

```vpl
connector Bus = nats (
    url: "ignored: the bus is NATS_URL"
)

event ProcessAccess:
    host: str
    source_image: str
    target_image: str
    granted_access: str

event Logon:
    host: str
    src_host: str
    user: str
    logon_type: int

stream LsassRead = ProcessAccess
    .from(Bus, topic: "vx.siem.process_access")
    .where(ends_with(lower(target_image), '\lsass.exe')
        and (granted_access == "0x1010" or granted_access == "0x1410"
             or granted_access == "0x1438" or granted_access == "0x143a"
             or granted_access == "0x1fffff")
        and not (ends_with(lower(source_image), '\wininit.exe'))
        and not (ends_with(lower(source_image), '\csrss.exe')))

stream NetworkLogon = Logon
    .from(Bus, topic: "vx.siem.logon")
    .where(logon_type == 3)

stream CredentialUse = LsassRead as dump
    -> NetworkLogon where src_host == dump.host and host != dump.host as logon
    .within(1h)
    .emit(
        rule: "credential_dump_then_remote_use",
        mitre: "T1003.001,T1078",
        host: dump.host,
        dumped_by: dump.source_image,
        access: dump.granted_access,
        used_on: logon.host,
        user: logon.user
    )
    .to(Bus, topic: "vx.alerts.credentials")
```

The sample events hold a dump on ws-07, followed 25 minutes later by a network logon from ws-07 to srv-db-02, and one look-alike: `csrss.exe` reading LSASS on ws-11, then a logon from ws-11. The run gives one detection, for ws-07.

[Run it in the playground](https://www.varpulis-cep.com/playground/#z=rVXbjts2EP2VqfIQG7AFaZ10UxUu1tk-GttgvYu-EBBocWyxkUiBQ9nrBPn3gqQly95L0aJ6MCwO58yZMxd9j5ooiwqtFBZWG_jcEsxBcUswYgoAoDVVBiySW6UNigxsibBuCSTB3eJhlT_eL1nE1JgppnCHysIXowskWhTuNwsopSabAVkTXkm3psBc1nyLg2PLzRbts-Ot4cqiyHlADIYu2lJvtXoliinyi6OW0AxeK-ec20ODGUhlHSpZg7yGJXGie-QC5ucJBcd4Y3Q9-tzSBKxuZOEk2j3FJLGOm3D9SJdF46PLvkSDI1SC8r205ajSezSjYc7jCbxnrHKhY3zC90dP93AlYHQuBMznwKLkKU3ShEWgDbxi_-DsJyj_vHF79ulttBn_F2gb9_QadJkobeGZEsOmCErspZJK2qDFf4MoyHRijseD-t6h3Wvz1XcPzEMX_XNpfb9cVvTURC7r2TDKrUGBykpePRK6MH1XcQLR1k0Amv52zsfj9u3rUN3d2L-43P2fn85OKfRyR0zaUqpRWnZMsZZ2dBLQtBW6vIqeX-6wcluiyg3W2mLeErJocvKppTXe6SFNklmcJOnkIU2uP51dCuPW8xpY3BmKfH04moelGlzrZtzfOe-pwa2WUORaZSHpy1BhyIPJ_Q-WTgqrnxeXV2gsxSc5wthGkwijLHoHS6mQgBsEqYAbI3e8Am0Eml_9QrwBK2t0O3FfogJpoeRNgwpFzNQ72NM0uc6Aw1oqbg4eBCzWDWx0JdCAQS4IlqvFagU11tocYqZuEvLpnK0f-H7UmEUelUWTi23KotuMsUdCQ4z9JTQytmia37nljC11wSvGHrBuGKNdUbrJcBDnmzdA_CmV0HtibHUgi_XsarCanM_lWh7soh_HrNM0g34Cweq2KPGY58T1rLQgtFO2qkDww8SJqYKjqx-BVmC1l3gjKwRCs0MTw50GXzKn0s-J1-kNldL0NZVeSLGn-7_K8qGT5eaXQDcM-okmmd3UpUjTJLDtv12DFEJjs-j2j_svjNWxaeU3dz78jM168ZProYYugFhPkyvQOzReUhV2zgSuPkItVWtdJTb2aPUTCItO5vSjJ_4Sbw_7AunQneekuaina158bZsXiUc__gY)

## Migration: parallel run, backfill, cutover

The migration that holds up is the boring one. Start with a parallel run: Vejas gets the same normalized events as the current engine, and both send their alerts into the SIEM as different sources for two to four weeks, to find where the same input gives a different output.

Then replay 30 days of exported events, in their recorded order, into a second Vejas runtime started with `VEJAS_IDLE_CLOSE_SECS=0` (its units then judge in event time alone, whatever the replay speed), and compare the alert counts per rule with what the current engine raised. I would expect most deltas to come from time, a window measured on arrival in one engine and on the logs' timestamps in the other. The others are events the current engine lost under load, or a port that was not equivalent after all. Investigate each one.

Then cut over one rule at a time. The Vejas version becomes the one analysts act on, the old one runs in shadow for a week, and you roll back if the new one misses an incident the old one caught. When the last rule has moved, the SIEM's correlation engine carries no load, and turning it off is a budget decision.

---

If you want to see it run first, the [detect demo](https://github.com/cpoder/vejas/tree/master/e2e/detect-demo) puts two detect units on a bus: the behavioural sequence still fires when the attacker renames PsExec and the signature rule goes quiet, and its alert survives a `kill -9` between the two halves of the sequence. To start from your own rules, send three of them with one sample event from your bus to [contact@varpulis-cep.com](mailto:contact@varpulis-cep.com?subject=Three%20rules%20to%20port): they come back ported to Varpulis, with what they catch on that event shape, free. For your own traffic, the [four-week proof of concept](https://www.varpulis-cep.com/#pricing) takes three to five of your scenarios to running rules on your event stream, next to your SIEM, at a fixed price.
