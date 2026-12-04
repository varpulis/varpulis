# README.md, read on 04/12 in the worktree harness-1.
page: README.md

example: stream LateralMovement = SmbConnect as smb
says: Ten lines: the SmbConnect at 10:00:00 and the ServiceStart on its
  target at 10:01:00 give an emit whose `rule` is "lateral_movement"
  (`assert_eq!(emits[0].to_json()["rule"], "lateral_movement")`); its other
  fields follow from the `.emit()`.
events:
@0s SmbConnect { host: "ws-1", target: "srv-9" }
@60s ServiceStart { host: "srv-9", image: "psexesvc.exe" }
expect:
LateralMovement { rule: "lateral_movement", from: "ws-1", to: "srv-9", image: "psexesvc.exe" }

example: stream LateralMovement = SmbConnect as smb
says: Ten lines: "Time is the events' own: the same two payloads three
  minutes apart in `@timestamp` match nothing, however fast they arrive."
events:
@0s SmbConnect { host: "ws-1", target: "srv-9" }
@180s ServiceStart { host: "srv-9", image: "psexesvc.exe" }
expect: nothing
