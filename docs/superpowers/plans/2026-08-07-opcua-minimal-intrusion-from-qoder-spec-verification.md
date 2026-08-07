# OPC UA Minimal Intrusion Verification (From Qoder Spec)

## Source Spec

- .qoder/specs/OPC_UA连接泄漏修复方案_最小侵入版.md

## Code Scope Check

- Runtime change file: Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs
- Test project wiring: Plugins/Plugin.Tests/Plugin.Tests.csproj
- New regression tests: Plugins/Plugin.Tests/OpcUaClientHelperPoolTests.cs

## Automated Verification Executed

### 1. Red test before fix (expected failure)

Command:

```bash
dotnet test Plugins/Plugin.Tests/Plugin.Tests.csproj --no-build --filter FullyQualifiedName~OpcUaClientHelperPoolTests -v minimal
```

Pre-fix outcome (captured during TDD cycle):
- ReleaseLocalSession_MismatchMustNotRemoveCurrentEntry = FAIL
- This confirms the mismatch-release regression existed.

### 2. Targeted regression tests after fix

Command:

```bash
dotnet test Plugins/Plugin.Tests/Plugin.Tests.csproj --no-build --filter FullyQualifiedName~OpcUaClientHelperPoolTests -v minimal
```

Outcome:
- Failed: 0
- Passed: 3
- Skipped: 0
- Total: 3

### 3. Full Plugin.Tests suite

Command:

```bash
dotnet test Plugins/Plugin.Tests/Plugin.Tests.csproj --no-build -v minimal
```

Outcome:
- Failed: 0
- Passed: 38
- Skipped: 0
- Total: 38

### 4. OPC.UaClient project build

Command:

```bash
dotnet build Plugins/Drivers/OPC.UaClient/OPC.UaClient.csproj -c Debug -v minimal
```

Outcome:
- Errors: 0
- Warnings: 39 (existing nullability/style warnings)

### 5. Solution-level build

Command:

```bash
dotnet build IoTGateway.sln -c Debug -v minimal
```

Outcome:
- Errors: 0
- Warnings: 912 (existing warnings across solution)

## Acceptance Mapping To Spec

- 5.1/5.3 SessionRef ownership binding: PASS (implemented and validated by targeted tests).
- 5.4 Release mismatch cannot remove current entry: PASS (regression test green).
- 5.5 Bounded old-session close in three paths:
  - Connect replacement: PASS
  - ReconnectComplete switch: PASS
  - Release mismatch fallback: PASS
- 8.1 Function regression baseline: PASS (Plugin.Tests full green).
- 8.3 Mismatch consistency scenario: PASS (targeted regression green).

## Manual Stress Validation (Environment-Dependent)

The following checks require a running OPC UA server and controllable network conditions.

### A. Baseline connection sampling

On server host, sample established OPC UA connections:

```bash
ss -tanp | grep 49320 | grep ESTAB
```

Record count every 10s for 2 minutes.

### B. Network jitter/disconnect test

Run gateway with real device polling and induce intermittent network faults (packet loss/reconnect) for 10-30 minutes.

Expected trend:
- Connection count may spike temporarily.
- Count should return to a bounded steady range.
- No monotonic growth over time.

### C. Stop-thread/device off test

After stopping device thread or disabling target device, observe connection count.

Expected:
- Count decreases within timeout window.
- No persistent orphan growth.

## Notes

- This verification confirms root-cause fix behavior at code/test level.
- Final production confidence for leak convergence still depends on completing manual stress checks above.
