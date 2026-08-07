# OPC UA Minimal-Intrusion Session Leak Fix Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement a root-cause fix for OPC UA orphan session accumulation by changing only the session-pool lifecycle logic in `OpcUaClientHelper` while preserving existing driver and thread behavior.

**Architecture:** The fix keeps endpoint-key pooling but binds release accounting to the helper's originally bound session-entry object, not the pool's current key target. This prevents old helpers from decrementing/removing newer generations. Bounded old-session close is added at replacement/switch/fallback points to reduce long-lived orphans under network faults.

**Tech Stack:** C# (.NET 8), xUnit, Moq, reflection-based private-member tests, OPCFoundation.NetStandard.Opc.Ua.Client.

## Global Constraints

- Production runtime logic changes are limited to `Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs`.
- Do not modify behavior in `Plugins/Drivers/OPC.UaClient/DeviceUaClient.cs`.
- Do not modify behavior in `Plugins/Plugin/DeviceThread.cs`.
- Do not introduce global locks.
- Keep public APIs and externally visible driver contracts unchanged.
- Keep bounded close operations outside locks and swallow close exceptions while preserving forward progress.
- Must cover three cleanup paths from spec: Connect replacement, ReconnectComplete switch, Release mismatch fallback.

---

### Task 1: Create Regression Tests For Pool Mis-Release

**Files:**
- Modify: `Plugins/Plugin.Tests/Plugin.Tests.csproj`
- Create: `Plugins/Plugin.Tests/OpcUaClientHelperPoolTests.cs`
- Test: `Plugins/Plugin.Tests/OpcUaClientHelperPoolTests.cs`

**Interfaces:**
- Consumes: private members in `OpcUaClientHelper` via reflection:
  - nested type `SessionRef`
  - static field `s_sessionPool`
  - instance fields `m_session`, `_endpointKey`, optional `_boundSessionRef`
  - private method `ReleaseLocalSession(bool closeIfLast = false)`
- Produces: deterministic regression tests:
  - `ReleaseLocalSession_MismatchMustNotRemoveCurrentEntry`
  - `ReleaseLocalSession_MatchingEntryCanBeRemoved`
  - `ReleaseLocalSession_KeyMissingDoesNotThrow`

- [ ] **Step 1: Add test project reference to OPC.UaClient**

```xml
<ItemGroup>
  <ProjectReference Include="..\Plugin\Plugin.csproj" />
  <ProjectReference Include="..\Drivers\OPC.UaClient\OPC.UaClient.csproj" />
</ItemGroup>
```

- [ ] **Step 2: Write the failing regression test first**

```csharp
[Fact]
public void ReleaseLocalSession_MismatchMustNotRemoveCurrentEntry()
{
    var helper = CreateUninitializedHelper();
    var key = "opc.tcp://127.0.0.1:49320/server";

    var oldSession = CreateUninitializedSession();
    var newSession = CreateUninitializedSession();

    var oldEntry = CreateSessionRef(oldSession, 1);
    var newEntry = CreateSessionRef(newSession, 1);

    SetPoolSingleEntry(key, newEntry); // key currently points to NEW entry

    SetPrivateField(helper, "m_session", oldSession);
    SetPrivateField(helper, "_endpointKey", key);
    TrySetPrivateField(helper, "_boundSessionRef", oldEntry); // exists after fix, optional before fix

    InvokeReleaseLocalSession(helper, closeIfLast: true);

    var current = TryGetPoolEntry(key, out var exists);
    Assert.True(exists);
    Assert.Same(newEntry, current);
}
```

- [ ] **Step 3: Add two control tests in same file**

```csharp
[Fact]
public void ReleaseLocalSession_MatchingEntryCanBeRemoved()
{
    var helper = CreateUninitializedHelper();
    var key = "opc.tcp://127.0.0.1:49320/server";
    var s = CreateUninitializedSession();
    var e = CreateSessionRef(s, 1);

    SetPoolSingleEntry(key, e);
    SetPrivateField(helper, "m_session", s);
    SetPrivateField(helper, "_endpointKey", key);
    TrySetPrivateField(helper, "_boundSessionRef", e);

    InvokeReleaseLocalSession(helper, closeIfLast: false);

    _ = TryGetPoolEntry(key, out var exists);
    Assert.False(exists);
}

[Fact]
public void ReleaseLocalSession_KeyMissingDoesNotThrow()
{
    var helper = CreateUninitializedHelper();
    var key = "opc.tcp://127.0.0.1:49320/server";
    var s = CreateUninitializedSession();

    SetPrivateField(helper, "m_session", s);
    SetPrivateField(helper, "_endpointKey", key);

    var ex = Record.Exception(() => InvokeReleaseLocalSession(helper, closeIfLast: true));
    Assert.Null(ex);
}
```

- [ ] **Step 4: Run targeted tests to confirm failure before implementation**

Run:

```bash
dotnet test Plugins/Plugin.Tests/Plugin.Tests.csproj --filter FullyQualifiedName~OpcUaClientHelperPoolTests.ReleaseLocalSession_MismatchMustNotRemoveCurrentEntry -v normal
```

Expected: FAIL (the pool entry at `key` is removed or replaced unexpectedly by pre-fix behavior).

- [ ] **Step 5: Commit test harness and failing regression**

```bash
git add Plugins/Plugin.Tests/Plugin.Tests.csproj Plugins/Plugin.Tests/OpcUaClientHelperPoolTests.cs
git commit -m "test: add opc ua pool mismatch release regression"
```

### Task 2: Implement Single-File Root-Cause Fix In OpcUaClientHelper

**Files:**
- Modify: `Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs` (around SessionRef, Connect, Server_ReconnectComplete, ReleaseLocalSession)
- Test: `Plugins/Plugin.Tests/OpcUaClientHelperPoolTests.cs`

**Interfaces:**
- Consumes: tests from Task 1.
- Produces:
  - private field: `_boundSessionRef`
  - corrected Connect binding semantics
  - corrected ReleaseLocalSession accounting/removal semantics
  - bounded old-session close in replacement/switch/mismatch fallback paths

- [ ] **Step 1: Add helper-bound entry field and bounded close utility**

```csharp
private SessionRef _boundSessionRef;

private static void TryCloseSessionBounded(Session session, int timeoutMs)
{
    if (session == null) return;
    try { session.Close(timeoutMs); } catch { }
}
```

- [ ] **Step 2: Update Connect to bind to entry object (not mutable reused old entry)**

```csharp
Session oldSession = null;
var newEntry = new SessionRef { Session = m_session, RefCount = 1 };

var entry = s_sessionPool.AddOrUpdate(
    key,
    _ => newEntry,
    (_, old) =>
    {
        if (!object.ReferenceEquals(old.Session, m_session)) oldSession = old.Session;
        return newEntry; // replace entry object, do not mutate old in-place
    });

_boundSessionRef = entry;
if (oldSession != null && !object.ReferenceEquals(oldSession, m_session))
    TryCloseSessionBounded(oldSession, 1000);
```

- [ ] **Step 3: Update ReleaseLocalSession to decrement bound entry only**

```csharp
var boundRef = _boundSessionRef;
var localSession = m_session;
var localKey = _endpointKey;

_boundSessionRef = null;
m_session = null;
_endpointKey = null;

if (boundRef == null) return;

int left = Interlocked.Decrement(ref boundRef.RefCount);
if (left <= 0)
{
    if (closeIfLast) TryCloseSessionBounded(localSession, 10000);

    if (!string.IsNullOrEmpty(localKey) &&
        s_sessionPool.TryGetValue(localKey, out var current) &&
        object.ReferenceEquals(current, boundRef))
    {
        s_sessionPool.TryRemove(localKey, out _);
    }
    else
    {
        // mismatch fallback: local session may be stale generation
        TryCloseSessionBounded(localSession, 3000);
    }
}
```

- [ ] **Step 4: Add bounded old-session close in Server_ReconnectComplete**

```csharp
var oldSession = m_session;
m_session = (Session)m_reConnectHandler.Session;
...
if (oldSession != null && !object.ReferenceEquals(oldSession, m_session))
    TryCloseSessionBounded(oldSession, 3000);
```

- [ ] **Step 5: Run targeted regression tests**

Run:

```bash
dotnet test Plugins/Plugin.Tests/Plugin.Tests.csproj --filter FullyQualifiedName~OpcUaClientHelperPoolTests -v normal
```

Expected: PASS for all new tests.

- [ ] **Step 6: Build driver project to verify no compile regressions**

Run:

```bash
dotnet build Plugins/Drivers/OPC.UaClient/OPC.UaClient.csproj -c Debug
```

Expected: Build succeeds.

- [ ] **Step 7: Commit production fix**

```bash
git add Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs
git commit -m "fix: bind opc ua pool release to helper-owned session entry"
```

### Task 3: Verification Sweep And Evidence Capture

**Files:**
- Modify: `Plugins/Plugin.Tests/OpcUaClientHelperPoolTests.cs` (if additional assertion hardening is needed)
- Create: `docs/superpowers/plans/2026-08-07-opcua-minimal-intrusion-verification-notes.md`
- Test: `Plugins/Plugin.Tests/OpcUaClientHelperPoolTests.cs`

**Interfaces:**
- Consumes: implementation from Task 2 and test harness from Task 1.
- Produces: verification evidence for acceptance criteria (no key-mismatch removal, bounded old-session cleanup attempts, no test regressions).

- [ ] **Step 1: Add one assertion for pool current-entry safety after mismatch release**

```csharp
Assert.True(exists);
Assert.Same(newEntry, current);
Assert.Equal(1, ReadRefCount(newEntry));
```

- [ ] **Step 2: Run full Plugin.Tests suite**

Run:

```bash
dotnet test Plugins/Plugin.Tests/Plugin.Tests.csproj -v minimal
```

Expected: PASS (existing MessageService tests + new OPC UA pool tests).

- [ ] **Step 3: Capture verification note with exact commands and outcomes**

```markdown
# OPC UA Minimal Intrusion Verification Notes

- Command: dotnet test Plugins/Plugin.Tests/Plugin.Tests.csproj --filter FullyQualifiedName~OpcUaClientHelperPoolTests -v normal
- Result: PASS
- Command: dotnet build Plugins/Drivers/OPC.UaClient/OPC.UaClient.csproj -c Debug
- Result: PASS
- Observation: mismatch release no longer removes current pool entry
```

- [ ] **Step 4: Commit verification artifacts**

```bash
git add Plugins/Plugin.Tests/OpcUaClientHelperPoolTests.cs docs/superpowers/plans/2026-08-07-opcua-minimal-intrusion-verification-notes.md
git commit -m "test: verify opc ua minimal-intrusion pool fix"
```

## Self-Review Checklist

- Spec coverage: Root-cause mismatch removal, bounded old-session close, and mismatch fallback close are each mapped to explicit code steps.
- Placeholder scan: No TBD/TODO placeholders remain.
- Type consistency: `SessionRef`, `_boundSessionRef`, and `ReleaseLocalSession(bool)` naming is consistent across tasks.
