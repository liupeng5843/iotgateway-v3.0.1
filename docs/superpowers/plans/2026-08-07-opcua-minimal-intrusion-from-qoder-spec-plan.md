# OPC UA Minimal Intrusion Fix Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement the OPC UA session leak root-cause fix exactly following `.qoder/specs/OPC_UA连接泄漏修复方案_最小侵入版.md`, keeping production runtime code changes limited to `OpcUaClientHelper`.

**Architecture:** Keep endpoint-key pooling unchanged externally, but bind release accounting to the helper-owned `SessionRef` object to prevent old helpers from decrementing/removing new-generation entries. Add bounded old-session close handling at Connect replacement, ReconnectComplete switch, and Release mismatch fallback paths, all outside locks.

**Tech Stack:** C# (.NET 8), OPCFoundation.NetStandard.Opc.Ua.Client, xUnit, Moq, reflection-based unit tests.

## Global Constraints

- Source of truth spec: `.qoder/specs/OPC_UA连接泄漏修复方案_最小侵入版.md`.
- Production runtime logic changes MUST be in `Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs` only.
- Do NOT modify runtime behavior in `Plugins/Drivers/OPC.UaClient/DeviceUaClient.cs`.
- Do NOT modify runtime behavior in `Plugins/Plugin/DeviceThread.cs`.
- Do NOT introduce global locks.
- Do NOT change public APIs of `OpcUaClientHelper`.
- Must implement all required items from spec section 5.5 (bounded old-session close on 3 paths).
- Keep all close operations bounded and executed outside lock scope.

---

### Task 1: Add Regression Tests For SessionRef Mismatch Release

**Files:**
- Modify: `Plugins/Plugin.Tests/Plugin.Tests.csproj`
- Create: `Plugins/Plugin.Tests/OpcUaClientHelperPoolTests.cs`
- Test: `Plugins/Plugin.Tests/OpcUaClientHelperPoolTests.cs`

**Interfaces:**
- Consumes:
  - private nested type `SessionRef` in `OpcUaClientHelper`
  - private static pool `s_sessionPool`
  - private fields `m_session`, `_endpointKey`, `_boundSessionRef` (new field after fix)
  - private method `ReleaseLocalSession(bool closeIfLast = false)`
- Produces:
  - failing regression proving old helper release must not remove current pool entry
  - control tests for matching-entry remove and key-missing safety

- [ ] **Step 1: Add test dependency to OPC.UaClient project**

```xml
<ItemGroup>
  <ProjectReference Include="..\Plugin\Plugin.csproj" />
  <ProjectReference Include="..\Drivers\OPC.UaClient\OPC.UaClient.csproj" />
</ItemGroup>
```

- [ ] **Step 2: Create failing test for root-cause path A (spec 3.2)**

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

    SetPoolSingleEntry(key, newEntry); // current generation in pool

    SetPrivateField(helper, "m_session", oldSession);
    SetPrivateField(helper, "_endpointKey", key);
    TrySetPrivateField(helper, "_boundSessionRef", oldEntry);

    InvokeReleaseLocalSession(helper, closeIfLast: true);

    var current = TryGetPoolEntry(key, out var exists);
    Assert.True(exists);
    Assert.Same(newEntry, current);
}
```

- [ ] **Step 3: Add control tests for normal removal and key-missing fallback**

```csharp
[Fact]
public void ReleaseLocalSession_MatchingEntryCanBeRemoved() { /* ... */ }

[Fact]
public void ReleaseLocalSession_KeyMissingDoesNotThrow() { /* ... */ }
```

- [ ] **Step 4: Run only new tests and confirm at least one fails pre-fix**

Run:

```bash
dotnet test Plugins/Plugin.Tests/Plugin.Tests.csproj --filter FullyQualifiedName~OpcUaClientHelperPoolTests -v normal
```

Expected: root-cause regression test fails before implementation.

- [ ] **Step 5: Commit failing tests**

```bash
git add Plugins/Plugin.Tests/Plugin.Tests.csproj Plugins/Plugin.Tests/OpcUaClientHelperPoolTests.cs
git commit -m "test: add opc ua session pool mismatch regression"
```

### Task 2: Implement Minimal-Intrusion Runtime Fix In OpcUaClientHelper

**Files:**
- Modify: `Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs`
- Test: `Plugins/Plugin.Tests/OpcUaClientHelperPoolTests.cs`

**Interfaces:**
- Consumes:
  - existing `SessionRef`, `s_sessionPool`, `Connect`, `Server_ReconnectComplete`, `ReleaseLocalSession`
- Produces:
  - private field `_boundSessionRef`
  - Connect bind logic using fresh `SessionRef` object replacement
  - Release logic decrementing helper-owned entry only
  - bounded old-session close in required 3 paths (spec 5.5)

- [ ] **Step 1: Add helper-owned binding field and bounded close helper**

```csharp
private SessionRef _boundSessionRef;

private static void TryCloseSessionBounded(Session session, int timeoutMs)
{
    if (session == null) return;
    try { session.Close(timeoutMs); } catch { }
}
```

- [ ] **Step 2: Update Connect to avoid in-place old entry mutation**

```csharp
var newEntry = new SessionRef { Session = m_session, RefCount = 1 };
Session oldSession = null;

var entry = s_sessionPool.AddOrUpdate(
    key,
    _ => newEntry,
    (_, old) =>
    {
        if (!object.ReferenceEquals(old.Session, m_session)) oldSession = old.Session;
        return newEntry;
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

var left = Interlocked.Decrement(ref boundRef.RefCount);
if (left <= 0)
{
    if (closeIfLast) TryCloseSessionBounded(localSession, 10000);

    if (!string.IsNullOrEmpty(localKey)
        && s_sessionPool.TryGetValue(localKey, out var current)
        && object.ReferenceEquals(current, boundRef))
    {
        s_sessionPool.TryRemove(localKey, out _);
    }
    else
    {
        // spec 5.5 path 3 fallback
        TryCloseSessionBounded(localSession, 3000);
    }
}
```

- [ ] **Step 4: Implement bounded old-session close in ReconnectComplete**

```csharp
var oldSession = m_session;
m_session = (Session)m_reConnectHandler.Session;
...
if (oldSession != null && !object.ReferenceEquals(oldSession, m_session))
    TryCloseSessionBounded(oldSession, 3000);
```

- [ ] **Step 5: Run targeted tests to verify fix**

Run:

```bash
dotnet test Plugins/Plugin.Tests/Plugin.Tests.csproj --filter FullyQualifiedName~OpcUaClientHelperPoolTests -v normal
```

Expected: all new tests pass.

- [ ] **Step 6: Build OPC.UaClient project**

Run:

```bash
dotnet build Plugins/Drivers/OPC.UaClient/OPC.UaClient.csproj -c Debug
```

Expected: build succeeds with no new compile errors.

- [ ] **Step 7: Commit runtime fix**

```bash
git add Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs
git commit -m "fix: prevent opc ua pool cross-generation mis-release"
```

### Task 3: Full Verification Against Minimal Spec Acceptance Criteria

**Files:**
- Modify: `Plugins/Plugin.Tests/OpcUaClientHelperPoolTests.cs` (assertion hardening if needed)
- Create: `docs/superpowers/plans/2026-08-07-opcua-minimal-intrusion-from-qoder-spec-verification.md`
- Test: `Plugins/Plugin.Tests/OpcUaClientHelperPoolTests.cs`

**Interfaces:**
- Consumes: fixed runtime logic from Task 2 and regression tests from Task 1.
- Produces: acceptance evidence mapped to spec sections 8.1, 8.2, 8.3.

- [ ] **Step 1: Add explicit assertion that mismatch release preserves current entry identity**

```csharp
Assert.True(exists);
Assert.Same(newEntry, current);
Assert.Equal(1, ReadRefCount(newEntry));
```

- [ ] **Step 2: Run full Plugin.Tests suite for regression safety**

Run:

```bash
dotnet test Plugins/Plugin.Tests/Plugin.Tests.csproj -v minimal
```

Expected: PASS for existing tests and new pool tests.

- [ ] **Step 3: Run solution-level build to ensure integration safety**

Run:

```bash
dotnet build IoTGateway.sln -c Debug
```

Expected: build succeeds.

- [ ] **Step 4: Write verification note with command outputs summary**

```markdown
# OPC UA Minimal Intrusion Verification (From Qoder Spec)

- Source spec: .qoder/specs/OPC_UA连接泄漏修复方案_最小侵入版.md
- Test command: dotnet test Plugins/Plugin.Tests/Plugin.Tests.csproj --filter FullyQualifiedName~OpcUaClientHelperPoolTests -v normal
- Result: PASS
- Test command: dotnet test Plugins/Plugin.Tests/Plugin.Tests.csproj -v minimal
- Result: PASS
- Build command: dotnet build Plugins/Drivers/OPC.UaClient/OPC.UaClient.csproj -c Debug
- Result: PASS
- Build command: dotnet build IoTGateway.sln -c Debug
- Result: PASS
- Acceptance mapping:
  - 8.3 mismatch scenario protected: PASS
  - 5.5 three bounded-close paths present: PASS
```

- [ ] **Step 5: Commit verification artifacts**

```bash
git add Plugins/Plugin.Tests/OpcUaClientHelperPoolTests.cs docs/superpowers/plans/2026-08-07-opcua-minimal-intrusion-from-qoder-spec-verification.md
git commit -m "test: verify minimal-intrusion opc ua leak fix against qoder spec"
```

## Self-Review

- Spec coverage: Every required item from qoder spec sections 5.1-5.5 and acceptance sections 8.1-8.3 is mapped to implementation/test steps.
- Placeholder scan: No TBD/TODO placeholders.
- Type consistency: `SessionRef`, `_boundSessionRef`, `ReleaseLocalSession(bool)` are used consistently across tasks.
