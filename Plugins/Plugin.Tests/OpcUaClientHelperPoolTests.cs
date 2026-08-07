using Opc.Ua.Client;
using OpcUaHelper;
using System.Reflection;
using System.Runtime.CompilerServices;
using Xunit;

namespace Plugin.Tests;

public class OpcUaClientHelperPoolTests : IDisposable
{
    private static readonly Type HelperType = typeof(OpcUaClientHelper);
    private static readonly Type SessionRefType =
        HelperType.GetNestedType("SessionRef", BindingFlags.NonPublic)!;

    private static readonly FieldInfo PoolField =
        HelperType.GetField("s_sessionPool", BindingFlags.NonPublic | BindingFlags.Static)!;

    private static readonly FieldInfo SessionField =
        HelperType.GetField("m_session", BindingFlags.NonPublic | BindingFlags.Instance)!;

    private static readonly FieldInfo EndpointKeyField =
        HelperType.GetField("_endpointKey", BindingFlags.NonPublic | BindingFlags.Instance)!;

    private static readonly FieldInfo? BoundSessionRefField =
        HelperType.GetField("_boundSessionRef", BindingFlags.NonPublic | BindingFlags.Instance);

    private static readonly FieldInfo ReconnectHandlerField =
        HelperType.GetField("m_reConnectHandler", BindingFlags.NonPublic | BindingFlags.Instance)!;

    private static readonly MethodInfo ReleaseLocalSessionMethod =
        HelperType.GetMethod("ReleaseLocalSession", BindingFlags.NonPublic | BindingFlags.Instance)!;

    private static readonly MethodInfo ServerReconnectCompleteMethod =
        HelperType.GetMethod("Server_ReconnectComplete", BindingFlags.NonPublic | BindingFlags.Instance)!;

    public void Dispose()
    {
        ClearPool();
    }

    [Fact]
    public void ReleaseLocalSession_MismatchMustNotRemoveCurrentEntry()
    {
        ClearPool();

        var helper = CreateUninitializedHelper();
        var key = "opc.tcp://127.0.0.1:49320/server";

        var oldSession = CreateUninitializedSession();
        var newSession = CreateUninitializedSession();

        var oldEntry = CreateSessionRef(oldSession, 1);
        var newEntry = CreateSessionRef(newSession, 1);

        SetPoolSingleEntry(key, newEntry); // pool currently points to new generation

        SessionField.SetValue(helper, oldSession);
        EndpointKeyField.SetValue(helper, key);
        TrySetBoundSessionRef(helper, oldEntry);

        InvokeReleaseLocalSession(helper, closeIfLast: true);

        Assert.True(PoolContainsKey(key));
    }

    [Fact]
    public void ReleaseLocalSession_MatchingEntryCanBeRemoved()
    {
        ClearPool();

        var helper = CreateUninitializedHelper();
        var key = "opc.tcp://127.0.0.1:49320/server";

        var session = CreateUninitializedSession();
        var entry = CreateSessionRef(session, 1);

        SetPoolSingleEntry(key, entry);

        SessionField.SetValue(helper, session);
        EndpointKeyField.SetValue(helper, key);
        TrySetBoundSessionRef(helper, entry);

        InvokeReleaseLocalSession(helper, closeIfLast: false);

        Assert.False(PoolContainsKey(key));
    }

    [Fact]
    public void ReleaseLocalSession_KeyMissingDoesNotThrow()
    {
        ClearPool();

        var helper = CreateUninitializedHelper();
        var key = "opc.tcp://127.0.0.1:49320/server";
        var session = CreateUninitializedSession();

        SessionField.SetValue(helper, session);
        EndpointKeyField.SetValue(helper, key);

        var ex = Record.Exception(() => InvokeReleaseLocalSession(helper, closeIfLast: true));

        Assert.Null(ex);
    }

    [Fact]
    public void ReleaseLocalSession_BoundRefNull_MustNotTouchCurrentPoolEntry()
    {
        ClearPool();

        var helper = CreateUninitializedHelper();
        var key = "opc.tcp://127.0.0.1:49320/server";

        var localSession = CreateUninitializedSession();
        var activeSession = CreateUninitializedSession();
        var activeEntry = CreateSessionRef(activeSession, 7);

        SetPoolSingleEntry(key, activeEntry);
        SessionField.SetValue(helper, localSession);
        EndpointKeyField.SetValue(helper, key);
        // BoundSessionRefField 未设置，模拟旧状态/异常状态

        InvokeReleaseLocalSession(helper, closeIfLast: true);

        Assert.True(PoolContainsKey(key));
        Assert.Same(activeEntry, GetPoolEntryOrThrow(key));
        Assert.Equal(7, GetSessionRefCount(activeEntry));
        Assert.Same(activeSession, GetSessionRefSession(activeEntry));
    }

    [Fact]
    public void ReconnectComplete_MustNotOverwriteForeignPoolEntry()
    {
        ClearPool();

        var helper = CreateUninitializedHelper();
        var key = "opc.tcp://127.0.0.1:49320/server";

        var oldSession = CreateUninitializedSession();
        var foreignActiveSession = CreateUninitializedSession();
        var reconnectSession = CreateUninitializedSession();

        var oldEntry = CreateSessionRef(oldSession, 1);
        var foreignActiveEntry = CreateSessionRef(foreignActiveSession, 3);

        SetPoolSingleEntry(key, foreignActiveEntry);

        SessionField.SetValue(helper, oldSession);
        EndpointKeyField.SetValue(helper, key);
        TrySetBoundSessionRef(helper, oldEntry);

        var handler = CreateReconnectHandlerWithSession(reconnectSession);
        ReconnectHandlerField.SetValue(helper, handler);

        ServerReconnectCompleteMethod.Invoke(helper, new object?[] { handler, EventArgs.Empty });

        Assert.True(PoolContainsKey(key));
        Assert.Same(foreignActiveEntry, GetPoolEntryOrThrow(key));
        Assert.Same(foreignActiveSession, GetSessionRefSession(foreignActiveEntry));
        Assert.Same(oldEntry, BoundSessionRefField?.GetValue(helper));
    }

    private static void InvokeReleaseLocalSession(OpcUaClientHelper helper, bool closeIfLast)
    {
        ReleaseLocalSessionMethod.Invoke(helper, new object?[] { closeIfLast });
    }

    private static OpcUaClientHelper CreateUninitializedHelper()
    {
        return (OpcUaClientHelper)RuntimeHelpers.GetUninitializedObject(typeof(OpcUaClientHelper));
    }

    private static Session CreateUninitializedSession()
    {
        return (Session)RuntimeHelpers.GetUninitializedObject(typeof(Session));
    }

    private static object CreateSessionRef(Session session, int refCount)
    {
        var entry = RuntimeHelpers.GetUninitializedObject(SessionRefType);
        SessionRefType.GetField("Session", BindingFlags.Public | BindingFlags.Instance)!.SetValue(entry, session);
        SessionRefType.GetField("RefCount", BindingFlags.Public | BindingFlags.Instance)!.SetValue(entry, refCount);
        return entry;
    }

    private static void SetPoolSingleEntry(string key, object entry)
    {
        ClearPool();
        var pool = GetPool();
        var tryAdd = pool.GetType().GetMethod("TryAdd")!;
        var added = (bool)tryAdd.Invoke(pool, new object?[] { key, entry })!;
        Assert.True(added);
    }

    private static object? TryGetPoolEntry(string key, out bool exists)
    {
        var pool = GetPool();
        var tryGet = pool.GetType().GetMethod("TryGetValue")!;
        var args = new object?[] { key, null };
        exists = (bool)tryGet.Invoke(pool, args)!;
        return args[1];
    }

    private static bool PoolContainsKey(string key)
    {
        var pool = GetPool();
        var contains = pool.GetType().GetMethod("ContainsKey")!;
        return (bool)contains.Invoke(pool, new object?[] { key })!;
    }

    private static object GetPoolEntryOrThrow(string key)
    {
        var entry = TryGetPoolEntry(key, out var exists);
        Assert.True(exists);
        return entry!;
    }

    private static int GetSessionRefCount(object entry)
    {
        return (int)SessionRefType.GetField("RefCount", BindingFlags.Public | BindingFlags.Instance)!.GetValue(entry)!;
    }

    private static Session GetSessionRefSession(object entry)
    {
        return (Session)SessionRefType.GetField("Session", BindingFlags.Public | BindingFlags.Instance)!.GetValue(entry)!;
    }

    private static SessionReconnectHandler CreateReconnectHandlerWithSession(Session session)
    {
        var handler = new SessionReconnectHandler(false);
        var sessionField = typeof(SessionReconnectHandler).GetField("m_session", BindingFlags.NonPublic | BindingFlags.Instance)!;
        sessionField.SetValue(handler, session);
        return handler;
    }

    private static object GetPool()
    {
        return PoolField.GetValue(null)!;
    }

    private static void ClearPool()
    {
        var pool = GetPool();
        var clear = pool.GetType().GetMethod("Clear")!;
        clear.Invoke(pool, null);
    }

    private static void TrySetBoundSessionRef(OpcUaClientHelper helper, object entry)
    {
        BoundSessionRefField?.SetValue(helper, entry);
    }
}
