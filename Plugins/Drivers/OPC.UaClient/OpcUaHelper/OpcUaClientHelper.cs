// 禁用本文件的可空引用检查，兼容历史代码并降低告警噪音
#nullable disable
using Opc.Ua;
using Opc.Ua.Client;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;

namespace OpcUaHelper
{
    /// <summary>
    /// 一个二次封装了的OPC UA库，支持从opc ua服务器读写节点数据，批量读写，订阅，批量订阅，历史数据读取，方法调用操作。
    /// </summary>
    public class OpcUaClientHelper
    {
        // 每个 serverUrl 维护一个全局 Session 单例及引用计数，确保同一 URI 只创建一个会话
        private sealed class SessionRef
        {
            public Session Session;
            public int RefCount;
        }

        private static readonly ConcurrentDictionary<string, SessionRef> s_sessionPool = new();

        // 当前实例绑定的会话键值（标准化后的 URL）
        private string _endpointKey;
        // 当前实例绑定的会话池条目引用，用于确保释放时只影响本实例持有的条目
        private SessionRef _boundSessionRef;

        #region Constructors

        /// <summary>
        /// 默认的构造函数，实例化一个新的OPC UA类
        /// </summary>
        public OpcUaClientHelper( )
        {
            dic_subscriptions = new Dictionary<string, Subscription>( );

            var certificateValidator = new CertificateValidator( );
            certificateValidator.CertificateValidation += ( sender, eventArgs ) =>
            {
                if (ServiceResult.IsGood( eventArgs.Error ))
                    eventArgs.Accept = true;
                else if (eventArgs.Error.StatusCode.Code == StatusCodes.BadCertificateUntrusted)
                    eventArgs.Accept = true;
                else
                    throw new Exception( string.Format( "Failed to validate certificate with error code {0}: {1}", eventArgs.Error.Code, eventArgs.Error.AdditionalInfo ) );
            };

            SecurityConfiguration securityConfigurationcv = new SecurityConfiguration
            {
                AutoAcceptUntrustedCertificates = true,
                RejectSHA1SignedCertificates = false,
                MinimumCertificateKeySize = 1024,
            };
            certificateValidator.Update( securityConfigurationcv );

            // Build the application configuration
            var configuration = new ApplicationConfiguration
            {
                ApplicationName = OpcUaName,
                ApplicationType = ApplicationType.Client,
                CertificateValidator = certificateValidator,
                ApplicationUri = "urn:MyClient", //Kepp this syntax
                ProductUri = "OpcUaClient",

                ServerConfiguration = new ServerConfiguration
                {
                    MaxSubscriptionCount = 100000,
                    MaxMessageQueueSize = 1000000,
                    MaxNotificationQueueSize = 1000000,
                    MaxPublishRequestCount = 10000000,
                },

                SecurityConfiguration = new SecurityConfiguration
                {
                    AutoAcceptUntrustedCertificates = true,
                    RejectSHA1SignedCertificates = false,
                    MinimumCertificateKeySize = 1024,
                    SuppressNonceValidationErrors = true,

                    ApplicationCertificate = new CertificateIdentifier
                    {
                        StoreType = CertificateStoreType.X509Store,
                        StorePath = "CurrentUser\\My",
                        SubjectName = OpcUaName,
                    },
                    TrustedIssuerCertificates = new CertificateTrustList
                    {
                        StoreType = CertificateStoreType.X509Store,
                        StorePath = "CurrentUser\\Root",
                    },
                    TrustedPeerCertificates = new CertificateTrustList
                    {
                        StoreType = CertificateStoreType.X509Store,
                        StorePath = "CurrentUser\\Root",
                    }
                },

                TransportQuotas = new TransportQuotas
                {
                    OperationTimeout = 6000000,
                    MaxStringLength = int.MaxValue,
                    MaxByteStringLength = int.MaxValue,
                    MaxArrayLength = 65535,
                    MaxMessageSize = 419430400,
                    MaxBufferSize = 65535,
                    ChannelLifetime = -1,
                    SecurityTokenLifetime = -1
                },
                ClientConfiguration = new ClientConfiguration
                {
                    DefaultSessionTimeout = 120000,  // 120s：兜底机制，确保孤儿会话在服务器端自动过期
                    MinSubscriptionLifetime = -1,
                },
                DisableHiResClock = true
            };

            configuration.Validate( ApplicationType.Client );
            m_configuration = configuration;
        }

        #endregion Constructors

        #region Connect And Disconnect

        /// <summary>
        /// connect to server
        /// </summary>
        /// <param name="serverUrl">remote url</param>
        public async Task ConnectServer( string serverUrl )
        {
            m_session = await Connect( serverUrl );
        }

        /// <summary>
        /// Creates a new session.
        /// </summary>
        /// <returns>The new session object.</returns>
        private async Task<Session> Connect( string serverUrl )
        {
            // 规范化 URL 作为池的键，避免大小写/尾部斜杠差异
            var key = NormalizeEndpointKey(serverUrl);

            // 如果当前实例已绑定其他会话，先释放其引用（不强制关闭全局会话）
            ReleaseLocalSession();

            if (m_configuration == null)
            {
                throw new ArgumentNullException( "_configuration" );
            }

            // 优先复用已存在且健康的会话
            if (s_sessionPool.TryGetValue(key, out var existing))
            {
                var sess = existing.Session;
                if (sess != null && sess.Connected)
                {
                    Interlocked.Increment(ref existing.RefCount);
                    m_session = sess;
                    _endpointKey = key;
                    _boundSessionRef = existing;
                    _isSessionOwner = false; // 复用他人创建的 Session，不负责重连
                    m_session.KeepAlive += new KeepAliveEventHandler( Session_KeepAlive );
                    m_IsConnected = true;
                    DoConnectComplete( null );
                    return m_session;
                }
            }

            // select the best endpoint.
            EndpointDescription endpointDescription = CoreClientUtils.SelectEndpoint( serverUrl, UseSecurity );
            EndpointConfiguration endpointConfiguration = EndpointConfiguration.Create( m_configuration );

            ConfiguredEndpoint endpoint = new ConfiguredEndpoint( null, endpointDescription, endpointConfiguration );

            m_session = await Session.Create(
                m_configuration,
                endpoint,
                false,
                false,
                (string.IsNullOrEmpty( OpcUaName )) ? m_configuration.ApplicationName : OpcUaName,
                60000,
                UserIdentity,
                new string[] { } );

            // set up keep alive callback.
            m_session.KeepAlive += new KeepAliveEventHandler( Session_KeepAlive );
            _isSessionOwner = true; // 当前实例创建了此 Session，负责重连

            // 将新会话放入池并设置状态；替换时返回新条目对象，避免旧条目被原地复用导致计数串代
            Session oldSession = null;
            var newEntry = new SessionRef { Session = m_session, RefCount = 1 };
            var entry = s_sessionPool.AddOrUpdate(
                key,
                k => newEntry,
                (k, old) =>
                {
                    // factory 可能被并发调用多次，仅捕获引用，不做 I/O
                    if (!object.ReferenceEquals(old.Session, m_session))
                        oldSession = old.Session;
                    return newEntry;
                });

            _boundSessionRef = entry;

            // AddOrUpdate 完成后，在 factory 外关闭旧 Session，避免 I/O 在 factory 内执行
            // 仍然需要二次检查：若并发导致 oldSession 已被别的线程替换，Close 幂等，多次调用安全
            if (oldSession != null && !object.ReferenceEquals(oldSession, m_session))
                TryCloseSessionBounded(oldSession, 1000);

            _endpointKey = key;
            m_IsConnected = true;

            // raise an event.
            DoConnectComplete( null );

            // return the new session.
            return m_session;
        }

        /// <summary>
        /// Disconnects from the server.
        /// </summary>
        public void Disconnect( )
        {
            UpdateStatus( false, DateTime.UtcNow, "Disconnected" );

            // stop any reconnect operation.
            if (m_reConnectHandler != null)
            {
                m_reConnectHandler.Dispose( );
                m_reConnectHandler = null;
            }

            // 释放当前实例对会话的引用；仅当最后一个引用释放时才真正关闭 Session
            ReleaseLocalSession(closeIfLast: true);

            // update the client status
            m_IsConnected = false;

            // raise an event.
            DoConnectComplete( null );
        }

        #endregion Connect And Disconnect

        #region Event Handlers

        /// <summary>
        /// Report the client status
        /// </summary>
        /// <param name="error">Whether the status represents an error.</param>
        /// <param name="time">The time associated with the status.</param>
        /// <param name="status">The status message.</param>
        /// <param name="args">Arguments used to format the status message.</param>
        private void UpdateStatus( bool error, DateTime time, string status, params object[] args )
        {
            m_OpcStatusChange?.Invoke( this, new OpcUaStatusEventArgs( )
            {
                Error = error,
                Time = time.ToLocalTime( ),
                Text = String.Format( status, args ),
            } );
        }

        /// <summary>
        /// Handles a keep alive event from a session.
        /// </summary>
        private void Session_KeepAlive( Session session, KeepAliveEventArgs e )
        {
            try
            {
                // check for events from discarded sessions.
                if (!Object.ReferenceEquals( session, m_session ))
                {
                    return;
                }

                // start reconnect sequence on communication error.
                if (ServiceResult.IsBad( e.Status ))
                {
                    if (m_reconnectPeriod <= 0)
                    {
                        UpdateStatus( true, e.CurrentTime, "Communication Error ({0})", e.Status );
                        return;
                    }

                    // 只有 Session 创建者负责重连；复用者依赖 DeviceThread 轮询的 Connect() 重建
                    if (!_isSessionOwner)
                        return;

                    UpdateStatus( true, e.CurrentTime, "Reconnecting in {0}s", m_reconnectPeriod );

                    if (m_reConnectHandler == null)
                    {
                        m_ReconnectStarting?.Invoke( this, e );

                        m_reConnectHandler = new SessionReconnectHandler( );
                        m_reConnectHandler.BeginReconnect( m_session, m_reconnectPeriod * 1000, Server_ReconnectComplete );
                    }

                    return;
                }

                // update status.
                UpdateStatus( false, e.CurrentTime, "Connected [{0}]", session.Endpoint.EndpointUrl );

                // raise any additional notifications.
                m_KeepAliveComplete?.Invoke( this, e );
            }
            catch (Exception ex)
            {
                throw ex;
            }
        }

        /// <summary>
        /// Handles a reconnect event complete from the reconnect handler.
        /// </summary>
        private void Server_ReconnectComplete( object sender, EventArgs e )
        {
            try
            {
                // ignore callbacks from discarded objects.
                if (!Object.ReferenceEquals( sender, m_reConnectHandler ))
                {
                    return;
                }

                var oldSession = m_session;
                m_session = (Session)m_reConnectHandler.Session;
                m_reConnectHandler.Dispose( );
                m_reConnectHandler = null;

                // 仅当池条目仍属于当前 helper 持有的绑定条目时才允许更新，避免跨代覆盖
                if (!string.IsNullOrEmpty(_endpointKey) &&
                    s_sessionPool.TryGetValue(_endpointKey, out var entry) &&
                    object.ReferenceEquals(entry, _boundSessionRef))
                {
                    entry.Session = m_session;
                }

                if (oldSession != null && !object.ReferenceEquals(oldSession, m_session))
                    TryCloseSessionBounded(oldSession, 3000);

                // raise any additional notifications.
                m_ReconnectComplete?.Invoke( this, e );
            }
            catch (Exception ex)
            {
                throw ex;
            }
        }

        #endregion Event Handlers

        #region LogOut Setting

        /// <summary>
        /// 设置OPC客户端的日志输出
        /// </summary>
        /// <param name="filePath">完整的文件路径</param>
        /// <param name="deleteExisting">是否删除原文件</param>
        public void SetLogPathName( string filePath, bool deleteExisting )
        {
            Utils.SetTraceLog( filePath, deleteExisting );
            Utils.SetTraceMask( 515 );
        }

        #endregion LogOut Setting

        #region Public Members

        /// <summary>
        /// a name of application name show on server
        /// </summary>
        public string OpcUaName { get; set; } = "Opc Ua Helper";

        /// <summary>
        /// Whether to use security when connecting.
        /// </summary>
        public bool UseSecurity
        {
            get { return m_useSecurity; }
            set { m_useSecurity = value; }
        }

        /// <summary>
        /// The user identity to use when creating the session.
        /// </summary>
        public IUserIdentity UserIdentity { get; set; }

        /// <summary>
        /// The currently active session.
        /// </summary>
        public Session Session
        {
            get { return m_session; }
        }

        /// <summary>
        /// Indicate the connect status
        /// </summary>
        public bool Connected
        {
            get { return m_IsConnected; }
        }

        /// <summary>
        /// The number of seconds between reconnect attempts (0 means reconnect is disabled).
        /// </summary>
        public int ReconnectPeriod
        {
            get { return m_reconnectPeriod; }
            set { m_reconnectPeriod = value; }
        }

        /// <summary>
        /// Raised when a good keep alive from the server arrives.
        /// </summary>
        public event EventHandler KeepAliveComplete
        {
            add { m_KeepAliveComplete += value; }
            remove { m_KeepAliveComplete -= value; }
        }

        /// <summary>
        /// Raised when a reconnect operation starts.
        /// </summary>
        public event EventHandler ReconnectStarting
        {
            add { m_ReconnectStarting += value; }
            remove { m_ReconnectStarting -= value; }
        }

        /// <summary>
        /// Raised when a reconnect operation completes.
        /// </summary>
        public event EventHandler ReconnectComplete
        {
            add { m_ReconnectComplete += value; }
            remove { m_ReconnectComplete -= value; }
        }

        /// <summary>
        /// Raised after successfully connecting to or disconnecing from a server.
        /// </summary>
        public event EventHandler ConnectComplete
        {
            add { m_ConnectComplete += value; }
            remove { m_ConnectComplete -= value; }
        }

        /// <summary>
        /// Raised after the client status change
        /// </summary>
        public event EventHandler<OpcUaStatusEventArgs> OpcStatusChange
        {
            add { m_OpcStatusChange += value; }
            remove { m_OpcStatusChange -= value; }
        }

        /// <summary>
        /// 配置信息
        /// </summary>
        public ApplicationConfiguration AppConfig => m_configuration;

        #endregion Public Members

        #region Node Write/Read Support

        /// <summary>
        /// Read a value node from server
        /// </summary>
        /// <param name="nodeId">node id</param>
        /// <returns>DataValue</returns>
        public DataValue ReadNode( NodeId nodeId )
        {
            ReadValueIdCollection nodesToRead = new ReadValueIdCollection
            {
                new ReadValueId( )
                {
                    NodeId = nodeId,
                    AttributeId = Attributes.Value
                }
            };

            // read the current value
            m_session.Read(
                null,
                0,
                TimestampsToReturn.Neither,
                nodesToRead,
                out DataValueCollection results,
                out DiagnosticInfoCollection diagnosticInfos );

            ClientBase.ValidateResponse( results, nodesToRead );
            ClientBase.ValidateDiagnosticInfos( diagnosticInfos, nodesToRead );

            return results[0];
        }

        /// <summary>
        /// Read a value node from server
        /// </summary>
        /// <typeparam name="T">type of value</typeparam>
        /// <param name="tag">node id</param>
        /// <returns>实际值</returns>
        public T ReadNode<T>( string tag )
        {
            DataValue dataValue = ReadNode( new NodeId( tag ) );
            return (T)dataValue.Value;
        }

        /// <summary>
        /// Read a tag asynchronously
        /// </summary>
        /// <typeparam name="T">The type of tag to read</typeparam>
        /// <param name="tag">tag值</param>
        /// <returns>The value retrieved from the OPC</returns>
        public Task<T> ReadNodeAsync<T>( string tag )
        {
            ReadValueIdCollection nodesToRead = new ReadValueIdCollection
            {
                new ReadValueId()
                {
                    NodeId = new NodeId(tag),
                    AttributeId = Attributes.Value
                }
            };

            // Wrap the ReadAsync logic in a TaskCompletionSource, so we can use C# async/await syntax to call it:
            var taskCompletionSource = new TaskCompletionSource<T>( );
            m_session.BeginRead(
                requestHeader: null,
                maxAge: 0,
                timestampsToReturn: TimestampsToReturn.Neither,
                nodesToRead: nodesToRead,
                callback: ar =>
                {
                    DataValueCollection results;
                    DiagnosticInfoCollection diag;
                    var response = m_session.EndRead(
                      result: ar,
                      results: out results,
                      diagnosticInfos: out diag );

                    try
                    {
                        CheckReturnValue( response.ServiceResult );
                        CheckReturnValue( results[0].StatusCode );
                        var val = results[0];
                        taskCompletionSource.TrySetResult( (T)val.Value );
                    }
                    catch (Exception ex)
                    {
                        taskCompletionSource.TrySetException( ex );
                    }
                },
                asyncState: null );

            return taskCompletionSource.Task;
        }

        /// <summary>
        /// read several value nodes from server
        /// </summary>
        /// <param name="nodeIds">all NodeIds</param>
        /// <returns>all values</returns>
        public List<DataValue> ReadNodes( NodeId[] nodeIds )
        {
            ReadValueIdCollection nodesToRead = new ReadValueIdCollection( );
            for (int i = 0; i < nodeIds.Length; i++)
            {
                nodesToRead.Add( new ReadValueId( )
                {
                    NodeId = nodeIds[i],
                    AttributeId = Attributes.Value
                } );
            }

            // 读取当前的值
            m_session.Read(
                null,
                0,
                TimestampsToReturn.Neither,
                nodesToRead,
                out DataValueCollection results,
                out DiagnosticInfoCollection diagnosticInfos );

            ClientBase.ValidateResponse( results, nodesToRead );
            ClientBase.ValidateDiagnosticInfos( diagnosticInfos, nodesToRead );

            return results.ToList( );
        }

        /// <summary>
        /// read several value nodes from server
        /// </summary>
        /// <param name="nodeIds">all NodeIds</param>
        /// <returns>all values</returns>
        public Task<List<DataValue>> ReadNodesAsync( NodeId[] nodeIds )
        {
            ReadValueIdCollection nodesToRead = new ReadValueIdCollection( );
            for (int i = 0; i < nodeIds.Length; i++)
            {
                nodesToRead.Add( new ReadValueId( )
                {
                    NodeId = nodeIds[i],
                    AttributeId = Attributes.Value
                } );
            }

            var taskCompletionSource = new TaskCompletionSource<List<DataValue>>( );
            // 读取当前的值
            m_session.BeginRead(
                null,
                0,
                TimestampsToReturn.Neither,
                nodesToRead,
                callback: ar =>
                {
                    DataValueCollection results;
                    DiagnosticInfoCollection diag;
                    var response = m_session.EndRead(
                      result: ar,
                      results: out results,
                      diagnosticInfos: out diag );

                    try
                    {
                        CheckReturnValue( response.ServiceResult );
                        taskCompletionSource.TrySetResult( results.ToList( ) );
                    }
                    catch (Exception ex)
                    {
                        taskCompletionSource.TrySetException( ex );
                    }
                },
                asyncState: null );

            return taskCompletionSource.Task;
        }

        /// <summary>
        /// read several value nodes from server
        /// </summary>
        /// <param name="tags">所以的节点数组信息</param>
        /// <returns>all values</returns>
        public List<T> ReadNodes<T>( string[] tags )
        {
            List<T> result = new List<T>( );
            ReadValueIdCollection nodesToRead = new ReadValueIdCollection( );
            for (int i = 0; i < tags.Length; i++)
            {
                nodesToRead.Add( new ReadValueId( )
                {
                    NodeId = new NodeId( tags[i] ),
                    AttributeId = Attributes.Value
                } );
            }

            // 读取当前的值
            m_session.Read(
                null,
                0,
                TimestampsToReturn.Neither,
                nodesToRead,
                out DataValueCollection results,
                out DiagnosticInfoCollection diagnosticInfos );

            ClientBase.ValidateResponse( results, nodesToRead );
            ClientBase.ValidateDiagnosticInfos( diagnosticInfos, nodesToRead );

            foreach (var item in results)
            {
                result.Add( (T)item.Value );
            }
            return result;
        }

        /// <summary>
        /// read several value nodes from server
        /// </summary>
        /// <param name="tags">all NodeIds</param>
        /// <returns>all values</returns>
        public Task<List<T>> ReadNodesAsync<T>( string[] tags )
        {
            ReadValueIdCollection nodesToRead = new ReadValueIdCollection( );
            for (int i = 0; i < tags.Length; i++)
            {
                nodesToRead.Add( new ReadValueId( )
                {
                    NodeId = new NodeId( tags[i] ),
                    AttributeId = Attributes.Value
                } );
            }

            var taskCompletionSource = new TaskCompletionSource<List<T>>( );
            // 读取当前的值
            m_session.BeginRead(
                null,
                0,
                TimestampsToReturn.Neither,
                nodesToRead,
                callback: ar =>
                {
                    DataValueCollection results;
                    DiagnosticInfoCollection diag;
                    var response = m_session.EndRead(
                      result: ar,
                      results: out results,
                      diagnosticInfos: out diag );

                    try
                    {
                        CheckReturnValue( response.ServiceResult );
                        List<T> result = new List<T>( );
                        foreach (var item in results)
                        {
                            result.Add( (T)item.Value );
                        }
                        taskCompletionSource.TrySetResult( result );
                    }
                    catch (Exception ex)
                    {
                        taskCompletionSource.TrySetException( ex );
                    }
                },
                asyncState: null );

            return taskCompletionSource.Task;
        }

        /// <summary>
        /// write a note to server(you should use try catch)
        /// </summary>
        /// <typeparam name="T">The type of tag to write on</typeparam>
        /// <param name="tag">节点名称</param>
        /// <param name="value">值</param>
        /// <returns>if success True,otherwise False</returns>
        public bool WriteNode<T>( string tag, T value )
        {
            WriteValue valueToWrite = new WriteValue( )
            {
                NodeId = new NodeId( tag ),
                AttributeId = Attributes.Value
            };
            valueToWrite.Value.Value = value;
            valueToWrite.Value.StatusCode = StatusCodes.Good;
            valueToWrite.Value.ServerTimestamp = DateTime.MinValue;
            valueToWrite.Value.SourceTimestamp = DateTime.MinValue;

            WriteValueCollection valuesToWrite = new WriteValueCollection
            {
                valueToWrite
            };

            // 写入当前的值

            m_session.Write(
                null,
                valuesToWrite,
                out StatusCodeCollection results,
                out DiagnosticInfoCollection diagnosticInfos );

            ClientBase.ValidateResponse( results, valuesToWrite );
            ClientBase.ValidateDiagnosticInfos( diagnosticInfos, valuesToWrite );

            if (StatusCode.IsBad( results[0] ))
            {
                throw new ServiceResultException( results[0] );
            }

            return !StatusCode.IsBad( results[0] );
        }

        /// <summary>
        /// Write a value on the specified opc tag asynchronously
        /// </summary>
        /// <typeparam name="T">The type of tag to write on</typeparam>
        /// <param name="tag">The fully-qualified identifier of the tag. You can specify a subfolder by using a comma delimited name. E.g: the tag `foo.bar` writes on the tag `bar` on the folder `foo`</param>
        /// <param name="value">The value for the item to write</param>
        public Task<bool> WriteNodeAsync<T>( string tag, T value )
        {
            WriteValue valueToWrite = new WriteValue( )
            {
                NodeId = new NodeId( tag ),
                AttributeId = Attributes.Value,
            };
            valueToWrite.Value.Value = value;
            valueToWrite.Value.StatusCode = StatusCodes.Good;
            valueToWrite.Value.ServerTimestamp = DateTime.MinValue;
            valueToWrite.Value.SourceTimestamp = DateTime.MinValue;
            WriteValueCollection valuesToWrite = new WriteValueCollection
            {
                valueToWrite
            };

            // Wrap the WriteAsync logic in a TaskCompletionSource, so we can use C# async/await syntax to call it:
            var taskCompletionSource = new TaskCompletionSource<bool>( );
            m_session.BeginWrite(
                requestHeader: null,
                nodesToWrite: valuesToWrite,
                callback: ar =>
                {
                    var response = m_session.EndWrite(
                      result: ar,
                      results: out StatusCodeCollection results,
                      diagnosticInfos: out DiagnosticInfoCollection diag );

                    try
                    {
                        ClientBase.ValidateResponse( results, valuesToWrite );
                        ClientBase.ValidateDiagnosticInfos( diag, valuesToWrite );
                        taskCompletionSource.SetResult( StatusCode.IsGood( results[0] ) );
                    }
                    catch (Exception ex)
                    {
                        taskCompletionSource.TrySetException( ex );
                    }
                },
                asyncState: null );
            return taskCompletionSource.Task;
        }

        /// <summary>
        /// 所有的节点都写入成功，返回<c>True</c>，否则返回<c>False</c>
        /// </summary>
        /// <param name="tags">节点名称数组</param>
        /// <param name="values">节点的值数据</param>
        /// <returns>所有的是否都写入成功</returns>
        public bool WriteNodes( string[] tags, object[] values )
        {
            WriteValueCollection valuesToWrite = new WriteValueCollection( );

            for (int i = 0; i < tags.Length; i++)
            {
                if (i < values.Length)
                {
                    WriteValue valueToWrite = new WriteValue( )
                    {
                        NodeId = new NodeId( tags[i] ),
                        AttributeId = Attributes.Value
                    };
                    valueToWrite.Value.Value = values[i];
                    valueToWrite.Value.StatusCode = StatusCodes.Good;
                    valueToWrite.Value.ServerTimestamp = DateTime.MinValue;
                    valueToWrite.Value.SourceTimestamp = DateTime.MinValue;
                    valuesToWrite.Add( valueToWrite );
                }
            }

            // 写入当前的值

            m_session.Write(
                null,
                valuesToWrite,
                out StatusCodeCollection results,
                out DiagnosticInfoCollection diagnosticInfos );

            ClientBase.ValidateResponse( results, valuesToWrite );
            ClientBase.ValidateDiagnosticInfos( diagnosticInfos, valuesToWrite );

            bool result = true;
            foreach (var r in results)
            {
                if (StatusCode.IsBad( r ))
                {
                    result = false;
                    break;
                }
            }

            return result;
        }

        #endregion Node Write/Read Support

        #region DeleteNode Support

        /// <summary>
        /// 删除一个节点的操作，除非服务器配置允许，否则引发异常，成功返回<c>True</c>，否则返回<c>False</c>
        /// </summary>
        /// <param name="tag">节点文本描述</param>
        /// <returns>是否删除成功</returns>
        public bool DeleteExsistNode( string tag )
        {
            DeleteNodesItemCollection waitDelete = new DeleteNodesItemCollection( );

            DeleteNodesItem nodesItem = new DeleteNodesItem( )
            {
                NodeId = new NodeId( tag ),
            };

            m_session.DeleteNodes(
                null,
                waitDelete,
                out StatusCodeCollection results,
                out DiagnosticInfoCollection diagnosticInfos );

            ClientBase.ValidateResponse( results, waitDelete );
            ClientBase.ValidateDiagnosticInfos( diagnosticInfos, waitDelete );

            return !StatusCode.IsBad( results[0] );
        }

        #endregion DeleteNode Support

        #region Test Function

        /// <summary>
        /// 新增一个节点数据
        /// </summary>
        /// <param name="parent">父节点tag名称</param>
        [Obsolete( "还未经过测试，无法使用" )]
        public void AddNewNode( NodeId parent )
        {
            // Create a Variable node.
            AddNodesItem node2 = new AddNodesItem( );
            node2.ParentNodeId = new NodeId( parent );
            node2.ReferenceTypeId = ReferenceTypes.HasComponent;
            node2.RequestedNewNodeId = null;
            node2.BrowseName = new QualifiedName( "DataVariable1" );
            node2.NodeClass = NodeClass.Variable;
            node2.NodeAttributes = null;
            node2.TypeDefinition = VariableTypeIds.BaseDataVariableType;

            //specify node attributes.
            VariableAttributes node2Attribtues = new VariableAttributes( );
            node2Attribtues.DisplayName = "DataVariable1";
            node2Attribtues.Description = "DataVariable1 Description";
            node2Attribtues.Value = new Variant( 123 );
            node2Attribtues.DataType = (uint)BuiltInType.Int32;
            node2Attribtues.ValueRank = ValueRanks.Scalar;
            node2Attribtues.ArrayDimensions = new UInt32Collection( );
            node2Attribtues.AccessLevel = AccessLevels.CurrentReadOrWrite;
            node2Attribtues.UserAccessLevel = AccessLevels.CurrentReadOrWrite;
            node2Attribtues.MinimumSamplingInterval = 0;
            node2Attribtues.Historizing = false;
            node2Attribtues.WriteMask = (uint)AttributeWriteMask.None;
            node2Attribtues.UserWriteMask = (uint)AttributeWriteMask.None;
            node2Attribtues.SpecifiedAttributes = (uint)NodeAttributesMask.All;

            node2.NodeAttributes = new ExtensionObject( node2Attribtues );

            AddNodesItemCollection nodesToAdd = new AddNodesItemCollection { node2 };

            m_session.AddNodes(
                null,
                nodesToAdd,
                out AddNodesResultCollection results,
                out DiagnosticInfoCollection diagnosticInfos );

            ClientBase.ValidateResponse( results, nodesToAdd );
            ClientBase.ValidateDiagnosticInfos( diagnosticInfos, nodesToAdd );
        }

        #endregion Test Function

        #region Monitor Support

        /// <summary>
        /// 新增一个订阅，需要指定订阅的关键字，订阅的tag名，以及回调方法
        /// </summary>
        /// <param name="key">关键字</param>
        /// <param name="tag">tag</param>
        /// <param name="callback">回调方法</param>
        public void AddSubscription( string key, string tag, Action<string, MonitoredItem, MonitoredItemNotificationEventArgs> callback )
        {
            AddSubscription( key, new string[] { tag }, callback );
        }

        /// <summary>
        /// 新增一批订阅，需要指定订阅的关键字，订阅的tag名数组，以及回调方法
        /// </summary>
        /// <param name="key">关键字</param>
        /// <param name="tags">节点名称数组</param>
        /// <param name="callback">回调方法</param>
        public void AddSubscription( string key, string[] tags, Action<string, MonitoredItem, MonitoredItemNotificationEventArgs> callback )
        {
            Subscription m_subscription = new Subscription( m_session.DefaultSubscription );

            m_subscription.PublishingEnabled = true;
            m_subscription.PublishingInterval = 0;
            m_subscription.KeepAliveCount = uint.MaxValue;
            m_subscription.LifetimeCount = uint.MaxValue;
            m_subscription.MaxNotificationsPerPublish = uint.MaxValue;
            m_subscription.Priority = 100;
            m_subscription.DisplayName = key;

            for (int i = 0; i < tags.Length; i++)
            {
                var item = new MonitoredItem
                {
                    StartNodeId = new NodeId( tags[i] ),
                    AttributeId = Attributes.Value,
                    DisplayName = tags[i],
                    SamplingInterval = 100,
                };
                item.Notification += ( MonitoredItem monitoredItem, MonitoredItemNotificationEventArgs args ) =>
                {
                    callback?.Invoke( key, monitoredItem, args );
                };
                m_subscription.AddItem( item );
            }

            m_session.AddSubscription( m_subscription );
            m_subscription.Create( );

            lock (dic_subscriptions)
            {
                if (dic_subscriptions.ContainsKey( key ))
                {
                    // remove
                    dic_subscriptions[key].Delete( true );
                    m_session.RemoveSubscription( dic_subscriptions[key] );
                    dic_subscriptions[key].Dispose( );
                    dic_subscriptions[key] = m_subscription;
                }
                else
                {
                    dic_subscriptions.Add( key, m_subscription );
                }
            }
        }

        /// <summary>
        /// 移除订阅消息，如果该订阅消息是批量的，也直接移除
        /// </summary>
        /// <param name="key">订阅关键值</param>
        public void RemoveSubscription( string key )
        {
            lock (dic_subscriptions)
            {
                if (dic_subscriptions.ContainsKey( key ))
                {
                    // remove
                    dic_subscriptions[key].Delete( true );
                    m_session.RemoveSubscription( dic_subscriptions[key] );
                    dic_subscriptions[key].Dispose( );
                    dic_subscriptions.Remove( key );
                }
            }
        }

        /// <summary>
        /// 移除所有的订阅消息
        /// </summary>
        public void RemoveAllSubscription( )
        {
            lock (dic_subscriptions)
            {
                foreach (var item in dic_subscriptions)
                {
                    item.Value.Delete( true );
                    m_session.RemoveSubscription( item.Value );
                    item.Value.Dispose( );
                }
                dic_subscriptions.Clear( );
            }
        }

        #endregion Monitor Support

        #region ReadHistory Support

        /// <summary>
        /// read History data
        /// </summary>
        /// <param name="tag">节点的索引</param>
        /// <param name="start">开始时间</param>
        /// <param name="end">结束时间</param>
        /// <param name="count">读取的个数</param>
        /// <param name="containBound">是否包含边界</param>
        /// <returns>读取的数据列表</returns>
        public IEnumerable<DataValue> ReadHistoryRawDataValues( string tag, DateTime start, DateTime end, uint count = 1, bool containBound = false )
        {
            HistoryReadValueId m_nodeToContinue = new HistoryReadValueId( )
            {
                NodeId = new NodeId( tag ),
            };

            ReadRawModifiedDetails m_details = new ReadRawModifiedDetails
            {
                StartTime = start,
                EndTime = end,
                NumValuesPerNode = count,
                IsReadModified = false,
                ReturnBounds = containBound
            };

            HistoryReadValueIdCollection nodesToRead = new HistoryReadValueIdCollection( );
            nodesToRead.Add( m_nodeToContinue );

            m_session.HistoryRead(
                null,
                new ExtensionObject( m_details ),
                TimestampsToReturn.Both,
                false,
                nodesToRead,
                out HistoryReadResultCollection results,
                out DiagnosticInfoCollection diagnosticInfos );

            ClientBase.ValidateResponse( results, nodesToRead );
            ClientBase.ValidateDiagnosticInfos( diagnosticInfos, nodesToRead );

            if (StatusCode.IsBad( results[0].StatusCode ))
            {
                throw new ServiceResultException( results[0].StatusCode );
            }

            HistoryData values = ExtensionObject.ToEncodeable( results[0].HistoryData ) as HistoryData;
            foreach (var value in values.DataValues)
            {
                yield return value;
            }
        }

        /// <summary>
        /// 读取一连串的历史数据，并将其转化成指定的类型
        /// </summary>
        /// <param name="tag">节点的索引</param>
        /// <param name="start">开始时间</param>
        /// <param name="end">结束时间</param>
        /// <param name="count">读取的个数</param>
        /// <param name="containBound">是否包含边界</param>
        /// <returns>读取的数据列表</returns>
        public IEnumerable<T> ReadHistoryRawDataValues<T>( string tag, DateTime start, DateTime end, uint count = 1, bool containBound = false )
        {
            HistoryReadValueId m_nodeToContinue = new HistoryReadValueId( )
            {
                NodeId = new NodeId( tag ),
            };

            ReadRawModifiedDetails m_details = new ReadRawModifiedDetails
            {
                StartTime = start.ToUniversalTime( ),
                EndTime = end.ToUniversalTime( ),
                NumValuesPerNode = count,
                IsReadModified = false,
                ReturnBounds = containBound
            };

            HistoryReadValueIdCollection nodesToRead = new HistoryReadValueIdCollection( );
            nodesToRead.Add( m_nodeToContinue );

            m_session.HistoryRead(
                null,
                new ExtensionObject( m_details ),
                TimestampsToReturn.Both,
                false,
                nodesToRead,
                out HistoryReadResultCollection results,
                out DiagnosticInfoCollection diagnosticInfos );

            ClientBase.ValidateResponse( results, nodesToRead );
            ClientBase.ValidateDiagnosticInfos( diagnosticInfos, nodesToRead );

            if (StatusCode.IsBad( results[0].StatusCode ))
            {
                throw new ServiceResultException( results[0].StatusCode );
            }

            HistoryData values = ExtensionObject.ToEncodeable( results[0].HistoryData ) as HistoryData;
            foreach (var value in values.DataValues)
            {
                yield return (T)value.Value;
            }
        }

        #endregion ReadHistory Support

        #region BrowseNode Support

        /// <summary>
        /// 浏览一个节点的引用
        /// </summary>
        /// <param name="tag">节点值</param>
        /// <returns>引用节点描述</returns>
        public ReferenceDescription[] BrowseNodeReference( string tag )
        {
            NodeId sourceId = new NodeId( tag );

            // 该节点可以读取到方法
            BrowseDescription nodeToBrowse1 = new BrowseDescription( );

            nodeToBrowse1.NodeId = sourceId;
            nodeToBrowse1.BrowseDirection = BrowseDirection.Forward;
            nodeToBrowse1.ReferenceTypeId = ReferenceTypeIds.Aggregates;
            nodeToBrowse1.IncludeSubtypes = true;
            nodeToBrowse1.NodeClassMask = (uint)(NodeClass.Object | NodeClass.Variable | NodeClass.Method);
            nodeToBrowse1.ResultMask = (uint)BrowseResultMask.All;

            // 该节点无论怎么样都读取不到方法
            // find all nodes organized by the node.
            BrowseDescription nodeToBrowse2 = new BrowseDescription( );

            nodeToBrowse2.NodeId = sourceId;
            nodeToBrowse2.BrowseDirection = BrowseDirection.Forward;
            nodeToBrowse2.ReferenceTypeId = ReferenceTypeIds.Organizes;
            nodeToBrowse2.IncludeSubtypes = true;
            nodeToBrowse2.NodeClassMask = (uint)(NodeClass.Object | NodeClass.Variable);
            nodeToBrowse2.ResultMask = (uint)BrowseResultMask.All;

            BrowseDescriptionCollection nodesToBrowse = new BrowseDescriptionCollection( );
            nodesToBrowse.Add( nodeToBrowse1 );
            nodesToBrowse.Add( nodeToBrowse2 );

            // fetch references from the server.
            ReferenceDescriptionCollection references = FormUtils.Browse( m_session, nodesToBrowse, false );

            return references.ToArray( );
        }

        #endregion BrowseNode Support

        #region Read Attributes Support

        /// <summary>
        /// 读取一个节点的所有属性
        /// </summary>
        /// <param name="tag">节点信息</param>
        /// <returns>节点的特性值</returns>
        public OpcNodeAttribute[] ReadNoteAttributes( string tag )
        {
            NodeId sourceId = new NodeId( tag );
            ReadValueIdCollection nodesToRead = new ReadValueIdCollection( );

            // attempt to read all possible attributes.
            // 尝试着去读取所有可能的特性
            for (uint ii = Attributes.NodeClass; ii <= Attributes.UserExecutable; ii++)
            {
                ReadValueId nodeToRead = new ReadValueId( );
                nodeToRead.NodeId = sourceId;
                nodeToRead.AttributeId = ii;
                nodesToRead.Add( nodeToRead );
            }

            int startOfProperties = nodesToRead.Count;

            // find all of the pror of the node.
            BrowseDescription nodeToBrowse1 = new BrowseDescription( );

            nodeToBrowse1.NodeId = sourceId;
            nodeToBrowse1.BrowseDirection = BrowseDirection.Forward;
            nodeToBrowse1.ReferenceTypeId = ReferenceTypeIds.HasProperty;
            nodeToBrowse1.IncludeSubtypes = true;
            nodeToBrowse1.NodeClassMask = 0;
            nodeToBrowse1.ResultMask = (uint)BrowseResultMask.All;

            BrowseDescriptionCollection nodesToBrowse = new BrowseDescriptionCollection( );
            nodesToBrowse.Add( nodeToBrowse1 );

            // fetch property references from the server.
            ReferenceDescriptionCollection references = FormUtils.Browse( m_session, nodesToBrowse, false );

            if (references == null)
            {
                return new OpcNodeAttribute[0];
            }

            for (int ii = 0; ii < references.Count; ii++)
            {
                // ignore external references.
                if (references[ii].NodeId.IsAbsolute)
                {
                    continue;
                }

                ReadValueId nodeToRead = new ReadValueId( );
                nodeToRead.NodeId = (NodeId)references[ii].NodeId;
                nodeToRead.AttributeId = Attributes.Value;
                nodesToRead.Add( nodeToRead );
            }

            // read all values.
            DataValueCollection results = null;
            DiagnosticInfoCollection diagnosticInfos = null;

            m_session.Read(
                null,
                0,
                TimestampsToReturn.Neither,
                nodesToRead,
                out results,
                out diagnosticInfos );

            ClientBase.ValidateResponse( results, nodesToRead );
            ClientBase.ValidateDiagnosticInfos( diagnosticInfos, nodesToRead );

            // process results.

            List<OpcNodeAttribute> nodeAttribute = new List<OpcNodeAttribute>( );
            for (int ii = 0; ii < results.Count; ii++)
            {
                OpcNodeAttribute item = new OpcNodeAttribute( );

                // process attribute value.
                if (ii < startOfProperties)
                {
                    // ignore attributes which are invalid for the node.
                    if (results[ii].StatusCode == StatusCodes.BadAttributeIdInvalid)
                    {
                        continue;
                    }

                    // get the name of the attribute.
                    item.Name = Attributes.GetBrowseName( nodesToRead[ii].AttributeId );

                    // display any unexpected error.
                    if (StatusCode.IsBad( results[ii].StatusCode ))
                    {
                        item.Type = Utils.Format( "{0}", Attributes.GetDataTypeId( nodesToRead[ii].AttributeId ) );
                        item.Value = Utils.Format( "{0}", results[ii].StatusCode );
                    }

                    // display the value.
                    else
                    {
                        TypeInfo typeInfo = TypeInfo.Construct( results[ii].Value );

                        item.Type = typeInfo.BuiltInType.ToString( );

                        if (typeInfo.ValueRank >= ValueRanks.OneOrMoreDimensions)
                        {
                            item.Type += "[]";
                        }

                        item.Value = results[ii].Value;//Utils.Format("{0}", results[ii].Value);
                    }
                }

                // process property value.
                else
                {
                    // ignore properties which are invalid for the node.
                    if (results[ii].StatusCode == StatusCodes.BadNodeIdUnknown)
                    {
                        continue;
                    }

                    // get the name of the property.
                    item.Name = Utils.Format( "{0}", references[ii - startOfProperties] );

                    // display any unexpected error.
                    if (StatusCode.IsBad( results[ii].StatusCode ))
                    {
                        item.Type = String.Empty;
                        item.Value = Utils.Format( "{0}", results[ii].StatusCode );
                    }

                    // display the value.
                    else
                    {
                        TypeInfo typeInfo = TypeInfo.Construct( results[ii].Value );

                        item.Type = typeInfo.BuiltInType.ToString( );

                        if (typeInfo.ValueRank >= ValueRanks.OneOrMoreDimensions)
                        {
                            item.Type += "[]";
                        }

                        item.Value = results[ii].Value; //Utils.Format("{0}", results[ii].Value);
                    }
                }

                nodeAttribute.Add( item );
            }

            return nodeAttribute.ToArray( );
        }

        /// <summary>
        /// 读取一个节点的所有属性
        /// </summary>
        /// <param name="tag">节点值</param>
        /// <returns>所有的数据</returns>
        public DataValue[] ReadNoteDataValueAttributes( string tag )
        {
            NodeId sourceId = new NodeId( tag );
            ReadValueIdCollection nodesToRead = new ReadValueIdCollection( );

            // attempt to read all possible attributes.
            // 尝试着去读取所有可能的特性
            for (uint ii = Attributes.NodeId; ii <= Attributes.UserExecutable; ii++)
            {
                ReadValueId nodeToRead = new ReadValueId( );
                nodeToRead.NodeId = sourceId;
                nodeToRead.AttributeId = ii;
                nodesToRead.Add( nodeToRead );
            }

            int startOfProperties = nodesToRead.Count;

            // find all of the pror of the node.
            BrowseDescription nodeToBrowse1 = new BrowseDescription( );

            nodeToBrowse1.NodeId = sourceId;
            nodeToBrowse1.BrowseDirection = BrowseDirection.Forward;
            nodeToBrowse1.ReferenceTypeId = ReferenceTypeIds.HasProperty;
            nodeToBrowse1.IncludeSubtypes = true;
            nodeToBrowse1.NodeClassMask = 0;
            nodeToBrowse1.ResultMask = (uint)BrowseResultMask.All;

            BrowseDescriptionCollection nodesToBrowse = new BrowseDescriptionCollection( );
            nodesToBrowse.Add( nodeToBrowse1 );

            // fetch property references from the server.
            ReferenceDescriptionCollection references = FormUtils.Browse( m_session, nodesToBrowse, false );

            if (references == null)
            {
                return new DataValue[0];
            }

            for (int ii = 0; ii < references.Count; ii++)
            {
                // ignore external references.
                if (references[ii].NodeId.IsAbsolute)
                {
                    continue;
                }

                ReadValueId nodeToRead = new ReadValueId( );
                nodeToRead.NodeId = (NodeId)references[ii].NodeId;
                nodeToRead.AttributeId = Attributes.Value;
                nodesToRead.Add( nodeToRead );
            }

            // read all values.
            DataValueCollection results = null;
            DiagnosticInfoCollection diagnosticInfos = null;

            m_session.Read(
                null,
                0,
                TimestampsToReturn.Neither,
                nodesToRead,
                out results,
                out diagnosticInfos );

            ClientBase.ValidateResponse( results, nodesToRead );
            ClientBase.ValidateDiagnosticInfos( diagnosticInfos, nodesToRead );

            return results.ToArray( );
        }

        #endregion Read Attributes Support

        #region Method Call Support

        /// <summary>
        /// call a server method
        /// </summary>
        /// <param name="tagParent">方法的父节点tag</param>
        /// <param name="tag">方法的节点tag</param>
        /// <param name="args">传递的参数</param>
        /// <returns>输出的结果值</returns>
        public object[] CallMethodByNodeId( string tagParent, string tag, params object[] args )
        {
            if (m_session == null)
            {
                return null;
            }

            IList<object> outputArguments = m_session.Call(
                new NodeId( tagParent ),
                new NodeId( tag ),
                args );

            return outputArguments.ToArray( );
        }

        #endregion Method Call Support

        #region Private Methods

        /// <summary>
        /// Raises the connect complete event on the main GUI thread.
        /// </summary>
        private void DoConnectComplete( object state )
        {
            m_ConnectComplete?.Invoke( this, null );
        }

        private void CheckReturnValue( StatusCode status )
        {
            if (!StatusCode.IsGood( status ))
                throw new Exception( string.Format( "Invalid response from the server. (Response Status: {0})", status ) );
        }

        private static string NormalizeEndpointKey(string url)
        {
            try
            {
                var u = new Uri(url);
                // 标准化：小写、移除尾部斜杠
                return u.ToString().TrimEnd('/').ToLowerInvariant();
            }
            catch
            {
                return (url ?? string.Empty).Trim().TrimEnd('/').ToLowerInvariant();
            }
        }

        private static void TryCloseSessionBounded(Session session, int timeoutMs)
        {
            if (session == null)
                return;

            try { session.Close(timeoutMs); } catch { }
        }

        // 释放当前实例与全局池之间的绑定；根据需要在最后一个引用释放时关闭会话
        private void ReleaseLocalSession(bool closeIfLast = false)
        {
            if (m_session == null)
                return;

            // 取消本实例订阅的 KeepAlive 回调，避免重复通知
            try { m_session.KeepAlive -= new KeepAliveEventHandler( Session_KeepAlive ); } catch { }

            var localSession = m_session;
            var localKey = _endpointKey;
            var boundRef = _boundSessionRef;

            m_session = null;
            _endpointKey = null;
            _boundSessionRef = null;

            // 优先使用当前实例绑定的条目进行计数释放，防止旧实例误删新代条目
            if (boundRef != null)
            {
                int left = Interlocked.Decrement(ref boundRef.RefCount);
                if (left <= 0)
                {
                    if (closeIfLast)
                        TryCloseSessionBounded(localSession, 10000);

                    if (!string.IsNullOrEmpty(localKey) &&
                        s_sessionPool.TryGetValue(localKey, out var current) &&
                        object.ReferenceEquals(current, boundRef))
                    {
                        s_sessionPool.TryRemove(localKey, out _);
                    }
                    else
                    {
                        // 错配兜底：当前 key 已切换到其他代，尝试回收本地旧会话
                        TryCloseSessionBounded(localSession, 3000);
                    }
                }
                return;
            }

            // 绑定条目为空时，不修改池计数；仅在本地会话明显不是当前活动会话时做兜底关闭
            if (string.IsNullOrEmpty(localKey) ||
                !s_sessionPool.TryGetValue(localKey, out var currentEntry) ||
                !object.ReferenceEquals(currentEntry.Session, localSession))
            {
                TryCloseSessionBounded(localSession, 3000);
            }
        }

        #endregion Private Methods

        #region Private Fields

        private ApplicationConfiguration m_configuration;
        private Session m_session;
        private bool m_IsConnected;                       //是否已经连接过
        private int m_reconnectPeriod = 10;               // 重连状态
        private bool m_useSecurity;

        private SessionReconnectHandler m_reConnectHandler;
        private EventHandler m_ReconnectComplete;
        private EventHandler m_ReconnectStarting;
        private EventHandler m_KeepAliveComplete;
        private EventHandler m_ConnectComplete;
        private EventHandler<OpcUaStatusEventArgs> m_OpcStatusChange;
        // 标记当前实例是否为该 Session 的创建者；只有创建者才允许启动重连流程，
        // 复用池中 Session 的实例不重连，由 DeviceThread 轮询的 Connect() 自然重建。
        private bool _isSessionOwner;

        private Dictionary<string, Subscription> dic_subscriptions;        // 系统所有的节点信息

        #endregion Private Fields
    }
}