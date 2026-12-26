///|
/// A small browser-facing handle that owns the WebTransport connection and
/// the Sans-I/O session driver.
struct BrowserClient {
  connection : WebTransportConnection
  driver : WebTransportSessionDriver
}

///|
/// Why `BrowserClient::connect` could not create a session.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum BrowserClientError {
  /// The WebTransport URL, API, or connection setup failed.
  Connection(WebTransportError)
  /// The local SETUP could not be encoded for the negotiated client version.
  InvalidSetup(@session.SessionError)
}

///|
/// Return a user-facing description of the error.
pub fn BrowserClientError::message(self : BrowserClientError) -> String {
  match self {
    Connection(error) => error.message()
    InvalidSetup(error) => "invalid client setup: \{error.message()}"
  }
}

///|
pub impl Show for BrowserClientError with fn output(self, logger) {
  logger.write_string(self.message())
}

///|
/// Open a WebTransport connection and create a MoQ session for the version
/// negotiated through the WebTransport subprotocol (or offered when the
/// connection is created before `ready` resolves).
/// Optional certificate hashes enable certificate pinning; desired
/// subscriptions are restored after SETUP; `config` overrides the session
/// buffer and closed request-route tombstone limits.
///
/// This only constructs the session: it does not wait for the WebTransport
/// handshake or send SETUP. Call `start` and then consume notices until
/// `HandshakeComplete` before issuing session operations.
pub fn BrowserClient::connect(
  url : String,
  setup : @protocol.Setup,
  certificate_hashes~ : Array[@arraybuffer.Uint8Array] = [],
  desired_subscriptions~ : Array[@session.DesiredSubscription] = [],
  config~ : @session.SessionConfig = @session.SessionConfig::default(),
  driver_config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
) -> Result[BrowserClient, BrowserClientError] {
  let connection = match
    WebTransportConnection::connect(url, certificate_hashes~) {
    Ok(connection) => connection
    Err(error) => return Err(Connection(error))
  }
  match
    WebTransportSessionDriver::from_setup(
      connection,
      setup,
      desired_subscriptions~,
      config~,
      driver_config~,
    ) {
    Ok(driver) => Ok({ connection, driver, })
    Err(error) => {
      ignore(connection.close(0L, "invalid client setup"))
      Err(InvalidSetup(error))
    }
  }
}

///|
/// Start driving the session over WebTransport.
pub fn BrowserClient::start(
  self : BrowserClient,
) -> Result[Unit, @driver.SessionDriverFailureReason] {
  self.driver.start()
}

///|
/// Return a driver-owned handle for issuing publish, subscribe, and other MoQ
/// operations. Operations share the driver clock, drain session notices, and
/// route emitted actions through the driver's bounded pending queue and pump.
pub fn BrowserClient::operations(
  self : BrowserClient,
) -> @driver.SessionOperations {
  self.driver.operations()
}

///|
/// Whether the driver is holding session output that does not fit its bounded
/// queues. Stop producing new session operations and drain notices and opened
/// streams so the driver resumes. Transport events are still read while only
/// output is staged; see `input_backpressured` for the reader gate.
pub fn BrowserClient::backpressured(self : BrowserClient) -> Bool {
  self.driver.backpressured()
}

///|
/// Whether the driver needs its session notices drained before it can consume
/// more transport events. The adapter pauses stream and datagram readers only
/// while this returns true.
pub fn BrowserClient::input_backpressured(self : BrowserClient) -> Bool {
  self.driver.input_backpressured()
}

///|
/// Whether the session or the driver reached a terminal state.
pub fn BrowserClient::is_closed(self : BrowserClient) -> Bool {
  self.driver.is_closed()
}

///|
/// The MoQ version selected by the WebTransport subprotocol negotiation.
/// Returns `None` until the connection's `ready` promise resolves with an
/// accepted subprotocol.
pub fn BrowserClient::negotiated_version(
  self : BrowserClient,
) -> @protocol.Version? {
  self.connection.negotiated_version()
}

///|
/// The MoQ version this client offered for the WebTransport subprotocol.
pub fn BrowserClient::offered_version(
  self : BrowserClient,
) -> @protocol.Version {
  self.connection.offered_version()
}

///|
/// Whether the local endpoint initiated the close.
pub fn BrowserClient::was_closed_locally(self : BrowserClient) -> Bool {
  self.connection.was_closed_locally()
}

///|
/// Whether the adapter's stream and datagram reader loops are paused because
/// the session driver needs its session notices drained.
pub fn BrowserClient::receiving_paused(self : BrowserClient) -> Bool {
  self.connection.receiving_paused()
}

///|
/// Count active streams by direction and report why the adapter last stopped
/// a stream. Stream drops appear separately as session notices.
pub fn BrowserClient::stream_statistics(
  self : BrowserClient,
) -> WebTransportStreamStatistics {
  self.connection.stream_statistics()
}

///|
/// Wait for the next session notice. Resolves to `None` when the session ends.
pub fn BrowserClient::next_notice(
  self : BrowserClient,
) -> @js.Promise[@session.SessionNotice?] {
  self.driver.next_notice()
}

///|
/// Wait for the next transport stream opened by a session action.
pub fn BrowserClient::next_opened_stream(
  self : BrowserClient,
) -> @js.Promise[(@session.StreamPurpose, @session.StreamId)?] {
  self.driver.next_opened_stream()
}

///|
/// Wait for the WebTransport connection to close.
pub fn BrowserClient::closed(
  self : BrowserClient,
) -> @js.Promise[WebTransportClose] {
  self.connection.closed()
}

///|
/// Close the connection and release its WebTransport streams and readers.
#warnings("-result_error_return")
pub fn BrowserClient::close(
  self : BrowserClient,
  close_code : Int64,
  reason : String,
) -> Result[Unit, WebTransportError] {
  self.connection.close(close_code, reason)
}

///|
pub extend BrowserClientError with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend BrowserClientError with Eq::{equal, not_equal}

///|
pub extend BrowserClientError with Show::{to_string, output}
