///|
struct BrowserClient {
  connection : WebTransportConnection
  driver : WebTransportSessionDriver
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum BrowserClientError {
  /// The WebTransport URL, API, or connection setup failed.
  Connection(WebTransportError)
  /// The local SETUP could not be encoded for the negotiated client version.
  InvalidSetup(@session.SessionError)
}

///|
#warnings("-missing_doc")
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
  transport_config~ : WebTransportConfig = WebTransportConfig::default(),
) -> Result[BrowserClient, BrowserClientError] {
  let connection = match
    WebTransportConnection::connect(
      url,
      certificate_hashes~,
      config=transport_config,
    ) {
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
/// Start the session. Returns `Ok(())` once I/O is started; asynchronous
/// handshake, timeout, and start failures are observable through `failure()`,
/// the `SessionEnded` notice, and `closed()`. See
/// `WebTransportSessionDriver::start`.
pub fn BrowserClient::start(
  self : BrowserClient,
) -> Result[Unit, WebTransportSessionFailure] {
  self.driver.start()
}

///|
/// The terminal failure reason recorded by the driver or by the asynchronous
/// session start, or `None` when no failure occurred.
pub fn BrowserClient::failure(
  self : BrowserClient,
) -> WebTransportSessionFailure? {
  self.driver.failure()
}

///|
/// The session operations handle for this client. Operations are rejected
/// once the session closes or the driver fails.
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
/// Whether the session reached a terminal state or the driver failed. Output
/// already queued may still be drained after this returns true.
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
/// The MoQ version offered for the WebTransport subprotocol. Negotiation
/// accepts only this version, so a successful negotiation selects it.
pub fn BrowserClient::offered_version(
  self : BrowserClient,
) -> @protocol.Version {
  self.connection.offered_version()
}

///|
/// Whether this client initiated the close. Becomes true once `close` has
/// been called, independent of whether the close has completed.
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
/// Stream drops appear separately as session notices.
pub fn BrowserClient::stream_statistics(
  self : BrowserClient,
) -> WebTransportStreamStatistics {
  self.connection.stream_statistics()
}

///|
/// Resolves to `None` when the session ends.
pub fn BrowserClient::next_notice(
  self : BrowserClient,
) -> @js.Promise[@session.SessionNotice?] {
  self.driver.next_notice()
}

///|
/// Resolves to the next stream opened for a session action, or `None` once
/// the session ends. Queued streams are delivered before `None` after the
/// session ends.
pub fn BrowserClient::next_opened_stream(
  self : BrowserClient,
) -> @js.Promise[(@session.StreamPurpose, @session.StreamId)?] {
  self.driver.next_opened_stream()
}

///|
/// Resolves once with the local close, the peer close, or a failure when the
/// WebTransport connection ends. The promise always resolves.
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
