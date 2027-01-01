///|
extern "C" fn exit(status : Int32) -> Unit = "exit"

///|
fn usage() -> String {
  "usage: native publish|subscribe HOST PORT PATH NAMESPACE TRACK [--tls-disable-verify] [--tls-root=PATH]... [--tls-fingerprint=HEX]... [--tls-system-roots=true|false (requires --tls-root)]"
}

///|
fn client_setup(path : String, authority : String) -> @protocol.Setup {
  {
    options: [
      { kind: @protocol.setup_option_path, value: Data(@utf8.encode(path)), },
      {
        kind: @protocol.setup_option_authority,
        value: Data(@utf8.encode(authority)),
      },
      {
        kind: @protocol.setup_option_moqt_implementation,
        value: Data(
          @protocol.implementation_name_bytes(
            @protocol.native_example_product_name,
          ),
        ),
      },
    ],
  }
}

///|
fn open_client(
  host : String,
  port : Int32,
  path : String,
  trust : @native_transport.Trust,
) -> @native_transport.NativeClient[@native_transport.Connection] raise {
  let authority = if host.contains(":") {
    "[\{host}]:\{port}"
  } else {
    "\{host}:\{port}"
  }
  match
    @native_transport.NativeClient::connect(
      host,
      port,
      client_setup(path, authority),
      trust~,
    ) {
    Ok(client) => client
    Err(error) => fail(error.message())
  }
}

///|
fn subscribe(
  host : String,
  port : Int32,
  path : String,
  namespace_field : String,
  track_name : String,
  trust : @native_transport.Trust,
) -> Unit raise {
  let track = @protocol.TrackName::{
    namespace_fields: [@utf8.encode(namespace_field)],
    name: @utf8.encode(track_name),
  }
  let client = open_client(host, port, path, trust)
  defer client.close()
  let operations = client.operations()
  let request_id = match
    operations.subscribe_track(track, parameters=[
      @protocol.rendezvous_timeout_parameter(10000UL),
    ]) {
    Ok(id) => id
    Err(error) => fail("SUBSCRIBE failed: \{error.message()}")
  }
  println("SUBSCRIBE sent for \{track.to_display_string()}")
  let deadline = @env.now() + 30000UL
  while @env.now() < deadline {
    let notice = match client.next_notice(timeout_ms=100) {
      Ok(Value(notice)) => Some(notice)
      Ok(Timeout) => None
      Ok(Ended) => fail("session ended")
      Ok(@native_transport.NativeClientWait::..) =>
        fail("unexpected wait result")
      Err(error) => fail(error.message())
    }
    match notice {
      Some(Subscribe(LocalSubscribeEstablishedNotice(id, track_alias))) if id ==
        request_id => println("SUBSCRIBE accepted (track alias \{track_alias})")
      Some(Subscribe(LocalSubscribeRejectedNotice(id, error))) if id ==
        request_id => fail("SUBSCRIBE rejected (\{error.code})")
      Some(Object(ObjectReceivedNotice(id, _, _, header, frames))) if id ==
        request_id =>
        for frame in frames {
          println(
            "Object group=\{header.group_id} object=\{frame.object_id} bytes=\{frame.payload.length()}",
          )
        }
      Some(Publish(PublishDoneNotice(id, done))) if id == request_id => {
        println("PUBLISH_DONE (\{done.stream_count} streams)")
        return
      }
      Some(Lifecycle(SessionEndedNotice(end))) =>
        fail("session ended: \{(end.to_repr())}")
      Some(_) => ()
      None => ()
    }
  }
  fail("timed out waiting for PUBLISH_DONE")
}

///|
fn publish(
  host : String,
  port : Int32,
  path : String,
  namespace_field : String,
  track_name : String,
  trust : @native_transport.Trust,
) -> Unit raise {
  let track = @protocol.TrackName::{
    namespace_fields: [@utf8.encode(namespace_field)],
    name: @utf8.encode(track_name),
  }
  let client = open_client(host, port, path, trust)
  defer client.close()
  let operations = client.operations()
  let request_id = match operations.publish_track(track, TrackAlias(1UL)) {
    Ok(id) => id
    Err(error) => fail("PUBLISH failed: \{error.message()}")
  }
  let mut publish_stream : @session.StreamId? = None
  let mut accepted = false
  let deadline = @env.now() + 10000UL
  while @env.now() < deadline && !(accepted && publish_stream is Some(_)) {
    let notice = match client.next_notice(timeout_ms=100) {
      Ok(Value(notice)) => Some(notice)
      Ok(Timeout) => None
      Ok(Ended) => fail("session ended")
      Ok(@native_transport.NativeClientWait::..) =>
        fail("unexpected wait result")
      Err(error) => fail(error.message())
    }
    for (purpose, stream) in client.take_opened_streams() {
      match purpose {
        Request(id) if id == request_id => publish_stream = Some(stream)
        _ => ()
      }
    }
    match notice {
      Some(Publish(LocalPublishAcceptedNotice(id, _, _))) if id == request_id => {
        accepted = true
        println("PUBLISH accepted")
      }
      Some(Publish(LocalPublishRejectedNotice(id, error))) if id == request_id =>
        fail("PUBLISH rejected (\{error.code})")
      Some(Lifecycle(SessionEndedNotice(end))) =>
        fail("session ended: \{(end.to_repr())}")
      Some(_) | None => ()
    }
  }
  guard accepted else { fail("timed out waiting for PUBLISH acceptance") }
  let publish_stream = match publish_stream {
    Some(stream) => stream
    None => fail("timed out waiting for the PUBLISH request stream")
  }
  let writer = match
    operations.open_next_object_group(publish_stream, end_of_group=true) {
    Ok(writer) => writer
    Err(error) => fail("could not open Object stream: \{error.message()}")
  }
  let mut object_stream : @session.StreamId? = None
  let deadline = @env.now() + 10000UL
  while @env.now() < deadline && object_stream is None {
    let notice = match client.next_notice(timeout_ms=100) {
      Ok(Value(notice)) => Some(notice)
      Ok(Timeout) => None
      Ok(Ended) => fail("session ended")
      Ok(@native_transport.NativeClientWait::..) =>
        fail("unexpected wait result")
      Err(error) => fail(error.message())
    }
    for (purpose, opened_stream) in client.take_opened_streams() {
      if purpose is Object(_) {
        object_stream = Some(opened_stream)
      }
    }
    match notice {
      Some(Lifecycle(SessionEndedNotice(end))) =>
        fail("session ended: \{(end.to_repr())}")
      Some(_) | None => ()
    }
  }
  let object_stream = match object_stream {
    Some(stream) => stream
    None => fail("timed out waiting for the Object stream")
  }
  match writer.send(b"hello from moq-mbt") {
    Ok(_) => ()
    Err(error) => fail("could not send Object: \{error.message()}")
  }
  match writer.finish() {
    Ok(_) => ()
    Err(error) => fail("could not finish Object stream: \{error.message()}")
  }
  let mut stream_finished = false
  let deadline = @env.now() + 10000UL
  while @env.now() < deadline && !stream_finished {
    let notice = match client.next_notice(timeout_ms=100) {
      Ok(Value(notice)) => Some(notice)
      Ok(Timeout) => None
      Ok(Ended) => fail("session ended")
      Ok(@native_transport.NativeClientWait::..) =>
        fail("unexpected wait result")
      Err(error) => fail(error.message())
    }
    match notice {
      Some(Stream(ObjectStreamSendFinishedNotice(id))) if id == object_stream =>
        stream_finished = true
      Some(Lifecycle(SessionEndedNotice(end))) =>
        fail("session ended: \{(end.to_repr())}")
      Some(_) | None => ()
    }
  }
  guard stream_finished else {
    fail("timed out waiting for the Object stream to finish")
  }
  match operations.publish_done(publish_stream, 0UL, b"") {
    Ok(_) => ()
    Err(error) => fail("could not send PUBLISH_DONE: \{error.message()}")
  }
  let mut done = false
  let deadline = @env.now() + 10000UL
  while @env.now() < deadline && !done {
    let notice = match client.next_notice(timeout_ms=100) {
      Ok(Value(notice)) => Some(notice)
      Ok(Timeout) => None
      Ok(Ended) => fail("session ended")
      Ok(@native_transport.NativeClientWait::..) =>
        fail("unexpected wait result")
      Err(error) => fail(error.message())
    }
    match notice {
      Some(Publish(PublishDoneNotice(id, done_message))) if id == request_id => {
        println("PUBLISH_DONE sent (\{done_message.stream_count} streams)")
        done = true
      }
      Some(Lifecycle(SessionEndedNotice(end))) =>
        fail("session ended: \{(end.to_repr())}")
      Some(_) | None => ()
    }
  }
  guard done else { fail("timed out waiting for PUBLISH_DONE") }
}

///|
fn parse_trust_bool(
  text : String,
) -> Bool raise @native_transport.TransportError {
  let lower = text.to_lower()
  if lower == "1" || lower == "true" || lower == "yes" || lower == "on" {
    true
  } else if lower == "0" || lower == "false" || lower == "no" || lower == "off" {
    false
  } else {
    raise TransportError(
      "invalid --tls-system-roots value: \{text} (expected true or false)",
    )
  }
}

///|
fn resolve_trust(
  disable_verify : Bool,
  roots : Array[String],
  fingerprints : Array[String],
  system_roots : Bool?,
) -> @native_transport.Trust raise @native_transport.TransportError {
  if system_roots is Some(_) && roots.is_empty() {
    raise TransportError("--tls-system-roots requires at least one --tls-root")
  }
  if disable_verify {
    if !roots.is_empty() || !fingerprints.is_empty() || system_roots is Some(_) {
      raise TransportError(
        "--tls-disable-verify cannot be combined with --tls-root, --tls-fingerprint, or --tls-system-roots",
      )
    }
    return Insecure
  }
  if !fingerprints.is_empty() {
    if !roots.is_empty() {
      raise TransportError(
        "--tls-fingerprint cannot be combined with --tls-root",
      )
    }
    return @native_transport.Trust::fingerprints_from_hex(fingerprints)
  }
  if roots.is_empty() {
    return System
  }
  let trust = @native_transport.Trust::roots(
    roots,
    system=system_roots == Some(true),
  )
  trust.validate()
  trust
}

///|
fn main {
  let args = @env.args()
  if args.length() < 7 {
    eprintln(usage())
    exit(2)
    return
  }
  let port = @string.parse_int(args[3]) catch {
    _ => {
      eprintln("invalid PORT: \{args[3]}")
      exit(2)
      return
    }
  }
  let trust = try {
    let mut disable_verify = false
    let roots : Array[String] = []
    let fingerprints : Array[String] = []
    let mut system_roots : Bool? = None
    for index in 7..<args.length() {
      let arg = args[index]
      if arg == "--tls-disable-verify" {
        disable_verify = true
      } else if arg.has_prefix("--tls-root=") {
        roots.push(arg[11:].to_owned())
      } else if arg.has_prefix("--tls-fingerprint=") {
        fingerprints.push(arg[18:].to_owned())
      } else if arg.has_prefix("--tls-system-roots=") {
        system_roots = Some(parse_trust_bool(arg[19:].to_owned()))
      } else {
        raise @native_transport.TransportError("unknown option: \{arg}")
      }
    }
    resolve_trust(disable_verify, roots, fingerprints, system_roots)
  } catch {
    error => {
      match error {
        TransportError(message) => eprintln(message)
        _ => eprintln(error.to_repr())
      }
      exit(2)
      return
    }
  }
  match args[1] {
    "publish" =>
      publish(args[2], port, args[4], args[5], args[6], trust) catch {
        error => {
          match error {
            @native_transport.TransportError(message) => eprintln(message)
            _ => eprintln(error.to_string())
          }
          exit(1)
        }
      }
    "subscribe" =>
      subscribe(args[2], port, args[4], args[5], args[6], trust) catch {
        error => {
          match error {
            @native_transport.TransportError(message) => eprintln(message)
            _ => eprintln(error.to_string())
          }
          exit(1)
        }
      }
    _ => {
      eprintln(usage())
      exit(2)
    }
  }
}
