///|
extern "C" fn exit(status : Int32) -> Unit = "exit"

///|
extern "C" fn flush_stdout() -> Unit = "moq_relay_flush_stdout"

///|
fn usage() -> String {
  "usage: moq_relay CERT KEY [--bind=HOST] [--port=PORT]"
}

///|
fn main {
  let args = @env.args()
  if args.length() < 3 {
    eprintln(usage())
    exit(2)
    return
  }
  let cert_path = args[1]
  let key_path = args[2]
  let mut bind_host = "0.0.0.0"
  let mut port_text = "4443"
  let mut valid = true
  let mut index = 3
  while index < args.length() {
    let arg = args[index]
    if arg.has_prefix("--bind=") {
      bind_host = arg[7:].to_owned()
    } else if arg.has_prefix("--port=") {
      port_text = arg[7:].to_owned()
    } else {
      valid = false
    }
    index += 1
  }
  if !valid {
    eprintln(usage())
    exit(2)
    return
  }
  try {
    let port = @string.parse_int(port_text)
    let server = @relay.RelayServer::listen(
      cert_path, key_path, bind_host, port,
    )
    let actual_port = server.port()
    println("Listening on \{bind_host}:\{actual_port}")
    flush_stdout()
    server.run()
  } catch {
    error => {
      match error {
        @transport.TransportError(message) => eprintln(message)
        _ => eprintln(error.to_string())
      }
      exit(1)
    }
  }
}
