///|
test "deadline expiry removes the pending datagram token" {
  let session = Session::new(Client, Draft22, { options: [], }).unwrap()
  session.pending_datagram_sends[DatagramToken(7UL)] = true
  assert_eq(
    session.receive(ActionDeadlineExpired(DatagramSend(DatagramToken(7UL)))),
    Ok([]),
  )
  assert_true(session.pending_datagram_sends.is_empty())
}
