///|
let notice_unencodable_size_charge_bytes : Int64 = 65536L

///|
fn notice_encoded_bytes(size : Result[Int32, @protocol.EncodeError]) -> Int64 {
  match size {
    Ok(value) => value.to_int64()
    Err(_) => notice_unencodable_size_charge_bytes
  }
}

///|
fn notice_track_name_bytes(track : @protocol.TrackName) -> Int64 {
  notice_encoded_bytes(track.encoded_size())
}

///|
fn notice_track_namespace_bytes(
  track_namespace : @protocol.TrackNamespace,
) -> Int64 {
  notice_encoded_bytes(track_namespace.encoded_size())
}

///|
fn notice_parameters_bytes(
  parameters : Array[@protocol.MessageParameter],
) -> Int64 {
  notice_encoded_bytes(@protocol.parameters_encoded_size(parameters))
}

///|
fn notice_setup_bytes(setup : @protocol.Setup) -> Int64 {
  notice_encoded_bytes(setup.encoded_size())
}

///|
fn notice_control_message_bytes(message : @protocol.ControlMessage) -> Int64 {
  notice_encoded_bytes(message.encoded_size(AnyStream))
}

///|
fn notice_goaway_bytes(uri : Bytes, timeout_ms : UInt64) -> Int64 {
  notice_control_message_bytes(GoAway({ uri, timeout_ms, }))
}

///|
fn notice_request_error_bytes(error : @protocol.RequestErrorMessage) -> Int64 {
  notice_encoded_bytes(error.encoded_size())
}

///|
fn notice_request_ok_bytes(
  response : @protocol.RequestOkMessage,
  context : @protocol.RequestOkContext,
) -> Int64 {
  notice_encoded_bytes(response.encoded_size(context))
}

///|
fn notice_fetch_ok_bytes(response : @protocol.FetchOkMessage) -> Int64 {
  notice_encoded_bytes(response.encoded_size())
}

///|
fn notice_publish_done_bytes(message : @protocol.PublishDoneMessage) -> Int64 {
  notice_encoded_bytes(message.encoded_size())
}

///|
fn notice_size_bytes(notice : @session.SessionNotice) -> Int64 {
  match notice {
    Control(HandshakeCompleteNotice(setup)) => notice_setup_bytes(setup)
    Control(ControlMessageReceivedNotice(message)) =>
      notice_control_message_bytes(message)
    Control(ControlGoAwayReceivedNotice(uri, timeout_ms)) =>
      notice_goaway_bytes(uri, timeout_ms)
    Publish(LocalPublishAcceptedNotice(_, track, _)) =>
      notice_track_name_bytes(track)
    Publish(LocalPublishRejectedNotice(_, error))
    | Subscribe(LocalSubscribeRejectedNotice(_, error))
    | Fetch(PeerFetchRejectedNotice(_, error))
    | Fetch(LocalFetchFailedNotice(_, error))
    | Fetch(LocalFetchUpdateRejectedNotice(_, _, error))
    | Fetch(PeerFetchUpdateRejectedNotice(_, error))
    | Namespace(LocalNamespacePublicationRejectedNotice(_, _, error))
    | Namespace(PeerNamespacePublicationRejectedNotice(_, error))
    | Namespace(LocalNamespaceUpdateRejectedNotice(_, _, error))
    | Namespace(PeerNamespaceUpdateRejectedNotice(_, error))
    | Namespace(LocalNamespaceSubscriptionRejectedNotice(_, _, error))
    | Namespace(PeerNamespaceSubscriptionRejectedNotice(_, error))
    | Namespace(LocalNamespaceSubscriptionUpdateRejectedNotice(_, _, error))
    | Namespace(PeerNamespaceSubscriptionUpdateRejectedNotice(_, error))
    | TrackStatus(PeerTrackStatusRejectedNotice(_, error))
    | TrackStatus(LocalTrackStatusRejectedNotice(_, error))
    | SubscribeTracks(PeerSubscribeTracksRejectedNotice(_, error))
    | SubscribeTracks(LocalSubscribeTracksRejectedNotice(_, error))
    | SubscribeTracks(LocalSubscribeTracksUpdateRejectedNotice(_, _, error))
    | SubscribeTracks(PeerSubscribeTracksUpdateRejectedNotice(_, error))
    | Subscribe(LocalSubscriptionUpdateRejectedNotice(_, _, error))
    | Subscribe(PeerSubscriptionUpdateRejectedNotice(_, error))
    | Publish(PeerPublicationRejectedNotice(_, error)) =>
      notice_request_error_bytes(error)
    Subscribe(PeerSubscriptionRequestedNotice(_, track, parameters))
    | Fetch(PeerFetchRequestedNotice(_, track, _, parameters))
    | TrackStatus(PeerTrackStatusRequestedNotice(_, track, parameters)) =>
      notice_track_name_bytes(track) + notice_parameters_bytes(parameters)
    Publish(LocalPublishSkippedReceivedNotice(_, track))
    | Subscribe(LocalSubscriptionEndedNotice(_, _, track))
    | Subscribe(PeerSubscriptionEndedNotice(_, track)) =>
      notice_track_name_bytes(track)
    Publish(PeerPublicationRequestedNotice(_, track, parameters, properties)) =>
      notice_track_name_bytes(track) +
      notice_parameters_bytes(parameters) +
      properties.length().to_int64()
    Fetch(LocalFetchResponseAcceptedNotice(_, _, response)) =>
      notice_fetch_ok_bytes(response)
    Fetch(FetchObjectReceivedNotice(_, object)) =>
      object.properties.length().to_int64() + object.payload.length().to_int64()
    Subscribe(PeerSubscriptionUpdateRequestedNotice(_, first, second)) =>
      notice_parameters_bytes(first) + notice_parameters_bytes(second)
    Subscribe(PeerSubscriptionUpdateAcceptedNotice(_, parameters))
    | Fetch(PeerFetchUpdateRequestedNotice(_, parameters))
    | Namespace(PeerNamespaceUpdateRequestedNotice(_, parameters)) =>
      notice_parameters_bytes(parameters)
    Publish(PublishStateNotifyReceivedNotice(_, message)) =>
      notice_control_message_bytes(PublishStateNotify(message))
    Fetch(LocalFetchUpdateAcceptedNotice(_, _, response)) =>
      notice_request_ok_bytes(response, FetchUpdate)
    Namespace(LocalNamespaceUpdateAcceptedNotice(_, _, response))
    | Namespace(PeerNamespaceUpdateAcceptedNotice(_, response))
    | Namespace(LocalNamespaceSubscriptionUpdateAcceptedNotice(_, _, response))
    | Namespace(PeerNamespaceSubscriptionUpdateAcceptedNotice(_, response))
    | SubscribeTracks(LocalSubscribeTracksUpdateAcceptedNotice(_, _, response))
    | SubscribeTracks(PeerSubscribeTracksUpdateAcceptedNotice(_, response))
    | Subscribe(LocalSubscriptionUpdateAcceptedNotice(_, _, response)) =>
      notice_request_ok_bytes(response, RequestUpdate)
    TrackStatus(LocalTrackStatusReceivedNotice(_, response)) =>
      notice_request_ok_bytes(response, TrackStatus)
    Namespace(
      PeerNamespacePublicationRequestedNotice(_, track_namespace, parameters),
    )
    | SubscribeTracks(
      PeerSubscribeTracksRequestedNotice(_, track_namespace, parameters),
    ) =>
      notice_track_namespace_bytes(track_namespace) +
      notice_parameters_bytes(parameters)
    Namespace(
      PeerNamespaceSubscriptionRequestedNotice(_, track_namespace, parameters),
    ) =>
      notice_track_namespace_bytes(track_namespace) +
      notice_parameters_bytes(parameters)
    Namespace(
      PeerNamespaceSubscriptionUpdateRequestedNotice(
        _,
        _track_namespace,
        parameters,
      ),
    )
    | SubscribeTracks(
      PeerSubscribeTracksUpdateRequestedNotice(_, _track_namespace, parameters),
    ) => notice_parameters_bytes(parameters)
    Namespace(LocalNamespaceDiscoveredNotice(_, track_namespace))
    | Namespace(PeerNamespaceDiscoveredNotice(_, track_namespace))
    | Namespace(LocalNamespaceNoLongerAvailableNotice(_, track_namespace))
    | Namespace(PeerNamespaceNoLongerAvailableNotice(_, track_namespace)) =>
      notice_track_namespace_bytes(track_namespace)
    Object(ObjectReceivedNotice(_, _, track, _, frames)) => {
      let mut bytes = notice_track_name_bytes(track)
      for frame in frames {
        bytes = bytes +
          frame.properties.length().to_int64() +
          frame.payload.length().to_int64()
      }
      bytes
    }
    Datagram(ObjectDatagramReceivedNotice(_, track, datagram)) =>
      notice_track_name_bytes(track) +
      datagram.properties.length().to_int64() +
      datagram.payload.length().to_int64()
    Publish(PublishDoneNotice(_, message)) => notice_publish_done_bytes(message)
    Lifecycle(RequestGoAwayReceivedNotice(_, _, uri, timeout_ms)) =>
      notice_goaway_bytes(uri, timeout_ms)
    Lifecycle(SessionEndedNotice(end)) =>
      match end {
        Local(_, reason) => reason.length().to_int64()
        _ => 0L
      }
    Subscribe(LocalSubscribeEstablishedNotice(_, _))
    | Fetch(LocalFetchAcceptedNotice(_, _))
    | Fetch(PeerFetchAcceptedNotice(_))
    | Fetch(FetchRangeEndedNotice(_, _))
    | Fetch(LocalFetchEndOfTrackNotice(_))
    | Fetch(LocalFetchFinishedNotice(_))
    | Fetch(PeerFetchFinishedNotice(_))
    | Fetch(LocalFetchCancelledNotice(_, _))
    | Fetch(LocalFetchResetNotice(_, _, _))
    | Fetch(PeerFetchResetNotice(_, _, _))
    | Fetch(PeerFetchCancelledNotice(_, _))
    | Namespace(LocalNamespacePublicationAcceptedNotice(_, _))
    | Namespace(PeerNamespacePublicationAcceptedNotice(_))
    | Namespace(LocalNamespaceWithdrawnNotice(_, _))
    | Namespace(LocalNamespaceAcceptanceRevokedNotice(_, _))
    | Namespace(PeerNamespaceWithdrawnNotice(_))
    | Namespace(PeerNamespaceAcceptanceRevokedNotice(_))
    | Namespace(LocalNamespaceSubscriptionEstablishedNotice(_, _))
    | Namespace(PeerNamespaceSubscriptionAcceptedNotice(_))
    | Namespace(LocalNamespaceSubscriptionEndedNotice(_, _))
    | Namespace(PeerNamespaceSubscriptionEndedNotice(_))
    | TrackStatus(PeerTrackStatusAcceptedNotice(_))
    | SubscribeTracks(PeerSubscribeTracksAcceptedNotice(_))
    | SubscribeTracks(PeerSubscribeTracksEndedNotice(_))
    | SubscribeTracks(LocalSubscribeTracksEstablishedNotice(_))
    | Publish(PeerPublicationAcceptedNotice(_))
    | Publish(PeerPublicationEndedNotice(_))
    | Subscribe(PeerSubscriptionAcceptedNotice(_, _))
    | Subscribe(PeerSubscriptionRejectedNotice(_))
    | Object(ObjectStreamFinishedNotice(_, _))
    | Object(ObjectStreamResetNotice(_, _))
    | Stream(StreamDroppedNotice(_, _))
    | Stream(ObjectStreamSendFinishedNotice(_))
    | Object(GroupFinishedNotice(_, _))
    | Stream(StreamSendFinishedNotice(_, _))
    | Datagram(DatagramQueuedNotice(_))
    | Datagram(DatagramLocalWriteFailedNotice(_, _)) => 0L
    Control(@session.ControlNotice::..) => notice_unencodable_size_charge_bytes
    Publish(@session.PublishNotice::..) => notice_unencodable_size_charge_bytes
    Subscribe(@session.SubscribeNotice::..) =>
      notice_unencodable_size_charge_bytes
    SubscribeTracks(@session.SubscribeTracksNotice::..) =>
      notice_unencodable_size_charge_bytes
    Fetch(@session.FetchNotice::..) => notice_unencodable_size_charge_bytes
    Namespace(@session.NamespaceNotice::..) =>
      notice_unencodable_size_charge_bytes
    TrackStatus(@session.TrackStatusNotice::..) =>
      notice_unencodable_size_charge_bytes
    Object(@session.ObjectNotice::..) => notice_unencodable_size_charge_bytes
    Datagram(@session.DatagramNotice::..) =>
      notice_unencodable_size_charge_bytes
    Stream(@session.StreamNotice::..) => notice_unencodable_size_charge_bytes
    Lifecycle(@session.LifecycleNotice::..) =>
      notice_unencodable_size_charge_bytes
    Track(
      MalformedSubscriptionTrackNotice(_, _, _)
      | MalformedFetchTrackNotice(_, _, _),
    ) => notice_unencodable_size_charge_bytes
    Track(@session.TrackNotice::..) => notice_unencodable_size_charge_bytes
    @session.SessionNotice::.. => notice_unencodable_size_charge_bytes
  }
}
