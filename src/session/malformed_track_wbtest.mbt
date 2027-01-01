///|
fn mt_varint_property(kind : UInt64, value : UInt64) -> Bytes {
  @protocol.encode_vi64(kind) + @protocol.encode_vi64(value)
}

///|
fn mt_blob_property(kind : UInt64, value : Bytes) -> Bytes {
  @protocol.encode_vi64(kind) +
  @protocol.encode_vi64(value.length().to_uint64()) +
  value
}

///|
fn mt_immutable(nested : Bytes) -> Bytes {
  mt_blob_property(@protocol.property_immutable_properties, nested)
}

///|
fn mt_nested_immutable() -> Bytes {
  mt_immutable(mt_blob_property(@protocol.property_immutable_properties, b""))
}

///|
fn mt_duplicate_immutable() -> Bytes {
  mt_immutable(b"") + @protocol.encode_vi64(0UL) + @protocol.encode_vi64(0UL)
}

///|
fn mt_control_frame(kind : UInt64, payload : Bytes) -> Bytes {
  let length = payload.length()
  @protocol.encode_vi64(kind) +
  Bytes::from_array([
    ((length >> 8) & 0xff).to_byte(),
    (length & 0xff).to_byte(),
  ]) +
  payload
}

///|
fn mt_track_bytes(track : @protocol.TrackName) -> Bytes {
  let mut bytes = @protocol.encode_vi64(
    track.namespace_fields.length().to_uint64(),
  )
  for field in track.namespace_fields {
    bytes = bytes + @protocol.encode_vi64(field.length().to_uint64()) + field
  }
  bytes + @protocol.encode_vi64(track.name.length().to_uint64()) + track.name
}

///|
fn mt_publish_payload(
  request_id : UInt64,
  track : @protocol.TrackName,
  track_alias : UInt64,
  properties : Bytes,
) -> Bytes {
  @protocol.encode_vi64(request_id) +
  mt_track_bytes(track) +
  @protocol.encode_vi64(track_alias) +
  @protocol.encode_vi64(0UL) +
  properties
}

///|
fn mt_datagram(
  track_alias : UInt64,
  group_id : UInt64,
  object_id : UInt64,
  properties : Bytes,
  payload : Bytes,
) -> @protocol.ObjectDatagram {
  {
    track_alias,
    group_id,
    object_id,
    publisher_priority: None,
    end_of_group: false,
    properties,
    status: Normal,
    payload,
  }
}

///|
fn mt_raw_datagram(
  track_alias : UInt64,
  group_id : UInt64,
  object_id : UInt64,
  properties : Bytes,
  payload : Bytes,
) -> Bytes {
  @protocol.encode_vi64(0x09UL) +
  @protocol.encode_vi64(track_alias) +
  @protocol.encode_vi64(group_id) +
  @protocol.encode_vi64(object_id) +
  @protocol.encode_vi64(properties.length().to_uint64()) +
  properties +
  payload
}

///|
fn mt_header(
  track_alias : UInt64,
  group_id : UInt64,
  mode : @protocol.SubgroupIdMode,
  publisher_priority : Byte?,
  end_of_group : Bool,
  has_properties : Bool,
) -> @protocol.SubgroupHeader {
  {
    track_alias,
    group_id,
    subgroup_id_mode: mode,
    publisher_priority,
    end_of_group,
    first_object: true,
    has_properties,
  }
}

///|
fn mt_raw_subgroup_frame(
  object_id : UInt64,
  properties : Bytes,
  payload : Bytes,
) -> Bytes {
  @protocol.encode_vi64(object_id) +
  @protocol.encode_vi64(properties.length().to_uint64()) +
  properties +
  @protocol.encode_vi64(payload.length().to_uint64()) +
  payload
}

///|
fn mt_raw_fetch_frame(
  group_id : UInt64,
  object_id : UInt64,
  priority : Byte,
  properties : Bytes,
  payload : Bytes,
) -> Bytes {
  @protocol.encode_vi64(0x3cUL) +
  @protocol.encode_vi64(group_id) +
  @protocol.encode_vi64(object_id) +
  @protocol.encode_vi64(priority.to_uint64()) +
  @protocol.encode_vi64(properties.length().to_uint64()) +
  properties +
  @protocol.encode_vi64(payload.length().to_uint64()) +
  payload
}

///|
fn mt_establish(
  session : Session,
  track : @protocol.TrackName,
  stream : Int64,
  track_alias : UInt64,
) -> RequestId {
  let (request_id, _) = session.subscribe_track(track).unwrap()
  ignore(session.take_notices())
  ignore(session.receive(StreamOpened(Request(request_id), StreamId(stream))))
  ignore(session.take_notices())
  ignore(
    session.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_subscribe_ok({
          track_alias,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  ignore(session.take_notices())
  request_id
}

///|
fn mt_has_object_notice(notices : Array[SessionNotice]) -> Bool {
  for notice in notices {
    if notice is Object(_) {
      return true
    }
  }
  false
}

///|
fn mt_has_datagram_notice(notices : Array[SessionNotice]) -> Bool {
  for notice in notices {
    if notice is Datagram(_) {
      return true
    }
  }
  false
}
