///|
/// SETUP is also the control stream's stream type.
pub let stream_type_setup : UInt64 = message_setup

///|
/// FETCH data streams start with the FETCH_HEADER type.
pub let stream_type_fetch_header : UInt64 = data_fetch_header

///|
/// Padding stream type (Draft 22 §11.5.1).
pub let stream_type_padding : UInt64 = padding_stream_type

///|
/// Whether a unidirectional stream type is a SUBGROUP_HEADER stream type.
pub fn is_subgroup_stream_type(stream_type : UInt64) -> Bool {
  stream_type >= stream_type_subgroup_base &&
  stream_type <= subgroup_stream_type_max &&
  (stream_type & stream_type_subgroup_base) != 0UL
}
