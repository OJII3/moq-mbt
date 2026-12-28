///|
/// Wire constants shared by the encoders, size measurement, scope tables, and
/// decoders. Keep each wire value defined here and reference it everywhere so
/// the two directions cannot drift apart.

///|
/// Control message types (Draft 22 §16.4).
let message_setup : UInt64 = 0x2f00

///|
let message_goaway : UInt64 = 0x10

///|
let message_subscribe : UInt64 = 0x03

///|
let message_subscribe_ok : UInt64 = 0x04

///|
let message_publish_state_notify : UInt64 = 0x22

///|
let message_publish : UInt64 = 0x1d

///|
let message_publish_done : UInt64 = 0x0b

///|
let message_fetch : UInt64 = 0x16

///|
let message_fetch_ok : UInt64 = 0x18

///|
let message_track_status : UInt64 = 0x0d

///|
let message_publish_namespace : UInt64 = 0x06

///|
let message_subscribe_namespace : UInt64 = 0x50

///|
let message_subscribe_tracks : UInt64 = 0x51

///|
let message_namespace : UInt64 = 0x08

///|
let message_namespace_done : UInt64 = 0x0e

///|
let message_publish_skipped : UInt64 = 0x0f

///|
let message_request_update : UInt64 = 0x02

///|
let message_request_ok : UInt64 = 0x07

///|
let message_request_error : UInt64 = 0x05

///|
/// Data stream type carried by the first vi64 on a FETCH data stream.
let data_fetch_header : UInt64 = 0x05

///|
/// SETUP option types (Draft 22 §9.1).
let setup_option_path_kind : UInt64 = 0x01

///|
let setup_option_auth_token_kind : UInt64 = 0x03

///|
let setup_option_max_auth_token_cache_size_kind : UInt64 = 0x04

///|
let setup_option_authority_kind : UInt64 = 0x05

///|
let setup_option_max_filter_ranges_kind : UInt64 = 0x06

///|
let setup_option_moqt_implementation_kind : UInt64 = 0x07

///|
let setup_option_max_request_updates_kind : UInt64 = 0x08

///|
/// Message Parameter types (Draft 22 §16.7).
let parameter_object_delivery_timeout : UInt64 = 0x02

///|
let parameter_authorization_token : UInt64 = 0x03

///|
let parameter_rendezvous_timeout : UInt64 = 0x04

///|
let parameter_subgroup_delivery_timeout : UInt64 = 0x06

///|
let parameter_expires : UInt64 = 0x08

///|
let parameter_largest_object : UInt64 = 0x09

///|
let parameter_fill_timeout : UInt64 = 0x0a

///|
let parameter_forward : UInt64 = 0x10

///|
let parameter_subscriber_priority : UInt64 = 0x20

///|
let parameter_location_filter : UInt64 = 0x21

///|
let parameter_group_order : UInt64 = 0x22

///|
let parameter_fill_parameters : UInt64 = 0x23

///|
let parameter_subgroup_filter : UInt64 = 0x25

///|
let parameter_object_id_filter : UInt64 = 0x26

///|
let parameter_priority_filter : UInt64 = 0x27

///|
let parameter_object_property_filter : UInt64 = 0x28

///|
let parameter_track_property_filter : UInt64 = 0x29

///|
let parameter_new_group_request : UInt64 = 0x32

///|
let parameter_track_namespace_prefix : UInt64 = 0x34

///|
let parameter_include_properties : UInt64 = 0x35

///|
/// Track Property types (Draft 22 §16.8). The timeout property types share
/// their numbers with the corresponding Message Parameter types.
let track_property_object_delivery_timeout_kind : UInt64 = 0x02

///|
let track_property_max_cache_duration_kind : UInt64 = 0x04

///|
let track_property_subgroup_delivery_timeout_kind : UInt64 = 0x06

///|
let track_property_default_publisher_priority_kind : UInt64 = 0x0e

///|
let track_property_dynamic_groups_kind : UInt64 = 0x30

///|
/// Parameter scope bits. A parameter kind is allowed in a message scope when
/// its metadata mask contains the scope's bit.
let scope_subscribe : UInt64 = 1UL << 0

///|
let scope_track_status : UInt64 = 1UL << 1

///|
let scope_publish : UInt64 = 1UL << 2

///|
let scope_subscribe_ok : UInt64 = 1UL << 3

///|
let scope_request_update : UInt64 = 1UL << 4

///|
let scope_fetch : UInt64 = 1UL << 5

///|
let scope_fetch_update : UInt64 = 1UL << 6

///|
let scope_fetch_ok : UInt64 = 1UL << 7

///|
let scope_namespace_request : UInt64 = 1UL << 8

///|
let scope_subscribe_tracks : UInt64 = 1UL << 9

///|
let scope_publish_state_notify : UInt64 = 1UL << 10

///|
let scope_fill_parameters : UInt64 = 1UL << 11

///|
let scope_request_ok_publish : UInt64 = 1UL << 12

///|
let scope_request_ok_request_update : UInt64 = 1UL << 13

///|
let scope_request_ok_fetch_update : UInt64 = 1UL << 14

///|
let scope_request_ok_track_status : UInt64 = 1UL << 15

///|
let scope_request_ok_namespace : UInt64 = 1UL << 16

///|
let scope_request_ok_subscribe_tracks : UInt64 = 1UL << 17

///|
/// Data stream types and flags.
let stream_type_subgroup_base : UInt64 = 0x10

///|
let subgroup_flag_has_properties : UInt64 = 0x01

///|
let subgroup_flag_end_of_group : UInt64 = 0x08

///|
let subgroup_flag_default_priority : UInt64 = 0x20

///|
let subgroup_flag_first_object : UInt64 = 0x40

///|
let subgroup_id_mode_shift : Int32 = 1

///|
let subgroup_id_mode_mask : UInt64 = 0x06

///|
let subgroup_id_mode_zero : UInt64 = 0

///|
let subgroup_id_mode_first_object : UInt64 = 1

///|
let subgroup_id_mode_explicit : UInt64 = 2

///|
let subgroup_id_mode_invalid : UInt64 = 3

///|
/// Object status values used by both subgroup streams and datagrams.
let object_status_normal : UInt64 = 0

///|
let object_status_end_of_group : UInt64 = 3

///|
let object_status_end_of_track : UInt64 = 4

///|
/// Object datagram flags (Draft 22 §10.3.2).
let datagram_flag_has_properties : UInt64 = 0x01

///|
let datagram_flag_end_of_group : UInt64 = 0x02

///|
let datagram_flag_zero_object_id : UInt64 = 0x04

///|
let datagram_flag_default_priority : UInt64 = 0x08

///|
let datagram_flag_has_status : UInt64 = 0x20

///|
/// Object datagram type with padding (Draft 22 §10.3.3).
let datagram_padding_type : UInt64 = 0x132b3e29

///|
/// Padding stream type (Draft 22 §11.5.1).
let padding_stream_type : UInt64 = 0x132b3e28

///|
let datagram_type_max : UInt64 = 0x2f

///|
let datagram_flag_reserved_mask : UInt64 = 0xd0

///|
/// FETCH data frame flags (Draft 22 §10.4.2).
let fetch_flag_subgroup_mode_mask : UInt64 = 0x03

///|
let fetch_flag_subgroup_mode_prior : UInt64 = 0x01

///|
let fetch_flag_subgroup_mode_prior_plus_one : UInt64 = 0x02

///|
let fetch_flag_subgroup_mode_explicit : UInt64 = 0x03

///|
let fetch_flag_object_delta : UInt64 = 0x04

///|
let fetch_flag_group_delta : UInt64 = 0x08

///|
let fetch_flag_priority : UInt64 = 0x10

///|
let fetch_flag_properties : UInt64 = 0x20

///|
let fetch_flag_datagram_forwarding : UInt64 = 0x40

///|
let fetch_flag_max_non_range_end : UInt64 = 0x7f

///|
let fetch_range_end_non_existent : UInt64 = 0x80

///|
let fetch_range_end_unknown : UInt64 = 0x100

///|
let fetch_range_end_timed_out : UInt64 = 0x200

///|
/// Largest value a vi64 can represent.
let max_vi64_value : UInt64 = 0xffffffffffffffffUL

///|
/// Largest subgroup stream type value with valid flag bits.
let subgroup_stream_type_max : UInt64 = 0x7f

///|
/// Limits and framing sizes.
let control_frame_length_bytes : Int32 = 2

///|
let max_control_frame_payload : Int32 = 65535

///|
let max_setup_option_data : UInt64 = 65535

///|
let max_goaway_uri : Int32 = 8192

///|
let max_reason_length : Int32 = 1024

///|
let max_track_namespace_fields : Int32 = 32

///|
let max_track_name_bytes : Int32 = 4096

///|
let max_track_property_blob : UInt64 = 65535

///|
/// REQUEST_ERROR error code that carries a Redirect field (Draft 22 §9.4).
let request_error_code_redirect : UInt64 = 0x34
