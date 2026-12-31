use super::*;
use std::num::NonZeroU16;

#[tokio::test]
async fn phase1_packet_is_suppressed_until_dave_can_encrypt() {
    let (mut mixer, _listeners) = Mixer::mock_with_config(Handle::current(), Config::default());
    let mut packet = [0; VOICE_PACKET_MAX];
    mixer.symph_mix.render_silence(None);
    for channel in 0..2 {
        for sample in mixer.symph_mix.chan_mut(channel).iter_mut().step_by(2) {
            *sample = 0.25;
        }
    }
    mixer.sample_buffer.copy_interleaved_typed(&mixer.symph_mix);

    let conn = mixer.conn_active.as_ref().unwrap();
    let version = Arc::clone(&conn.dave_protocol_version);
    let session = Arc::clone(&conn.dave_session);
    version.store(0, Ordering::Release);
    let frame = MixType::MixedPcm(MONO_FRAME_SIZE);
    assert!(
        mixer
            .prep_packet(frame, &mut packet, protect_dave_payload)
            .unwrap()
            > 0
    );

    version.store(davey::DAVE_PROTOCOL_VERSION, Ordering::Release);
    let protocol = NonZeroU16::new(davey::DAVE_PROTOCOL_VERSION).unwrap();
    let unready = davey::DaveSession::new(protocol, 1, 2, None).unwrap();
    assert!(!unready.can_encrypt());
    for next in [Some(unready), None] {
        *session.write().unwrap() = next;
        assert_eq!(
            mixer
                .prep_packet(frame, &mut packet, protect_dave_payload)
                .unwrap(),
            0
        );
    }
}
