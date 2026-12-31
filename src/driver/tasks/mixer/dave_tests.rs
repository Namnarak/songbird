use super::*;
use std::num::NonZeroU16;

fn mixer_with_pcm() -> Mixer {
    let (mut mixer, _listeners) = Mixer::mock_with_config(Handle::current(), Config::default());
    mixer.symph_mix.render_silence(None);
    for channel in 0..2 {
        for sample in mixer.symph_mix.chan_mut(channel).iter_mut().step_by(2) {
            *sample = 0.25;
        }
    }
    mixer.sample_buffer.copy_interleaved_typed(&mixer.symph_mix);
    mixer
}

#[tokio::test]
async fn phase1_packet_is_suppressed_until_dave_can_encrypt() {
    let mut mixer = mixer_with_pcm();
    let mut packet = [0; VOICE_PACKET_MAX];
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

#[tokio::test]
async fn phase1_audio_is_sent_when_the_media_gate_opens() {
    let mut mixer = mixer_with_pcm();
    let receiver = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let conn = mixer.conn_active.as_ref().unwrap();
    conn.udp_tx.connect(receiver.local_addr().unwrap()).unwrap();
    let version = Arc::clone(&conn.dave_protocol_version);
    let mut packet = [0; VOICE_PACKET_MAX];
    let mut wire_packet = [0; VOICE_PACKET_MAX];
    let frame = MixType::MixedPcm(MONO_FRAME_SIZE);
    let deadline = Duration::from_secs(1);

    let len = mixer
        .prep_packet(frame, &mut packet, protect_dave_payload)
        .unwrap();
    assert!(len > RtpPacket::minimum_packet_size());
    assert!(mixer.send_packet(&packet[..len]).unwrap());
    let read = tokio::time::timeout(deadline, receiver.recv(&mut wire_packet)).await;
    assert_eq!(read.unwrap().unwrap(), len);

    version.store(davey::DAVE_PROTOCOL_VERSION, Ordering::Release);
    let len = mixer
        .prep_packet(frame, &mut packet, protect_dave_payload)
        .unwrap();
    assert_eq!(len, 0);

    let ready_seal = |_: &MixerConnection, _: &mut [u8], opus_len| Ok(Some(opus_len));
    let len = mixer.prep_packet(frame, &mut packet, ready_seal).unwrap();
    assert!(len > RtpPacket::minimum_packet_size());
    assert!(mixer.send_packet(&packet[..len]).unwrap());
    let read = tokio::time::timeout(deadline, receiver.recv(&mut wire_packet)).await;
    assert_eq!(read.unwrap().unwrap(), len);
}
