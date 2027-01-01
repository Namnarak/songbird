use super::*;
use crate::input::{
    codecs::{get_codec_registry, get_probe},
    LiveInput,
};

fn parsed(bytes: Vec<u8>) -> Parsed {
    let Input::Live(input, _) = Input::from(bytes) else {
        panic!()
    };
    let LiveInput::Parsed(parsed) = input.promote(get_codec_registry(), get_probe()).unwrap()
    else {
        panic!()
    };
    parsed
}

fn mix_once(mut input: Parsed, slot: Option<&mut [u8]>) -> (MixType, MixStatus) {
    let spec = SignalSpec::new_with_layout(48_000, Layout::Stereo);
    let mut mixed = AudioBuffer::new(MONO_FRAME_SIZE as u64, spec);
    let mut scratch = AudioBuffer::new(MONO_FRAME_SIZE as u64, spec);
    mixed.render_silence(None);
    mix_symph_indiv(
        &mut mixed,
        &mut scratch,
        &mut input,
        &mut DecodeState::default(),
        1.0,
        slot,
    )
}

fn aac(bad: usize, good: usize) -> Parsed {
    // Silent stereo AAC-LC frame with a switchable ICS reserved bit.
    let frame = [
        0xff, 0xf1, 0x4c, 0x80, 0x01, 0xbf, 0xfc, 0x21, 0x10, 0, 0, 0, 0x1c,
    ];
    let mut damaged = frame;
    damaged[8] |= 0x80;
    let mut bytes = damaged.repeat(bad);
    bytes.extend(frame.repeat(good));
    parsed(bytes)
}

#[test]
fn isolated_aac_reserved_bit_recovers() {
    let mut verify = aac(1, 3);
    let pkt = verify.format.next_packet().unwrap();
    assert!(matches!(
        verify.decoder.decode(&pkt),
        Err(symphonia_core::errors::Error::DecodeError(
            "aac: ics reserved bit set"
        ))
    ));
    let (kind, status) = mix_once(aac(1, 3), None);
    assert!(matches!(status, MixStatus::Live));
    assert_eq!(kind, MixType::MixedPcm(MONO_FRAME_SIZE));
}

#[test]
fn persistent_aac_damage_stops() {
    let mut last = aac(2, 0);
    last.format.next_packet().unwrap();
    assert!(matches!(mix_once(last, None).1, MixStatus::Errored(_)));
    for (bad, good) in [(8, 3), (2, 0)] {
        assert!(matches!(
            mix_once(aac(bad, good), None).1,
            MixStatus::Errored(_)
        ));
    }
}

fn opus(toc: u8) -> Parsed {
    let meta = br#"{"dca":{"version":1,"tool":{"name":"test","version":"1"}},"opus":{"mode":"audio","sample_rate":48000,"frame_size":960,"vbr":true,"channels":2}}"#;
    let mut bytes = b"DCA1".to_vec();
    bytes.extend(u32::try_from(meta.len()).unwrap().to_le_bytes());
    bytes.extend(meta);
    bytes.extend([3, 0, toc, 0xff, 0xfe]);
    parsed(bytes)
}

#[test]
fn short_opus_never_passes_through() {
    let mut slot = [0; 128];
    assert_eq!(
        mix_once(opus(0xf8), Some(&mut slot)).0,
        MixType::Passthrough(3)
    );
    let (kind, status) = mix_once(opus(0xf0), Some(&mut slot));
    assert_eq!(kind, MixType::MixedPcm(MONO_FRAME_SIZE / 2));
    assert!(matches!(status, MixStatus::Ended));
}

#[test]
fn twenty_ms_opus_must_fit_before_copy() {
    let mut slot = [0; 2];
    assert!(!matches!(
        mix_once(opus(0xf8), Some(&mut slot)).0,
        MixType::Passthrough(_)
    ));
    assert_eq!(slot, [0; 2]);
}
