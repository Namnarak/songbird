use std::sync::Arc;

/// Receives the driver's mixed audio without requiring a Discord voice connection.
///
/// Frames are interleaved `f32` PCM at 48 kHz in 20 ms blocks. The callback runs on the
/// mixer thread; it must return quickly and must not block.
pub trait AudioTap: Send + Sync {
    /// Called once per mixed 20 ms frame. Silence frames are not delivered.
    ///
    /// `samples` is interleaved and its length is the frame count times `channels`.
    fn on_frame(&self, samples: &[f32], channels: u16);

    /// Whether a subscriber currently needs frames from this tap. When false,
    /// the mixer can take its normal zero-copy passthrough path.
    fn is_active(&self) -> bool {
        true
    }
}

impl<F> AudioTap for F
where
    F: Fn(&[f32], u16) + Send + Sync,
{
    fn on_frame(&self, samples: &[f32], channels: u16) {
        self(samples, channels);
    }
}

/// Shared handle installed with [`Driver::set_audio_tap`](super::Driver::set_audio_tap).
pub type AudioTapHandle = Arc<dyn AudioTap>;
