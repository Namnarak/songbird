mod source_jobs;

use self::source_jobs::SourceJobs;
use super::{
    frame_stream::FrameStream,
    state::{DecodeState, ReadyInput},
    util::copy_seek_to,
};

use crate::{
    driver::tasks::message::MixerInputResultMessage,
    input::{AudioStream, AudioStreamError, Compose, Input, LiveInput, Parsed},
    Config,
};
use flume::Sender;
use rusty_pool::ThreadPool;
use std::{
    fmt, io,
    result::Result as StdResult,
    sync::Arc,
    time::{Duration, Instant},
};
use symphonia_core::{
    errors::{Error as SymphError, Result as SymphResult},
    formats::{SeekMode, SeekTo, SeekedTo},
    io::MediaSource,
};
use tokio::runtime::Handle;

pub struct SeekParams {
    pub seek_time: SeekTo,
    // Not all of symphonia's formats bother to return SeekErrorKind::ForwardOnly.
    // So, we need *this* flag.
    pub backseek_needed: bool,
    pub initial_passthrough: bool,
}

#[derive(Clone)]
pub struct BlockyTaskPool {
    cpu_pool: ThreadPool,
    source_jobs: Arc<SourceJobs>,
    handle: Handle,
}

impl fmt::Debug for BlockyTaskPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlockyTaskPool").finish_non_exhaustive()
    }
}

impl BlockyTaskPool {
    #[cfg(test)]
    pub fn new(handle: Handle) -> Self {
        Self::with_limits(handle, 64, 64)
    }

    pub(crate) fn shared(handle: Handle) -> Self {
        let cores = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
        Self::with_limits(handle, cores.max(2), cores)
    }

    fn with_limits(handle: Handle, source_workers: usize, cpu_workers: usize) -> Self {
        Self {
            cpu_pool: ThreadPool::new(0, cpu_workers, Duration::from_secs(5)),
            source_jobs: SourceJobs::new(source_workers),
            handle,
        }
    }

    pub(crate) fn with_handle(mut self, handle: Handle) -> Self {
        self.handle = handle;
        self
    }

    pub(crate) fn execute_cpu(&self, job: impl FnOnce() + Send + 'static) {
        self.cpu_pool.execute(job);
    }

    pub(crate) fn execute_source(
        &self,
        deadline: Instant,
        job: impl FnOnce() + Send + 'static,
    ) -> bool {
        self.source_jobs.enqueue(deadline, job)
    }

    fn execute_input(
        &self,
        callback: Sender<MixerInputResultMessage>,
        job: impl FnOnce() + Send + 'static,
    ) {
        let overflow = callback.clone();
        if !self.execute_source(Instant::now(), move || {
            if !callback.is_disconnected() {
                crate::input::with_read_cancellation(move || callback.is_disconnected(), job);
            }
        }) {
            let error =
                AudioStreamError::Fail(Box::new(io::Error::other("audio source queue is full")));
            drop(overflow.try_send(MixerInputResultMessage::CreateErr(error.into())));
        }
    }

    #[cfg(test)]
    pub fn execute_job<F: FnOnce() + Send + 'static>(&self, job: F) {
        assert!(self.execute_source(Instant::now(), job));
    }

    pub fn preload_parsed(
        &self,
        config: Arc<Config>,
        callback: Sender<MixerInputResultMessage>,
        parsed: Parsed,
        rec: Option<Box<dyn Compose>>,
        initial_passthrough: bool,
    ) {
        let pool_clone = self.clone();
        self.execute_input(callback.clone(), move || {
            if let Some(ready) =
                into_ready_input(&pool_clone, parsed, &config, initial_passthrough, &callback)
            {
                drop(callback.send(MixerInputResultMessage::Built(ready, rec)));
            }
        });
    }

    pub fn create(
        &self,
        callback: Sender<MixerInputResultMessage>,
        input: Input,
        seek_time: Option<SeekTo>,
        config: Arc<Config>,
        initial_passthrough: bool,
    ) {
        // Moves an Input from Lazy -> Live.
        // We either do this on this pool, or move it to the tokio executor as the source requires.
        // This takes a seek_time to pass on and execute *after* parsing (i.e., back-seek on
        // read-only stream).
        match input {
            Input::Lazy(mut lazy) => {
                let far_pool = self.clone();
                if lazy.should_create_async() {
                    let target_time = lazy
                        .supports_time_recreate()
                        .then(|| seek_time.as_ref().and_then(seek_to_duration))
                        .flatten();
                    self.handle.spawn(async move {
                        let out = match target_time {
                            Some(offset) => lazy.create_at_async(offset).await,
                            None => lazy.create_async().await,
                        };
                        far_pool.send_to_parse(
                            out,
                            lazy,
                            callback,
                            seek_time,
                            config,
                            initial_passthrough,
                        );
                    });
                } else {
                    self.execute_input(callback.clone(), move || {
                        let out = lazy.create();
                        far_pool.send_to_parse(
                            out,
                            lazy,
                            callback,
                            seek_time,
                            config,
                            initial_passthrough,
                        );
                    });
                }
            },
            Input::Live(live, maybe_create) => self.parse(
                config,
                callback,
                live,
                maybe_create,
                seek_time,
                initial_passthrough,
            ),
        }
    }

    pub fn send_to_parse(
        &self,
        create_res: StdResult<AudioStream<Box<dyn MediaSource>>, AudioStreamError>,
        rec: Box<dyn Compose>,
        callback: Sender<MixerInputResultMessage>,
        seek_time: Option<SeekTo>,
        config: Arc<Config>,
        initial_passthrough: bool,
    ) {
        match create_res {
            Ok(o) => {
                self.parse(
                    config,
                    callback,
                    LiveInput::Raw(o),
                    Some(rec),
                    seek_time,
                    initial_passthrough,
                );
            },
            Err(e) => {
                drop(callback.send(MixerInputResultMessage::CreateErr(e.into())));
            },
        }
    }

    pub fn parse(
        &self,
        config: Arc<Config>,
        callback: Sender<MixerInputResultMessage>,
        input: LiveInput,
        rec: Option<Box<dyn Compose>>,
        seek_time: Option<SeekTo>,
        initial_passthrough: bool,
    ) {
        let pool_clone = self.clone();

        self.execute_input(callback.clone(), move || {
            match input.promote(config.codec_registry, config.format_registry) {
                Ok(LiveInput::Parsed(parsed)) => match seek_time {
                    // If seek time is zero, then wipe it out.
                    // Some formats (MKV) make SeekTo(0) require a backseek to realign with the
                    // current page.
                    Some(seek_time) if !super::util::seek_to_is_zero(&seek_time) => {
                        pool_clone.seek(
                            callback,
                            parsed,
                            rec,
                            SeekParams {
                                seek_time,
                                backseek_needed: false,
                                initial_passthrough,
                            },
                            config,
                        );
                    },
                    _ => {
                        if let Some(ready) = into_ready_input(
                            &pool_clone,
                            parsed,
                            &config,
                            initial_passthrough,
                            &callback,
                        ) {
                            drop(callback.send(MixerInputResultMessage::Built(ready, rec)));
                        }
                    },
                },
                Ok(_) => unreachable!(),
                Err(e) => {
                    drop(callback.send(MixerInputResultMessage::ParseErr(e.into())));
                },
            }
        });
    }

    pub fn seek(
        &self,
        callback: Sender<MixerInputResultMessage>,
        mut input: Parsed,
        rec: Option<Box<dyn Compose>>,
        params: SeekParams,
        config: Arc<Config>,
    ) {
        let SeekParams {
            seek_time,
            backseek_needed,
            initial_passthrough,
        } = params;
        let pool_clone = self.clone();

        self.execute_input(callback.clone(), move || match rec {
            Some(rec) if (!input.supports_backseek) && backseek_needed => {
                pool_clone.create(
                    callback,
                    Input::Lazy(rec),
                    Some(seek_time),
                    config,
                    initial_passthrough,
                );
            },
            _ => {
                let use_packet_seek = !input.supports_backseek
                    && rec.as_ref().is_some_and(|r| r.supports_time_recreate());
                let seek_result = if use_packet_seek {
                    seek_forward_packets(&mut input, &seek_time)
                } else {
                    input
                        .format
                        .seek(SeekMode::Coarse, copy_seek_to(&seek_time))
                };
                input.decoder.reset();
                if let Some(ready) =
                    into_ready_input(&pool_clone, input, &config, initial_passthrough, &callback)
                {
                    drop(callback.send(MixerInputResultMessage::Seek(
                        ready,
                        rec,
                        seek_result.map_err(Arc::new),
                    )));
                }
            },
        });
    }
}

fn into_ready_input(
    pool: &BlockyTaskPool,
    parsed: Parsed,
    config: &Config,
    initial_passthrough: bool,
    callback: &Sender<MixerInputResultMessage>,
) -> Option<ReadyInput> {
    if config.async_frame_buffering {
        FrameStream::preload_from_parsed(
            pool,
            parsed,
            DecodeState::default(),
            config.frame_buffer_duration,
            config.mix_mode.channels(),
            initial_passthrough,
            || callback.is_disconnected(),
        )
        .map(|s| ReadyInput::Async(Box::new(s)))
    } else {
        Some(ReadyInput::Sync(Box::new(parsed)))
    }
}

fn seek_forward_packets(input: &mut Parsed, seek_time: &SeekTo) -> SymphResult<SeekedTo> {
    let track_id = input.track_id;
    let time_base = input
        .decoder
        .codec_params()
        .time_base
        .ok_or(SymphError::SeekError(
            symphonia_core::errors::SeekErrorKind::Unseekable,
        ))?;
    let required_ts = match *seek_time {
        SeekTo::Time { time, .. } => time_base.calc_timestamp(time),
        SeekTo::TimeStamp { ts, .. } => ts,
    };
    loop {
        match input.next_packet() {
            Ok(pkt) => {
                if pkt.track_id() == track_id && pkt.ts() >= required_ts {
                    let actual_ts = pkt.ts();
                    input.pending_packet = Some(pkt);
                    return Ok(SeekedTo {
                        track_id,
                        required_ts,
                        actual_ts,
                    });
                }
            },
            Err(SymphError::IoError(err)) if err.kind() == std::io::ErrorKind::UnexpectedEof => {
                return Err(SymphError::SeekError(
                    symphonia_core::errors::SeekErrorKind::OutOfRange,
                ));
            },
            Err(err) => return Err(err),
        }
    }
}

fn seek_to_duration(seek_time: &SeekTo) -> Option<Duration> {
    match seek_time {
        SeekTo::Time { time, .. } if !super::util::seek_to_is_zero(seek_time) => {
            let secs = time.seconds as f64 + time.frac;
            (secs > 0.0 && secs.is_finite()).then(|| Duration::from_secs_f64(secs))
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    #[tokio::test]
    async fn healthy_source_progresses_while_all_regular_workers_wait_for_media() {
        use crate::input::{AsyncAdapterStream, AsyncReadOnlySource};
        use std::io::Read;

        let pool = BlockyTaskPool::with_limits(Handle::current(), 2, 1);
        let (started, ready) = flume::bounded(2);
        let mut writers = Vec::new();
        for _ in 0..2 {
            let (reader, writer) = tokio::io::duplex(8);
            writers.push(writer);
            let mut source = AsyncAdapterStream::new(Box::new(AsyncReadOnlySource::new(reader)), 8);
            let started = started.clone();
            pool.execute_source(Instant::now(), move || {
                started.send(()).unwrap();
                let _ = source.read(&mut [0; 1]);
            });
        }
        for _ in 0..2 {
            tokio::time::timeout(Duration::from_secs(1), ready.recv_async())
                .await
                .unwrap()
                .unwrap();
        }

        let (sent, received) = flume::bounded(1);
        pool.execute_source(Instant::now(), move || sent.send(()).unwrap());
        let result = tokio::time::timeout(Duration::from_millis(500), received.recv_async()).await;
        assert!(
            matches!(result, Ok(Ok(()))),
            "healthy work waited for unrelated async reads"
        );

        let (reader, mut writer) = tokio::io::duplex(8);
        let mut source = AsyncAdapterStream::new(Box::new(AsyncReadOnlySource::new(reader)), 8);
        let (sent, received) = flume::bounded(1);
        assert!(pool.execute_source(Instant::now(), move || {
            sent.send(source.read(&mut [0; 1])).unwrap();
        }));
        use tokio::io::AsyncWriteExt;
        tokio::time::sleep(Duration::from_millis(350)).await;
        writer.write_all(&[1]).await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(1), received.recv_async()).await;
        assert_eq!(result.unwrap().unwrap().unwrap(), 1);
    }

    #[tokio::test]
    async fn saturated_read_timeout_reports_track_error() {
        use crate::{
            constants::{MONO_FRAME_SIZE, STEREO_FRAME_SIZE, VOICE_PACKET_MAX},
            driver::tasks::mixer::{MixType, Mixer},
            input::{
                codecs::{get_codec_registry, get_probe},
                AsyncAdapterStream, AsyncReadOnlySource, RawAdapter,
            },
            tracks::{PlayError, PlayMode, Track},
        };
        use std::io::Read;
        use symphonia_core::audio::Signal;
        use tokio::io::AsyncWriteExt;

        let handle = Handle::current();
        let pool = BlockyTaskPool::with_limits(handle.clone(), 1, 1);
        let (reader, _guard) = tokio::io::duplex(8);
        let mut stalled = AsyncAdapterStream::new(Box::new(AsyncReadOnlySource::new(reader)), 8);
        pool.execute_job(move || {
            let _ = stalled.read(&mut [0]);
        });

        let pcm = [0_u8; STEREO_FRAME_SIZE * std::mem::size_of::<f32>()];
        let (reader, mut writer) = tokio::io::duplex(pcm.len());
        writer.write_all(&pcm).await.unwrap();
        let source = AsyncAdapterStream::new(Box::new(AsyncReadOnlySource::new(reader)), pcm.len());
        let (tx, rx) = flume::bounded(1);
        pool.execute_job(move || {
            let _runtime = handle.enter();
            let (mut mixer, _listeners) = Mixer::mock(handle.clone(), false);
            let Input::Live(live, _) = Input::from(RawAdapter::new(source, 48_000, 2)) else {
                unreachable!()
            };
            let parsed = live.promote(get_codec_registry(), get_probe()).unwrap();
            let (_, ctx) = Track::from(Input::Live(parsed, None)).into_context();
            mixer.add_track(ctx).unwrap();
            let mut packet = [0; VOICE_PACKET_MAX];
            mixer.symph_mix.render_silence(None);
            assert_eq!(
                mixer.mix_tracks(&mut packet),
                MixType::MixedPcm(MONO_FRAME_SIZE)
            );
            assert!(matches!(mixer.tracks[0].playing, PlayMode::Play));
            let start = Instant::now();
            mixer.mix_tracks(&mut packet);
            tx.send((start.elapsed(), mixer.tracks[0].playing.clone()))
                .unwrap();
        });

        let (elapsed, mode) = tokio::time::timeout(Duration::from_secs(18), rx.recv_async())
            .await
            .unwrap()
            .unwrap();
        assert!(elapsed >= Duration::from_secs(15));
        let PlayMode::Errored(PlayError::Decode(err)) = mode else {
            panic!("saturated read returned {mode:?} after {elapsed:?}")
        };
        assert!(
            matches!(err.as_ref(), SymphError::IoError(e) if e.kind() == io::ErrorKind::TimedOut)
        );
    }

    #[test]
    fn forward_seek_preserves_the_last_packet() {
        use crate::{
            constants::MONO_FRAME_SIZE,
            driver::tasks::mixer::{MixStatus, MixType},
            input::{
                codecs::{get_codec_registry, get_probe},
                RawAdapter,
            },
        };
        use symphonia_core::{
            audio::{AudioBuffer, Layout, Signal, SignalSpec},
            io::ReadOnlySource,
        };

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let pool = BlockyTaskPool::new(runtime.handle().clone());
        let pcm = [0.0_f32, 0.5]
            .into_iter()
            .flat_map(|s| s.to_le_bytes().repeat(MONO_FRAME_SIZE))
            .collect::<Vec<_>>();
        let source = ReadOnlySource::new(io::Cursor::new(pcm));
        let Input::Live(live, _) = Input::from(RawAdapter::new(source, 48_000, 1)) else {
            unreachable!()
        };
        let LiveInput::Parsed(mut parsed) =
            live.promote(get_codec_registry(), get_probe()).unwrap()
        else {
            unreachable!()
        };
        assert!(!parsed.supports_backseek);
        let target = SeekTo::TimeStamp {
            ts: 960,
            track_id: parsed.track_id,
        };
        let seeked = seek_forward_packets(&mut parsed, &target).unwrap();
        assert_eq!(seeked.actual_ts, 960);
        parsed.decoder.reset();

        let mut stream = FrameStream::preload_from_parsed(
            &pool,
            parsed,
            DecodeState::default(),
            Duration::from_millis(100),
            1,
            false,
            || false,
        )
        .unwrap();
        let spec = SignalSpec::new_with_layout(48_000, Layout::Mono);
        let mut mixed = AudioBuffer::new(MONO_FRAME_SIZE as u64, spec);
        mixed.render_silence(None);
        let (kind, status) = stream.try_pull(&pool, false, &mut mixed, 1.0, None);
        assert_eq!(kind, MixType::MixedPcm(MONO_FRAME_SIZE));
        assert!(matches!(status, MixStatus::Live));
        assert!((mixed.chan(0)[0] - 0.5).abs() < f32::EPSILON);
        assert!(matches!(
            stream.try_pull(&pool, false, &mut mixed, 1.0, None).1,
            MixStatus::Ended
        ));
    }

    #[test]
    fn refills_with_earlier_deadlines_run_first() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let pool = BlockyTaskPool::with_limits(runtime.handle().clone(), 1, 1);
        let gate = Arc::new(Barrier::new(2));
        let worker = Arc::clone(&gate);
        pool.execute_job(move || {
            worker.wait();
        });
        let (tx, rx) = flume::bounded(3);
        let now = Instant::now();
        for n in [3u64, 1, 2] {
            let tx = tx.clone();
            pool.execute_source(now + Duration::from_secs(n), move || {
                tx.send(n).unwrap();
            });
        }
        gate.wait();
        assert_eq!(rx.recv_timeout(Duration::from_secs(1)).unwrap(), 1);
        assert_eq!(rx.recv_timeout(Duration::from_secs(1)).unwrap(), 2);
        assert_eq!(rx.recv_timeout(Duration::from_secs(1)).unwrap(), 3);
    }
}
