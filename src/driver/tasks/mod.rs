#![allow(missing_docs)]

pub(crate) mod disposal;
pub mod error;
mod events;
pub mod message;
pub mod mixer;
#[cfg(feature = "receive")]
pub(crate) mod udp_rx;
pub(crate) mod ws;

use super::connection::{error::Error as ConnectionError, Connection};
use crate::{
    driver::DriverTelemetry,
    events::{
        context_data::{DisconnectKind, DisconnectReason},
        internal_data::{InternalConnect, InternalDisconnect},
        CoreContext,
    },
    Config, ConnectionInfo, FloatDuration,
};
use flume::{Receiver, Sender};
use message::*;
use std::sync::{atomic::Ordering, Arc};
use tokio::{spawn, task::JoinHandle, time::sleep as tsleep};
use tracing::{debug, instrument, trace};

pub(crate) fn start(
    config: Config,
    rx: Receiver<CoreMessage>,
    tx: Sender<CoreMessage>,
    telemetry: Arc<DriverTelemetry>,
) {
    spawn(async move {
        trace!("Driver started.");
        runner(config, rx, tx, telemetry).await;
        trace!("Driver finished.");
    });
}

fn start_internals(core: Sender<CoreMessage>, config: &Config) -> Interconnect {
    let (evt_tx, evt_rx) = flume::unbounded();
    let (mix_tx, mix_rx) = flume::unbounded();

    spawn(async move {
        trace!("Event processor started.");
        events::runner(evt_rx).await;
        trace!("Event processor finished.");
    });

    let ic = Interconnect {
        core,
        events: evt_tx,
        mixer: mix_tx,
    };

    config.get_scheduler().new_mixer(config, ic.clone(), mix_rx);
    ic
}

#[instrument(skip(rx, tx, telemetry))]
async fn runner(
    config: Config,
    rx: Receiver<CoreMessage>,
    tx: Sender<CoreMessage>,
    telemetry: Arc<DriverTelemetry>,
) {
    let interconnect = start_internals(tx, &config);
    run_messages(config, rx, interconnect, telemetry, None).await;
}

async fn run_messages(
    mut config: Config,
    rx: Receiver<CoreMessage>,
    mut interconnect: Interconnect,
    telemetry: Arc<DriverTelemetry>,
    mut connection: Option<Connection>,
) {
    let mut next_config: Option<Config> = None;
    let mut retrying = None;
    let mut attempt_idx = 0;

    while let Ok(msg) = rx.recv_async().await {
        match msg {
            CoreMessage::ConnectWithResult(info, tx) => {
                config = if let Some(new_config) = next_config.take() {
                    drop(
                        interconnect
                            .mixer
                            .send(MixerMessage::SetConfig(new_config.clone())),
                    );
                    new_config
                } else {
                    config
                };

                if connection.as_ref().is_none_or(|conn| conn.info != info) {
                    discard_retry(&mut retrying);
                    if let Some(conn) = connection.take() {
                        retire_connection(&conn, &interconnect, &telemetry).await;
                    }
                    // Only *actually* reconnect if the conn info changed, or we don't have an
                    // active connection.
                    // This allows the gateway component to keep sending join requests independent
                    // of driver failures.
                    connection = ConnectionRetryData::connect(tx, info, &mut attempt_idx)
                        .attempt(&mut retrying, &interconnect, &config, &telemetry)
                        .await;
                } else {
                    // No reconnection was attempted as there's a valid, identical connection;
                    // tell the outside listener that the operation was a success.
                    drop(tx.send(Ok(())));
                }
            },
            CoreMessage::RetryConnect(retry_idx) => {
                debug!("Retrying idx: {} (vs. {})", retry_idx, attempt_idx);
                if retry_idx == attempt_idx {
                    if let Some(progress) = retrying.take() {
                        connection = progress
                            .attempt(&mut retrying, &interconnect, &config, &telemetry)
                            .await;
                    }
                }
            },
            CoreMessage::Disconnect => {
                attempt_idx = attempt_idx.wrapping_add(1);
                discard_retry(&mut retrying);
                let last_conn = connection.take();
                detach_mixer(&interconnect, &telemetry);

                if let Some(conn) = last_conn {
                    close_ws(&conn).await;
                    telemetry.reset_connection();
                    drop(interconnect.events.send(EventMessage::FireCoreEvent(
                        CoreContext::DriverDisconnect(InternalDisconnect {
                            kind: DisconnectKind::Runtime,
                            reason: Some(DisconnectReason::Requested),
                            info: conn.info.clone(),
                        }),
                    )));
                }
            },
            CoreMessage::SignalWsClosure(ws_idx, ws_info, mut reason) => {
                // if idx is not a match, quash reason
                // (i.e., prevent users from mistakenly trying to reconnect for an *old* dead conn).
                // if it *is* a match, the conn needs to die!
                // (as the WS channel has truly given up the ghost).
                let conn = if ws_idx == attempt_idx {
                    attempt_idx = attempt_idx.wrapping_add(1);
                    discard_retry(&mut retrying);
                    detach_mixer(&interconnect, &telemetry);
                    connection.take()
                } else {
                    reason = None;
                    None
                };

                // Conn may have been unset earlier (i.e., in a deliberate disconnect).
                // If so, do not repropagate/repeat the disconnect event.
                if conn.is_some() {
                    drop(interconnect.events.send(EventMessage::FireCoreEvent(
                        CoreContext::DriverDisconnect(InternalDisconnect {
                            kind: DisconnectKind::Runtime,
                            reason,
                            info: ws_info,
                        }),
                    )));
                }
            },
            CoreMessage::SetTrack(s) => {
                drop(interconnect.mixer.send(MixerMessage::SetTrack(s)));
            },
            CoreMessage::AddTrack(s) => {
                drop(interconnect.mixer.send(MixerMessage::AddTrack(s)));
            },
            CoreMessage::Crossfade(s, spec) => {
                drop(interconnect.mixer.send(MixerMessage::Crossfade(s, spec)));
            },
            CoreMessage::SetCrossfadeVolume(v) => {
                drop(interconnect.mixer.send(MixerMessage::SetCrossfadeVolume(v)));
            },
            CoreMessage::SetBitrate(b) => {
                drop(interconnect.mixer.send(MixerMessage::SetBitrate(b)));
            },
            CoreMessage::SetFilters(filters) => {
                drop(interconnect.mixer.send(MixerMessage::SetFilters(filters)));
            },
            CoreMessage::SetConfig(mut new_config) => {
                next_config = Some(new_config.clone());

                new_config.make_safe(&config, connection.is_some());

                drop(interconnect.mixer.send(MixerMessage::SetConfig(new_config)));
            },
            CoreMessage::AddEvent(evt) => {
                drop(interconnect.events.send(EventMessage::AddGlobalEvent(evt)));
            },
            CoreMessage::RemoveGlobalEvents => {
                drop(interconnect.events.send(EventMessage::RemoveGlobalEvents));
            },
            CoreMessage::Mute(m) => {
                drop(interconnect.mixer.send(MixerMessage::SetMute(m)));
            },
            CoreMessage::Reconnect(idx) if idx == attempt_idx => {
                if let Some(mut conn) = connection.take() {
                    telemetry.reconnects.fetch_add(1, Ordering::Relaxed);
                    // try once: if interconnect, try again.
                    // if still issue, full connect.
                    let info = conn.info.clone();

                    let resumed = match conn.reconnect(&config).await {
                        Ok(()) => true,
                        Err(ConnectionError::InterconnectFailure(_)) => {
                            interconnect.restart_volatile_internals();

                            conn.reconnect(&config).await.is_ok()
                        },
                        _ => false,
                    };

                    if resumed {
                        drop(interconnect.events.send(EventMessage::FireCoreEvent(
                            CoreContext::DriverReconnect(InternalConnect {
                                info,
                                ssrc: conn.ssrc,
                            }),
                        )));
                        connection = Some(conn);
                    } else {
                        retire_connection(&conn, &interconnect, &telemetry).await;
                        connection = ConnectionRetryData::reconnect(info, &mut attempt_idx)
                            .attempt(&mut retrying, &interconnect, &config, &telemetry)
                            .await;
                    }
                }
            },
            CoreMessage::FullReconnect(idx) if idx == attempt_idx => {
                if let Some(conn) = connection.take() {
                    telemetry.reconnects.fetch_add(1, Ordering::Relaxed);
                    let info = conn.info.clone();
                    retire_connection(&conn, &interconnect, &telemetry).await;
                    connection = ConnectionRetryData::reconnect(info, &mut attempt_idx)
                        .attempt(&mut retrying, &interconnect, &config, &telemetry)
                        .await;
                }
            },
            CoreMessage::Reconnect(_) | CoreMessage::FullReconnect(_) => {},
            CoreMessage::RebuildInterconnect => {
                interconnect.restart_volatile_internals();
            },
            CoreMessage::Poison => {
                if let Some(conn) = connection.take() {
                    retire_connection(&conn, &interconnect, &telemetry).await;
                }
                break;
            },
        }
    }

    discard_retry(&mut retrying);
    trace!("Main thread exited");
    interconnect.poison_all();
}

async fn close_ws(conn: &Connection) {
    let (ack_tx, ack_rx) = flume::bounded(1);
    if conn.ws.send(WsMessage::Close(ack_tx)).is_ok() {
        let _ =
            tokio::time::timeout(std::time::Duration::from_millis(250), ack_rx.recv_async()).await;
    }
    conn.ws_task.abort();
}

fn detach_mixer(interconnect: &Interconnect, telemetry: &DriverTelemetry) {
    telemetry.reset_connection();
    drop(interconnect.mixer.send(MixerMessage::DropConn));
    drop(interconnect.mixer.send(MixerMessage::RebuildEncoder));
}

async fn retire_connection(
    conn: &Connection,
    interconnect: &Interconnect,
    telemetry: &DriverTelemetry,
) {
    detach_mixer(interconnect, telemetry);
    close_ws(conn).await;
    telemetry.reset_connection();
}

fn discard_retry(retrying: &mut Option<ConnectionRetryData>) {
    if let Some(retry) = retrying.take() {
        if let Some(timer) = retry.timer {
            timer.abort();
        }
        if let ConnectionFlavour::Connect(result) = retry.flavour {
            drop(result.send(Err(ConnectionError::AttemptDiscarded)));
        }
    }
}

struct ConnectionRetryData {
    flavour: ConnectionFlavour,
    attempts: u8,
    last_wait: Option<FloatDuration>,
    info: ConnectionInfo,
    idx: usize,
    timer: Option<JoinHandle<()>>,
}

impl ConnectionRetryData {
    fn connect(
        tx: Sender<Result<(), ConnectionError>>,
        info: ConnectionInfo,
        idx_src: &mut usize,
    ) -> Self {
        Self::base(ConnectionFlavour::Connect(tx), info, idx_src)
    }

    fn reconnect(info: ConnectionInfo, idx_src: &mut usize) -> Self {
        Self::base(ConnectionFlavour::Reconnect, info, idx_src)
    }

    fn base(flavour: ConnectionFlavour, info: ConnectionInfo, idx_src: &mut usize) -> Self {
        *idx_src = idx_src.wrapping_add(1);

        Self {
            flavour,
            attempts: 0,
            last_wait: None,
            info,
            idx: *idx_src,
            timer: None,
        }
    }

    async fn attempt(
        mut self,
        attempt_slot: &mut Option<Self>,
        interconnect: &Interconnect,
        config: &Config,
        telemetry: &Arc<DriverTelemetry>,
    ) -> Option<Connection> {
        match Connection::new(
            self.info.clone(),
            interconnect,
            config,
            self.idx,
            telemetry.clone(),
        )
        .await
        {
            Ok(connection) => {
                match self.flavour {
                    ConnectionFlavour::Connect(tx) => {
                        // Other side may not be listening: this is fine.
                        drop(tx.send(Ok(())));

                        drop(interconnect.events.send(EventMessage::FireCoreEvent(
                            CoreContext::DriverConnect(InternalConnect {
                                info: connection.info.clone(),
                                ssrc: connection.ssrc,
                            }),
                        )));
                    },
                    ConnectionFlavour::Reconnect => {
                        drop(interconnect.events.send(EventMessage::FireCoreEvent(
                            CoreContext::DriverReconnect(InternalConnect {
                                info: connection.info.clone(),
                                ssrc: connection.ssrc,
                            }),
                        )));
                    },
                }

                Some(connection)
            },
            Err(why) => {
                debug!("Failed to connect for {:?}: {}", self.info.guild_id, why);
                let retry_in = if matches!(why, ConnectionError::EgressDenied(_)) {
                    None
                } else {
                    config.driver_retry.retry_in(self.last_wait, self.attempts)
                };
                if let Some(t) = retry_in {
                    let core = interconnect.core.clone();
                    let idx = self.idx;

                    self.timer = Some(spawn(async move {
                        tsleep(t.into()).await;
                        drop(core.send(CoreMessage::RetryConnect(idx)));
                    }));

                    self.attempts += 1;
                    self.last_wait = Some(t);

                    debug!(
                        "Retrying connection for {:?} in {}s ({}/{:?})",
                        self.info.guild_id,
                        t.as_secs_f32(),
                        self.attempts,
                        config.driver_retry.retry_limit
                    );

                    *attempt_slot = Some(self);
                } else {
                    let reason = Some(DisconnectReason::from(&why));

                    match self.flavour {
                        ConnectionFlavour::Connect(tx) => {
                            // See above.
                            drop(tx.send(Err(why)));

                            drop(interconnect.events.send(EventMessage::FireCoreEvent(
                                CoreContext::DriverDisconnect(InternalDisconnect {
                                    kind: DisconnectKind::Connect,
                                    reason,
                                    info: self.info,
                                }),
                            )));
                        },
                        ConnectionFlavour::Reconnect => {
                            drop(interconnect.events.send(EventMessage::FireCoreEvent(
                                CoreContext::DriverDisconnect(InternalDisconnect {
                                    kind: DisconnectKind::Reconnect,
                                    reason,
                                    info: self.info,
                                }),
                            )));
                        },
                    }
                }

                None
            },
        }
    }
}

enum ConnectionFlavour {
    Connect(Sender<Result<(), ConnectionError>>),
    Reconnect,
}

#[cfg(test)]
mod retirement_tests;
