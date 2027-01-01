use super::*;
use crate::{
    driver::retry::{Retry, Strategy},
    id::{ChannelId, GuildId, UserId},
};
use std::{num::NonZeroU64, time::Duration};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(2);

fn invalid_endpoint(channel: u64) -> ConnectionInfo {
    let id = NonZeroU64::new(1).unwrap();
    ConnectionInfo {
        channel_id: ChannelId(NonZeroU64::new(channel).unwrap()),
        endpoint: String::from("/"),
        guild_id: GuildId(id),
        session_id: String::new(),
        token: String::new(),
        user_id: UserId(id),
    }
}

fn start_fixture(
    connection: Option<Connection>,
    retry_delay: Duration,
) -> (
    Sender<CoreMessage>,
    Receiver<MixerMessage>,
    Receiver<EventMessage>,
) {
    let (core_tx, core_rx) = flume::bounded(8);
    let (mixer, mixer_rx) = flume::bounded(8);
    let (events, event_rx) = flume::bounded(8);
    let interconnect = Interconnect {
        core: core_tx.clone(),
        mixer,
        events,
    };
    let config = Config::default().driver_retry(Retry {
        retry_limit: std::num::NonZeroU8::new(1),
        strategy: Strategy::Every(retry_delay.into()),
    });
    tokio::spawn(run_messages(
        config,
        core_rx,
        interconnect,
        Arc::new(DriverTelemetry::default()),
        connection,
    ));
    (core_tx, mixer_rx, event_rx)
}

#[tokio::test]
async fn phase1_failed_replacement_retires_the_previous_transport() {
    let (ws, ws_rx) = flume::bounded(4);
    let old = Connection {
        info: invalid_endpoint(1),
        ssrc: 42,
        ws,
        ws_task: tokio::spawn(async {}).abort_handle(),
    };
    let (core, mixer, events) = start_fixture(Some(old), Duration::ZERO);
    let (result, result_rx) = flume::bounded(1);
    core.send(CoreMessage::ConnectWithResult(invalid_endpoint(2), result))
        .unwrap();

    let close = tokio::spawn(async move {
        if let Ok(WsMessage::Close(ack)) = ws_rx.recv_async().await {
            ack.send(()).unwrap();
            return true;
        }
        false
    });
    let outcome = timeout(WAIT, result_rx.recv_async())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(outcome, Err(ConnectionError::EndpointUrl)),
        "{outcome:?}"
    );
    assert!(timeout(WAIT, events.recv_async()).await.unwrap().is_ok());
    core.send(CoreMessage::Poison).unwrap();

    assert!(matches!(mixer.try_recv(), Ok(MixerMessage::DropConn)));
    assert!(
        timeout(WAIT, close).await.unwrap().unwrap(),
        "retired gateway never received Close"
    );
}

#[tokio::test]
async fn phase1_failed_resume_and_full_reconnect_retire_the_previous_transport() {
    for request in [CoreMessage::Reconnect(0), CoreMessage::FullReconnect(0)] {
        let (ws, ws_rx) = flume::bounded(4);
        let old = Connection {
            info: invalid_endpoint(1),
            ssrc: 42,
            ws,
            ws_task: tokio::spawn(async {}).abort_handle(),
        };
        let (core, mixer, events) = start_fixture(Some(old), Duration::ZERO);
        core.send(request).unwrap();
        let close = tokio::spawn(async move {
            if let Ok(WsMessage::Close(ack)) = ws_rx.recv_async().await {
                ack.send(()).unwrap();
                return true;
            }
            false
        });
        assert!(matches!(
            timeout(WAIT, events.recv_async()).await.unwrap().unwrap(),
            EventMessage::FireCoreEvent(CoreContext::DriverDisconnect(_)),
        ));
        core.send(CoreMessage::Poison).unwrap();

        assert!(matches!(mixer.try_recv(), Ok(MixerMessage::DropConn)));
        assert!(
            timeout(WAIT, close).await.unwrap().unwrap(),
            "retired gateway never received Close"
        );
    }
}

#[tokio::test]
async fn phase1_retired_transport_cannot_reconnect_the_current_one() {
    let (ws, _ws_rx) = flume::bounded(4);
    let info = invalid_endpoint(1);
    let old = Connection {
        info: info.clone(),
        ssrc: 42,
        ws,
        ws_task: tokio::spawn(async {}).abort_handle(),
    };
    let (core, mixer, _events) = start_fixture(Some(old), Duration::ZERO);
    core.send(CoreMessage::Reconnect(1)).unwrap();
    core.send(CoreMessage::FullReconnect(1)).unwrap();
    let (result, result_rx) = flume::bounded(1);
    core.send(CoreMessage::ConnectWithResult(info, result))
        .unwrap();
    assert!(matches!(
        timeout(WAIT, result_rx.recv_async()).await.unwrap(),
        Ok(Ok(()))
    ));
    assert!(mixer.try_recv().is_err());
    core.send(CoreMessage::Poison).unwrap();
}

#[tokio::test]
async fn phase1_leave_discards_a_pending_connection_retry() {
    let (core, mixer, _events) = start_fixture(None, Duration::from_secs(60));
    let (result, result_rx) = flume::bounded(1);
    core.send(CoreMessage::ConnectWithResult(invalid_endpoint(1), result))
        .unwrap();
    core.send(CoreMessage::Disconnect).unwrap();

    assert!(matches!(
        timeout(WAIT, mixer.recv_async()).await.unwrap().unwrap(),
        MixerMessage::DropConn,
    ));
    let outcome = timeout(Duration::from_millis(100), result_rx.recv_async()).await;
    core.send(CoreMessage::Poison).unwrap();
    assert!(
        matches!(
            outcome,
            Ok(Err(_) | Ok(Err(ConnectionError::AttemptDiscarded))),
        ),
        "pending retry survived leave: {outcome:?}"
    );
}

#[tokio::test]
async fn voice_policy_denial_fails_immediately_without_retries() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct DenyAll(AtomicUsize);
    impl crate::config::VoiceEgressPolicy for DenyAll {
        fn check_gateway(&self, _: &url::Url) -> std::io::Result<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "blocked by policy",
            ))
        }
        fn check_gateway_address(&self, _: &url::Url, _: std::net::IpAddr) -> std::io::Result<()> {
            Ok(())
        }
        fn check_udp(&self, _: &url::Url, _: std::net::SocketAddr) -> std::io::Result<()> {
            Ok(())
        }
    }

    let policy = Arc::new(DenyAll(AtomicUsize::new(0)));
    let (core_tx, core_rx) = flume::bounded(8);
    let (mixer, _mixer_rx) = flume::bounded(8);
    let (events, _event_rx) = flume::bounded(8);
    let config = Config::default()
        .voice_egress(policy.clone())
        .driver_retry(Retry {
            retry_limit: std::num::NonZeroU8::new(3),
            strategy: Strategy::Every(Duration::from_secs(60).into()),
        });
    tokio::spawn(run_messages(
        config,
        core_rx,
        Interconnect {
            core: core_tx.clone(),
            mixer,
            events,
        },
        Arc::new(DriverTelemetry::default()),
        None,
    ));

    let mut info = invalid_endpoint(1);
    info.endpoint = String::from("evil.example:443");
    let (result, result_rx) = flume::bounded(1);
    core_tx
        .send(CoreMessage::ConnectWithResult(info, result))
        .unwrap();

    let outcome = timeout(Duration::from_secs(1), result_rx.recv_async()).await;
    core_tx.send(CoreMessage::Poison).unwrap();
    assert!(
        matches!(outcome, Ok(Ok(Err(ConnectionError::EgressDenied(_))))),
        "policy denial must fail immediately without retrying: {outcome:?}"
    );
    assert_eq!(policy.0.load(Ordering::SeqCst), 1);
}
