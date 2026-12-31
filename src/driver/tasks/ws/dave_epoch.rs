use super::DaveReinitError;
use std::{num::NonZeroU16, sync::RwLock};

pub(super) fn key_package(
    session: &RwLock<Option<davey::DaveSession>>,
    version: NonZeroU16,
    user_id: u64,
    channel_id: u64,
) -> Result<Vec<u8>, DaveReinitError> {
    let mut session = session.write().map_err(|_| DaveReinitError::Reinit)?;
    if let Some(current) = session.as_mut() {
        current.reinit(version, user_id, channel_id, None)?;
        return Ok(current.create_key_package()?);
    }

    let mut current = davey::DaveSession::new(version, user_id, channel_id, None)?;
    let key_package = current.create_key_package()?;
    *session = Some(current);
    Ok(key_package)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::mpsc, thread, time::Duration};

    #[test]
    fn phase1_empty_epoch_initialization_completes() {
        let (tx, rx) = mpsc::channel();
        let worker = thread::spawn(move || {
            let session = RwLock::new(None);
            let version = NonZeroU16::new(davey::DAVE_PROTOCOL_VERSION).unwrap();
            let result = key_package(&session, version, 1, 2);
            tx.send((result, session.into_inner().unwrap().is_some()))
                .unwrap();
        });

        let (result, populated) = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("empty epoch initialization did not release its write lock");
        worker.join().unwrap();
        assert_ne!(result.unwrap(), [] as [u8; 0]);
        assert!(populated);
    }
}
