use super::DaveReinitError;
use std::{num::NonZeroU16, sync::RwLock};

pub(super) fn key_package(
    session: &RwLock<Option<davey::DaveSession>>,
    version: NonZeroU16,
    user_id: u64,
    channel_id: u64,
) -> Result<Vec<u8>, DaveReinitError> {
    let key_package = if let Some(ref mut current) = *session.write().unwrap() {
        current.reinit(version, user_id, channel_id, None)?;
        current.create_key_package()?
    } else {
        let mut current = davey::DaveSession::new(version, user_id, channel_id, None)?;
        let key_package = current.create_key_package()?;

        *session.write().unwrap() = Some(current);

        key_package
    };
    Ok(key_package)
}
