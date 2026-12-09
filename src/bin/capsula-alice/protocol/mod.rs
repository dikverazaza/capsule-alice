pub(crate) mod knowledge;
pub(crate) mod uniproxy_json;

use anyhow::Result;
use std::time::Duration;
use tokio::sync::mpsc;

pub(crate) use uniproxy_json::{UniproxySession, VinsDialogState, VinsStreamResult};

/// Protocol abstraction so JSON Uniproxy and future backends (e.g. Proto Alice API / LLM)
/// can be swapped without changing the voice FSM or command router.
#[allow(dead_code)]
pub(crate) trait AliceProtocol: Send + Sync {
    fn ask_text_and_stream(
        &self,
        text: &str,
        is_followup: bool,
        audio_tx: mpsc::Sender<Vec<u8>>,
    ) -> impl std::future::Future<Output = Result<VinsStreamResult>> + Send;

    fn synthesize_tts(
        &self,
        text: &str,
        audio_tx: mpsc::Sender<Vec<u8>>,
    ) -> impl std::future::Future<Output = Result<Duration>> + Send;
}
