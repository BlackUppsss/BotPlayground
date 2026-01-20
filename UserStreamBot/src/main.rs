use anyhow::{Result, anyhow};
use base64::{Engine as _, engine::general_purpose};
use binance::config::Config;
use binance::futures::websockets::*;
use ed25519_dalek::{Signer, SigningKey, pkcs8::DecodePrivateKey};
use std::fs;
use std::sync::atomic::AtomicBool;
use std::time::{SystemTime, UNIX_EPOCH};

fn main() -> Result<()> {
    let signing_key = load_unencrypted_ed25519_key("Unencrypted Key")?;

    let config =
        Config::testnet().set_ws_endpoint("wss://testnet.binancefuture.com/ws-fapi/v1".to_string());
    let api_key = "hQcqm7OaM08X76ej4ARu3e498EIZpDvefuTY9EpKOa1b6qtbw4RMUzi0kxRYu2AD";
    let keep_running = AtomicBool::new(true);

    let mut web_socket_signed_stream = FuturesWebSockets::new(|event: FuturesWebsocketEvent| {
        if let FuturesWebsocketEvent::JustRead(trade) = event {
            println!("JustRead: {}", trade);
        }
        Ok(())
    });

    //SIGNED STREAM
    loop {
        let timestamp_ms = current_timestamp_ms();
        let unsigned_payload = format!(
            "apiKey=hQcqm7OaM08X76ej4ARu3e498EIZpDvefuTY9EpKOa1b6qtbw4RMUzi0kxRYu2AD&timestamp={}",
            timestamp_ms
        );

        let signature_bytes = signing_key
            .try_sign(&unsigned_payload.as_bytes())
            .map_err(|e| anyhow!("Gagal signing: {}", e))?;
        let signature = general_purpose::STANDARD.encode(signature_bytes.to_bytes());

        web_socket_signed_stream
            .connect_with_config(&FuturesMarket::USDM, "", &config)
            .unwrap();

        if let Err(e) = web_socket_signed_stream.event_loop_signedstream(
            &api_key,
            &signature,
            &timestamp_ms,
            &keep_running,
        ) {
            println!("Error: {:?}", e);
        }
    }

    #[allow(unreachable_code)]
    Ok(())
}

fn current_timestamp_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Time went backwards")
        .as_millis()
}

fn _build_signature_fast(signing_key: &SigningKey, payload: &[u8]) -> Result<String> {
    let signature = signing_key
        .try_sign(payload)
        .map_err(|e| anyhow!("Gagal signing: {}", e))?;
    Ok(general_purpose::STANDARD.encode(signature.to_bytes()))
}

fn load_unencrypted_ed25519_key(file_path: &str) -> Result<SigningKey> {
    let pem_content =
        fs::read_to_string(file_path).map_err(|e| anyhow!("Gagal membaca file PEM: {}", e))?;

    let base64_content: String = pem_content
        .lines()
        .filter(|line| !line.starts_with("-----"))
        .collect();

    let der = general_purpose::STANDARD
        .decode(&base64_content)
        .map_err(|e| anyhow!("Gagal mendekode base64 dari PEM: {}", e))?;

    let signing_key = <SigningKey as DecodePrivateKey>::from_pkcs8_der(&der).map_err(|e| {
        anyhow!(
            "Gagal mendekode kunci PEM (pastikan tidak terenkripsi): {}",
            e
        )
    })?;

    Ok(signing_key)
}
