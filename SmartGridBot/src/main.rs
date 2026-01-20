use binance::config::Config;
use binance::futures::websockets::*;
use std::sync::atomic::AtomicBool;

fn main() {
    let keep_running = AtomicBool::new(true);

    let config = Config::testnet().set_ws_endpoint("wss://fstream.binance.com/ws/btcusdt@trade");

    let mut web_socket = FuturesWebSockets::new(|event: FuturesWebsocketEvent| {
        if let FuturesWebsocketEvent::JustRead(trade) = event {
            println!("JustRead: {}", trade);
        }

        Ok(())
    });
    
    loop {
        println!("Connecting to TESTNET...");
        web_socket
            .connect_with_config(&FuturesMarket::USDM, "", &config)
            .unwrap();
        println!("Connected to TESTNET! Receiving data...");

        if let Err(e) = web_socket.event_loop_custom(&keep_running) {
            println!("Error: {:?}", e);
        }
    }

}
