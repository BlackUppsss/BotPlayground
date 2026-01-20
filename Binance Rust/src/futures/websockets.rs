use crate::errors::Result;
use crate::config::Config;
use crate::model::{
    AccountUpdateEvent, AggrTradesEvent, BookTickerEvent, ContinuousKlineEvent, DayTickerEvent,
    DepthOrderBookEvent, IndexKlineEvent, IndexPriceEvent, KlineEvent, LiquidationEvent,
    MarkPriceEvent, MiniTickerEvent, OrderBook, TradeEvent, UserDataStreamExpiredEvent,
};
use crate::futures::model;
use error_chain::bail;
use url::Url;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, Ordering};
use std::net::TcpStream;
use tungstenite::{connect, Message};
use tungstenite::protocol::WebSocket;
use tungstenite::stream::MaybeTlsStream;
use tungstenite::handshake::client::Response;

#[allow(clippy::all)]
enum FuturesWebsocketAPI {
    Default,
    MultiStream,
    Custom(String),
}

pub enum FuturesMarket {
    USDM,
    COINM,
    Vanilla,
}

impl FuturesWebsocketAPI {
    fn params(self, market: &FuturesMarket, subscription: &str) -> String {
        let baseurl = match market {
            FuturesMarket::USDM => "wss://fstream.binance.com",
            FuturesMarket::COINM => "wss://dstream.binance.com",
            FuturesMarket::Vanilla => "wss://vstream.binance.com",
        };

        match self {
            FuturesWebsocketAPI::Default => {
                format!("{}/ws/{}", baseurl, subscription)
            }
            FuturesWebsocketAPI::MultiStream => {
                format!("{}/stream?streams={}", baseurl, subscription)
            }
            FuturesWebsocketAPI::Custom(url) => url,
        }
    }
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Serialize, Deserialize, Clone)]
pub enum FuturesWebsocketEvent {
    AccountUpdate(AccountUpdateEvent),
    OrderTrade(model::OrderTradeEvent),
    AggrTrades(AggrTradesEvent),
    Trade(TradeEvent),
    OrderBook(OrderBook),
    DayTicker(DayTickerEvent),
    MiniTicker(MiniTickerEvent),
    MiniTickerAll(Vec<MiniTickerEvent>),
    IndexPrice(IndexPriceEvent),
    MarkPrice(MarkPriceEvent),
    MarkPriceAll(Vec<MarkPriceEvent>),
    DayTickerAll(Vec<DayTickerEvent>),
    Kline(KlineEvent),
    ContinuousKline(ContinuousKlineEvent),
    IndexKline(IndexKlineEvent),
    Liquidation(LiquidationEvent),
    DepthOrderBook(DepthOrderBookEvent),
    BookTicker(BookTickerEvent),
    UserDataStreamExpiredEvent(UserDataStreamExpiredEvent),
    JustRead(f32),
}

pub struct FuturesWebSockets<'a> {
    pub socket: Option<(WebSocket<MaybeTlsStream<TcpStream>>, Response)>,
    handler: Box<dyn FnMut(FuturesWebsocketEvent) -> Result<()> + 'a>,
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(untagged)]
enum FuturesEvents {
    Vec(Vec<DayTickerEvent>),
    DayTickerEvent(DayTickerEvent),
    BookTickerEvent(BookTickerEvent),
    MiniTickerEvent(MiniTickerEvent),
    VecMiniTickerEvent(Vec<MiniTickerEvent>),
    AccountUpdateEvent(AccountUpdateEvent),
    OrderTradeEvent(model::OrderTradeEvent),
    AggrTradesEvent(AggrTradesEvent),
    IndexPriceEvent(IndexPriceEvent),
    MarkPriceEvent(MarkPriceEvent),
    VecMarkPriceEvent(Vec<MarkPriceEvent>),
    TradeEvent(TradeEvent),
    KlineEvent(KlineEvent),
    ContinuousKlineEvent(ContinuousKlineEvent),
    IndexKlineEvent(IndexKlineEvent),
    LiquidationEvent(LiquidationEvent),
    OrderBook(OrderBook),
    DepthOrderBookEvent(DepthOrderBookEvent),
    UserDataStreamExpiredEvent(UserDataStreamExpiredEvent),
}

impl<'a> FuturesWebSockets<'a> {
    pub fn new<Callback>(handler: Callback) -> FuturesWebSockets<'a>
    where
        Callback: FnMut(FuturesWebsocketEvent) -> Result<()> + 'a,
    {
        FuturesWebSockets {
            socket: None,
            handler: Box::new(handler),
        }
    }

    pub fn connect(&mut self, market: &FuturesMarket, subscription: &'a str) -> Result<()> {
        self.connect_wss(&FuturesWebsocketAPI::Default.params(market, subscription))
    }

    pub fn connect_with_config(
        &mut self, market: &FuturesMarket, subscription: &'a str, config: &'a Config,
    ) -> Result<()> {
        self.connect_wss(
            &FuturesWebsocketAPI::Custom(config.ws_endpoint.clone()).params(market, subscription),
        )
    }

    pub fn connect_multiple_streams(
        &mut self, market: &FuturesMarket, endpoints: &[String],
    ) -> Result<()> {
        self.connect_wss(&FuturesWebsocketAPI::MultiStream.params(market, &endpoints.join("/")))
    }

    fn connect_wss(&mut self, wss: &str) -> Result<()> {
        let url = Url::parse(wss)?;
        match connect(url) {
            Ok(answer) => {
                self.socket = Some(answer);
                Ok(())
            }
            Err(e) => bail!(format!("Error during handshake {}", e)),
        }
    }

    pub fn disconnect(&mut self) -> Result<()> {
        if let Some(ref mut socket) = self.socket {
            socket.0.close(None)?;
            return Ok(());
        }
        bail!("Not able to close the connection");
    }

    pub fn test_handle_msg(&mut self, msg: &str) -> Result<()> {
        self.handle_msg(msg)
    }

    pub fn handle_msg(&mut self, msg: &str) -> Result<()> {
        let value: serde_json::Value = serde_json::from_str(msg)?;

        if let Some(data) = value.get("data") {
            self.handle_msg(&data.to_string())?;
            return Ok(());
        }

        if let Ok(events) = serde_json::from_value::<FuturesEvents>(value) {
            let action = match events {
                FuturesEvents::Vec(v) => FuturesWebsocketEvent::DayTickerAll(v),
                FuturesEvents::DayTickerEvent(v) => FuturesWebsocketEvent::DayTicker(v),
                FuturesEvents::BookTickerEvent(v) => FuturesWebsocketEvent::BookTicker(v),
                FuturesEvents::MiniTickerEvent(v) => FuturesWebsocketEvent::MiniTicker(v),
                FuturesEvents::VecMiniTickerEvent(v) => FuturesWebsocketEvent::MiniTickerAll(v),
                FuturesEvents::AccountUpdateEvent(v) => FuturesWebsocketEvent::AccountUpdate(v),
                FuturesEvents::OrderTradeEvent(v) => FuturesWebsocketEvent::OrderTrade(v),
                FuturesEvents::IndexPriceEvent(v) => FuturesWebsocketEvent::IndexPrice(v),
                FuturesEvents::MarkPriceEvent(v) => FuturesWebsocketEvent::MarkPrice(v),
                FuturesEvents::VecMarkPriceEvent(v) => FuturesWebsocketEvent::MarkPriceAll(v),
                FuturesEvents::TradeEvent(v) => FuturesWebsocketEvent::Trade(v),
                FuturesEvents::ContinuousKlineEvent(v) => FuturesWebsocketEvent::ContinuousKline(v),
                FuturesEvents::IndexKlineEvent(v) => FuturesWebsocketEvent::IndexKline(v),
                FuturesEvents::LiquidationEvent(v) => FuturesWebsocketEvent::Liquidation(v),
                FuturesEvents::KlineEvent(v) => FuturesWebsocketEvent::Kline(v),
                FuturesEvents::OrderBook(v) => FuturesWebsocketEvent::OrderBook(v),
                FuturesEvents::DepthOrderBookEvent(v) => FuturesWebsocketEvent::DepthOrderBook(v),
                FuturesEvents::AggrTradesEvent(v) => FuturesWebsocketEvent::AggrTrades(v),
                FuturesEvents::UserDataStreamExpiredEvent(v) => {
                    FuturesWebsocketEvent::UserDataStreamExpiredEvent(v)
                }
            };
            (self.handler)(action)?;
        }
        Ok(())
    }

    pub fn send_text(&mut self, message: &str) -> Result<()> {
        if let Some(ref mut socket) = self.socket {
            socket.0.send(Message::Text(message.to_string()))?;
            Ok(())
        } else {
            bail!("Socket not connected")
        }
    }

    pub fn event_loop(&mut self, running: &AtomicBool) -> Result<()> {
        while running.load(Ordering::Relaxed) {
            if let Some(ref mut socket) = self.socket {
                let message = socket.0.read()?;
                println!("Message: {:?}", message);
                match message {
                    Message::Text(msg) => {
                        if let Err(e) = self.handle_msg(&msg) {
                            bail!(format!("Error on handling stream message: {}", e));
                        }
                    }
                    Message::Ping(payload) => {
                        socket.0.send(Message::Pong(payload)).unwrap();
                    }
                    Message::Pong(_) | Message::Binary(_) | Message::Frame(_) => (),
                    Message::Close(e) => bail!(format!("Disconnected {:?}", e)),
                }
            }
        }
        bail!("running loop closed");
    }

    pub fn event_loop_custom(&mut self, running: &AtomicBool) -> Result<()> {
        'outer: while running.load(Ordering::Relaxed) {
            if let Some(ref mut socket) = self.socket {
                let _ = socket.0.read_without_frame_processing()?;
                let binary_data = socket.0.context.frame.in_buffer.as_cursor().get_ref();
                let position = socket.0.context.frame.in_buffer.as_cursor().position();
                let mut stop_condition = position.saturating_sub(134);
                let mut stop_condition_2 = position.saturating_sub(52);
                let mut found = false;

                while &binary_data[stop_condition as usize] != &129
                    || &binary_data[stop_condition as usize] != &123
                    || &binary_data[stop_condition as usize] != &138
                    || &binary_data[stop_condition as usize] != &137
                    || &binary_data[stop_condition as usize] != &136
                {
                    if binary_data[stop_condition as usize] == 129
                        || binary_data[stop_condition as usize] == 123
                    {
                        found = true;
                        break;
                    }

                    if binary_data[stop_condition as usize] == 138
                        || binary_data[stop_condition as usize] == 137
                    {
                        // if let Ok(mut file) =
                        //     OpenOptions::new().create(true).append(true).open("Log.txt")
                        // {
                        //     let _ = writeln!(file, "Buffer {:?}", binary_data);
                        // }

                        let mut collected_values: Vec<u8> = Vec::new();
                        let mut stop_condition_3 = position.saturating_sub(17);
                        let mut print_active = false;
                        let binary_data_length = binary_data.len();

                        while stop_condition_3 < binary_data_length as u64 {
                            if binary_data[stop_condition_3 as usize] == 137 {
                                print_active = true;
                                stop_condition_3 += 2;
                            }

                            if print_active {
                                println!("collected values: {:?}", binary_data[stop_condition_3 as usize]);
                                collected_values.push(binary_data[stop_condition_3 as usize]);
                            }

                            stop_condition_3 += 1;
                        }

                        socket
                            .0
                            .send(Message::Pong(collected_values.clone()))
                            .unwrap();
                        continue 'outer;
                    }

                    if binary_data[stop_condition as usize] == 136 {
                        break 'outer;
                    }

                    stop_condition += 1;
                }

                if found {
                    let mut bound = stop_condition_2 + 10;
                    let mut print_active = false;
                    let mut collected_values: Vec<u8> = Vec::new();
                    while stop_condition_2 < bound {
                        if &binary_data[stop_condition_2 as usize] == &112 {
                            stop_condition_2 += 4;
                            bound = stop_condition_2 + 8;
                            print_active = true;
                        }

                        if print_active {
                            let value = binary_data[stop_condition_2 as usize];
                            if value >= 48 && value <= 57 || value == 46 {
                                collected_values.push(value);
                            } else {
                                break;
                            }
                        }

                        stop_condition_2 += 1;
                    }

                    let collected_string = convert_slice_to_f32_fast(&collected_values);

                    if collected_string != 0.0 {
                        if let Err(e) =
                            (self.handler)(FuturesWebsocketEvent::JustRead(collected_string))
                        {
                            bail!(format!("Error handling JustRead event: {}", e));
                        }
                    }
                } else {
                    let message = socket.0.read()?;
                    match message {
                        Message::Text(_) => {}
                        Message::Ping(payload) => {
                            socket.0.send(Message::Pong(payload)).unwrap();
                        }
                        Message::Pong(_) | Message::Binary(_) | Message::Frame(_) => (),
                        Message::Close(e) => bail!(format!("Disconnected {:?}", e)),
                    }
                }
            }
        }
        bail!("running loop closed");
    }

    pub fn event_loop_custom_userstream(
        &mut self, api_key: &str, signature: &str, timestamp_ms: &u128, running: &AtomicBool,
    ) -> Result<()> {
        let id = "c174a2b1-3f51-4580-b200-8528bd237cb7";
        let json_message = format!(
            r#"{{
  "id": "{}",
  "method": "session.logon",
  "params": {{
    "apiKey": "{}",
    "signature": "{}",
    "timestamp": {}
  }}
}}"#,
            id, api_key, signature, timestamp_ms
        );

        let json_message_status = format!(
            r#"{{
  "id": "{}",
  "method": "session.status"
}}"#,
            id
        );

        let mut signed = false;

        '_outer: while running.load(Ordering::Relaxed) {
            if let Some(ref mut socket) = self.socket {
                println!("signed: {}", signed);
                if !signed {
                    socket.0.send(Message::Text(json_message.clone()))?;
                    signed = true;
                }

                // if signed {
                //     socket.0.send(Message::Text(json_message_status.clone()))?;
                // }

                let message = socket.0.read()?;
                println!("Message: {:?}", message);
                match message {
                    Message::Text(msg) => {
                        if let Err(e) = self.handle_msg(&msg) {
                            bail!(format!("Error on handling stream message: {}", e));
                        }
                    }
                    Message::Ping(payload) => {
                        socket.0.send(Message::Pong(payload)).unwrap();
                        
                    }
                    Message::Pong(_) | Message::Binary(_) | Message::Frame(_) => (),
                    Message::Close(e) => bail!(format!("Disconnected {:?}", e)),
                }
            }
        }
        bail!("running loop closed");
    }

    pub fn event_loop_signedstream(
        &mut self, api_key: &str, signature: &str, timestamp_ms: &u128, running: &AtomicBool,
    ) -> Result<()> {
        let id = "c174a2b1-3f51-4580-b200-8528bd237cb7";
        let json_message = format!(
            r#"{{
  "id": "{}",
  "method": "session.logon",
  "params": {{
    "apiKey": "{}",
    "signature": "{}",
    "timestamp": {}
  }}
}}"#,
            id, api_key, signature, timestamp_ms
        );

        //

        let mut signed = false;

        'outer: while running.load(Ordering::Relaxed) {
            if let Some(ref mut socket) = self.socket {
                if !signed {
                    socket.0.send(Message::Text(json_message.clone()))?;
                }
                let _ = socket.0.read_without_frame_processing()?;
                let binary_data = socket.0.context.frame.in_buffer.as_cursor().get_ref();
                let position = socket.0.context.frame.in_buffer.as_cursor().position();
                let mut stop_condition = position.saturating_sub(410);
                let mut stop_condition_sign = stop_condition;
                let mut found = false;

                '_payload_check: while &binary_data[stop_condition as usize] != &129
                    || &binary_data[stop_condition as usize] != &123
                    || &binary_data[stop_condition as usize] != &138
                    || &binary_data[stop_condition as usize] != &137
                    || &binary_data[stop_condition as usize] != &136
                {
                    if binary_data[stop_condition as usize] == 129
                        || binary_data[stop_condition as usize] == 123
                    {
                        found = true;
                        break;
                    }

                    if binary_data[stop_condition as usize] == 138
                        || binary_data[stop_condition as usize] == 137
                    {
                        // if let Ok(mut file) =
                        //     OpenOptions::new().create(true).append(true).open("Log.txt")
                        // {
                        //     let _ = writeln!(file, "Buffer {:?}", binary_data);
                        // }

                        let mut collected_values: Vec<u8> = Vec::new();
                        let mut stop_condition_3 = position.saturating_sub(17);
                        let mut print_active = false;
                        let binary_data_length = binary_data.len();

                        while stop_condition_3 < binary_data_length as u64 {
                            if binary_data[stop_condition_3 as usize] == 137 {
                                print_active = true;
                                stop_condition_3 += 2;
                            }

                            if print_active {
                                collected_values.push(binary_data[stop_condition_3 as usize]);
                            }

                            stop_condition_3 += 1;
                        }

                        socket
                            .0
                            .send(Message::Pong(collected_values.clone()))
                            .unwrap();
                        continue 'outer;
                    }

                    if binary_data[stop_condition as usize] == 136 {
                        println!("disconnecting");
                        break 'outer;
                    }

                    stop_condition += 1;
                }

                if !signed && found {
                    let mut collected_values: Vec<u8> = Vec::new();
                    let skip_id = id.len() + 22;

                    while stop_condition_sign < skip_id as u64 {
                        if collected_values.len() >= 6 {
                            collected_values.remove(0);
                        }
                        collected_values.push(binary_data[stop_condition_sign as usize]);

                        if collected_values == [115, 116, 97, 116, 117, 115] {
                            signed = true;
                            continue 'outer;
                        }

                        stop_condition_sign += 1;
                    }
                }
            }
        }
        bail!("running loop closed");
    }
}

fn convert_slice_to_f32_fast(slicedmessage: &[u8]) -> f32 {
    let mut int_part: u32 = 0;
    let mut frac_part: u32 = 0;
    let mut frac_div: f32 = 1.0;
    let mut is_frac = false;

    for &b in slicedmessage {
        if b == b'.' {
            is_frac = true;
            continue;
        }
        if !is_frac {
            int_part = int_part * 10 + (b - b'0') as u32;
        } else {
            frac_part = frac_part * 10 + (b - b'0') as u32;
            frac_div *= 10.0;
        }
    }

    int_part as f32 + (frac_part as f32 / frac_div)
}
