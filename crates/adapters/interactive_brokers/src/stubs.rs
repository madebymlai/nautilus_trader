// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Test stubs shared by the data, execution and historical tests.

use futures_util::Stream;
use ibapi::{
    Error,
    contracts::{
        ComboLeg, ComboLegOpenClose, Contract, Currency as ContractCurrency, Exchange, LegAction,
        SecurityType, Symbol as ContractSymbol,
    },
    subscriptions::SubscriptionItem,
};
use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::AssetClass,
    identifiers::{InstrumentId, Symbol},
    instruments::{CurrencyPair, FuturesContract, FuturesSpread, InstrumentAny},
    types::{Currency, Price, Quantity},
};
use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use ustr::Ustr;

use crate::common::spreads::create_spread_instrument_id;

/// Channel-backed stand-in for an ibapi subscription; items arrive as data.
pub(crate) struct ChannelSubscription<T>(tokio::sync::mpsc::UnboundedReceiver<Result<T, Error>>);

impl<T> ChannelSubscription<T> {
    pub(crate) const fn new(
        receiver: tokio::sync::mpsc::UnboundedReceiver<Result<T, Error>>,
    ) -> Self {
        Self(receiver)
    }

    pub(crate) fn close(&mut self) {
        self.0.close();
    }
}

impl<T> Stream for ChannelSubscription<T> {
    type Item = Result<SubscriptionItem<T>, Error>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.0
            .poll_recv(cx)
            .map(|item| item.map(|result| result.map(SubscriptionItem::Data)))
    }
}

/// Builds a spot currency pair for tests, FX or crypto by its currencies.
pub(crate) fn currency_pair(
    base: &str,
    quote: &str,
    price_precision: u8,
    price_increment: &str,
) -> InstrumentAny {
    let instrument_id = InstrumentId::from(format!("{base}/{quote}.IDEALPRO").as_str());
    let pair = CurrencyPair::builder()
        .instrument_id(instrument_id)
        .raw_symbol(Symbol::from(format!("{base}.{quote}").as_str()))
        .base_currency(Currency::from(base))
        .quote_currency(Currency::from(quote))
        .price_precision(price_precision)
        .size_precision(0)
        .price_increment(Price::from(price_increment))
        .size_increment(Quantity::from("1"))
        .ts_event(UnixNanos::default())
        .ts_init(UnixNanos::default())
        .build()
        .unwrap();
    InstrumentAny::from(pair)
}

/// Builds the February 2027 COMEX gold future under `instrument_id`.
pub(crate) fn gold_future(instrument_id: InstrumentId) -> InstrumentAny {
    let future = FuturesContract::builder()
        .instrument_id(instrument_id)
        .raw_symbol(Symbol::from("GCG7"))
        .asset_class(AssetClass::Commodity)
        .underlying(Ustr::from("GC"))
        .activation_ns(UnixNanos::from(1_740_441_600_000_000_000))
        .expiration_ns(UnixNanos::from(1_803_427_200_000_000_000))
        .currency(Currency::USD())
        .price_precision(1)
        .price_increment(Price::from("0.1"))
        .multiplier(Quantity::from(100))
        .lot_size(Quantity::from(1))
        .ts_event(UnixNanos::default())
        .ts_init(UnixNanos::default())
        .build()
        .unwrap();
    InstrumentAny::from(future)
}

/// Builds a qualified COMEX gold future contract.
pub(crate) fn gold_future_contract(
    contract_id: i32,
    local_symbol: &str,
    contract_month: &str,
) -> Contract {
    Contract {
        contract_id,
        symbol: ContractSymbol::from("GC"),
        security_type: SecurityType::Future,
        exchange: Exchange::from("COMEX"),
        currency: ContractCurrency::from("USD"),
        local_symbol: local_symbol.to_string(),
        last_trade_date_or_contract_month: contract_month.to_string(),
        ..Default::default()
    }
}

/// Builds the AAPL stock contract, routed through SMART with NASDAQ as its primary exchange.
pub(crate) fn aapl_contract(contract_id: i32) -> Contract {
    Contract {
        contract_id,
        symbol: ContractSymbol::from("AAPL"),
        security_type: SecurityType::Stock,
        exchange: Exchange::from("SMART"),
        primary_exchange: Exchange::from("NASDAQ"),
        currency: ContractCurrency::from("USD"),
        ..Default::default()
    }
}

/// Builds the COMEX gold calendar spread buying February 2027 and selling April 2027 under its legs'
/// IDs on `venue`, with the BAG contract it loads from.
pub(crate) fn gold_calendar_spread(venue: &str) -> (InstrumentAny, Contract) {
    let spread_id = create_spread_instrument_id(&[
        (InstrumentId::from(format!("GCG27.{venue}").as_str()), 1),
        (InstrumentId::from(format!("GCJ27.{venue}").as_str()), -1),
    ])
    .unwrap();
    let spread = FuturesSpread::builder()
        .instrument_id(spread_id)
        .raw_symbol(Symbol::from(spread_id.symbol.as_str()))
        .asset_class(AssetClass::Commodity)
        .underlying(Ustr::from("GC"))
        .strategy_type(Ustr::from("SPREAD"))
        .activation_ns(UnixNanos::default())
        .expiration_ns(UnixNanos::default())
        .currency(Currency::USD())
        .price_precision(1)
        .price_increment(Price::from("0.1"))
        .multiplier(Quantity::from(100))
        .lot_size(Quantity::from(1))
        .ts_event(UnixNanos::default())
        .ts_init(UnixNanos::default())
        .build()
        .unwrap();
    let leg = |contract_id, action| ComboLeg {
        contract_id,
        ratio: 1,
        action,
        exchange: String::from("COMEX"),
        open_close: ComboLegOpenClose::Same,
        short_sale_slot: 0,
        designated_location: String::new(),
        exempt_code: 0,
    };
    let bag = Contract {
        symbol: ContractSymbol::from("GC"),
        security_type: SecurityType::Spread,
        exchange: Exchange::from("COMEX"),
        currency: ContractCurrency::from("USD"),
        combo_legs: vec![
            leg(765_079_322, LegAction::Buy),
            leg(776_689_881, LegAction::Sell),
        ],
        ..Default::default()
    };
    (InstrumentAny::from(spread), bag)
}

/// A request the fake gateway expects, by its protobuf message ID, and the frames it answers with.
#[derive(Clone, Deserialize)]
pub(crate) struct GatewayExchange {
    pub(crate) request: i32,
    pub(crate) responses: Vec<Vec<u8>>,
}

// IB never answers a positions cancel, and ibapi sends it from a spawned task, so it can arrive
// after the next request
const CANCEL_POSITIONS_MULTI: i32 = 275;

/// Serves one client as a fake gateway: completes the handshake, answers `exchanges` in order,
/// skipping positions cancels, then holds the connection open until `done`.
pub(crate) async fn serve_gateway_exchanges(
    listener: tokio::net::TcpListener,
    exchanges: Vec<GatewayExchange>,
    done: tokio::sync::oneshot::Receiver<()>,
) {
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut magic = [0_u8; 4];
    socket.read_exact(&mut magic).await.unwrap();
    assert_eq!(magic, *b"API\0");
    let _version = read_ib_frame(&mut socket).await;
    let handshake = b"213\x0020260924 12:03:00 UTC\0";
    socket.write_u32(handshake.len() as u32).await.unwrap();
    socket.write_all(handshake).await.unwrap();

    for exchange in exchanges {
        let message_id = loop {
            let request = read_ib_frame(&mut socket).await;
            let message_id = i32::from_be_bytes(request[..4].try_into().unwrap());
            if message_id != CANCEL_POSITIONS_MULTI {
                break message_id;
            }
        };
        assert_eq!(message_id, exchange.request);

        for response in exchange.responses {
            socket.write_all(&response).await.unwrap();
        }
    }

    done.await.unwrap();
}

async fn read_ib_frame(socket: &mut tokio::net::TcpStream) -> Vec<u8> {
    let length = socket.read_u32().await.unwrap();
    let mut frame = vec![0; length as usize];
    socket.read_exact(&mut frame).await.unwrap();
    frame
}
