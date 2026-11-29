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

//! Tests for Interactive Brokers instrument provider.

use std::collections::HashMap;

use ibapi::contracts::{
    ComboLeg, ComboLegOpenClose, Contract, Currency, Exchange, LegAction, SecurityType, Symbol,
};
use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::AssetClass,
    identifiers::{InstrumentId, Symbol as NautilusSymbol, Venue},
    instruments::{
        Instrument, InstrumentAny, OptionSpread,
        stubs::{audusd_sim, equity_aapl, gbpusd_sim},
    },
    types::{Currency as ModelCurrency, Price, Quantity},
};
use rstest::rstest;
use ustr::Ustr;

use crate::{
    common::spreads::{
        create_spread_instrument_id, is_spread_instrument_id, parse_spread_instrument_id_to_legs,
    },
    config::InteractiveBrokersInstrumentProviderConfig,
    providers::instruments::InteractiveBrokersInstrumentProvider,
    stubs::{aapl_contract, gold_calendar_spread, gold_future, gold_future_contract},
};

fn create_test_provider() -> InteractiveBrokersInstrumentProvider {
    let config = InteractiveBrokersInstrumentProviderConfig::default();
    InteractiveBrokersInstrumentProvider::new(config).unwrap()
}

fn create_test_option_spread(instrument_id: InstrumentId) -> OptionSpread {
    OptionSpread::builder()
        .instrument_id(instrument_id)
        .raw_symbol(NautilusSymbol::from(instrument_id.symbol.as_str()))
        .asset_class(AssetClass::Equity)
        .exchange(Ustr::from("XNAS"))
        .underlying(Ustr::from("SPY"))
        .strategy_type(Ustr::from("SPY"))
        .activation_ns(UnixNanos::default())
        .expiration_ns(UnixNanos::default())
        .currency(ModelCurrency::USD())
        .price_precision(2)
        .price_increment(Price::from("0.01"))
        .multiplier(Quantity::from(1))
        .lot_size(Quantity::from(1))
        .ts_event(UnixNanos::default())
        .ts_init(UnixNanos::default())
        .build()
        .unwrap()
}

// Note: Tests for load_async, load_with_return_async, load_ids_async, and load_ids_with_return_async
// require a mock IB client with stubbed contract details responses.
// These tests should be added when rust-ibapi stubbing capabilities are available.
// For now, we test the methods that don't require IB client interaction.

#[rstest]
fn test_get_instrument_id_by_contract_id() {
    let provider = create_test_provider();
    let contract_id = 265_598;

    // Before loading, should return None
    assert!(
        provider
            .get_instrument_id_by_contract_id(contract_id)
            .is_none()
    );
}

#[rstest]
fn test_resolve_instrument_id_for_contract_uses_cached_contract_id() {
    let provider = create_test_provider();
    let instrument = equity_aapl();
    let expected_id = instrument.id();
    provider.insert_test_instrument(InstrumentAny::from(instrument), 265_598, 1);

    let contract = Contract {
        contract_id: 265_598,
        symbol: Symbol::from("AAPL"),
        security_type: SecurityType::Stock,
        exchange: Exchange::from("SMART"),
        currency: Currency::from("USD"),
        ..Default::default()
    };

    let instrument_id = provider
        .resolve_instrument_id_for_contract(&contract)
        .unwrap();

    assert_eq!(instrument_id, expected_id);
}

#[rstest]
fn test_resolve_instrument_id_for_contract_reuses_cached_stock_venue() {
    let provider = create_test_provider();
    let instrument = equity_aapl();
    let expected_id = instrument.id();
    provider.insert_test_instrument(InstrumentAny::from(instrument), 265_598, 1);

    let contract = Contract {
        contract_id: 0,
        symbol: Symbol::from("AAPL"),
        security_type: SecurityType::Stock,
        exchange: Exchange::from("SMART"),
        currency: Currency::from("USD"),
        ..Default::default()
    };

    let instrument_id = provider
        .resolve_instrument_id_for_contract(&contract)
        .unwrap();

    assert_eq!(instrument_id, expected_id);
}

#[rstest]
fn test_resolve_instrument_id_for_bag_contract_uses_cached_combo_legs() {
    let provider = create_test_provider();
    let long_leg = InstrumentId::from("SPY C400.SMART");
    let short_leg = InstrumentId::from("SPY C410.SMART");
    let expected_id = create_spread_instrument_id(&[(long_leg, 1), (short_leg, -1)]).unwrap();
    let spread = create_test_option_spread(expected_id);
    provider.insert_test_instrument(InstrumentAny::from(spread), 9000, 1);
    provider.insert_test_contract_id_mapping(1001, long_leg);
    provider.insert_test_contract_id_mapping(1002, short_leg);

    let contract = Contract {
        contract_id: 0,
        symbol: Symbol::from("SPY"),
        security_type: SecurityType::Spread,
        exchange: Exchange::from("SMART"),
        currency: Currency::from("USD"),
        combo_legs: vec![
            ComboLeg {
                contract_id: 1001,
                ratio: 1,
                action: LegAction::Buy,
                exchange: String::from("SMART"),
                open_close: ComboLegOpenClose::Same,
                short_sale_slot: 0,
                designated_location: String::new(),
                exempt_code: 0,
            },
            ComboLeg {
                contract_id: 1002,
                ratio: 1,
                action: LegAction::Sell,
                exchange: String::from("SMART"),
                open_close: ComboLegOpenClose::Same,
                short_sale_slot: 0,
                designated_location: String::new(),
                exempt_code: 0,
            },
        ],
        ..Default::default()
    };

    let instrument_id = provider
        .resolve_instrument_id_for_contract(&contract)
        .unwrap();

    assert_eq!(instrument_id, expected_id);
}

#[rstest]
fn test_instrument_id_to_ib_contract_details() {
    let provider = create_test_provider();
    let instrument_id = InstrumentId::new(NautilusSymbol::from("AAPL"), Venue::from("NASDAQ"));

    // Before loading, should return None
    assert!(
        provider
            .instrument_id_to_ib_contract_details(&instrument_id)
            .is_none()
    );
}

#[rstest]
fn test_find_all_returns_only_requested_cached_instruments() {
    let provider = create_test_provider();
    let audusd = audusd_sim();
    let gbpusd = gbpusd_sim();
    let aapl = equity_aapl();
    let audusd_id = audusd.id();
    let gbpusd_id = gbpusd.id();
    let aapl_id = aapl.id();
    let missing_id = InstrumentId::from("MSFT.NASDAQ");

    provider.insert_test_instrument(InstrumentAny::from(audusd), 1, 1);
    provider.insert_test_instrument(InstrumentAny::from(gbpusd), 2, 1);
    provider.insert_test_instrument(InstrumentAny::from(aapl), 3, 1);

    let instruments = provider.find_all(&[gbpusd_id, missing_id]);
    let instrument_ids: Vec<InstrumentId> = instruments.iter().map(Instrument::id).collect();

    assert_eq!(instrument_ids, vec![gbpusd_id]);
    assert_eq!(provider.count(), 3);
    assert!(provider.find(&audusd_id).is_some());
    assert!(provider.find(&aapl_id).is_some());
}

#[rstest]
fn test_determine_venue() {
    let provider = create_test_provider();

    let contract = Contract {
        contract_id: 0,
        symbol: Symbol::from("AAPL"),
        security_type: SecurityType::Stock,
        exchange: Exchange::from("SMART"),
        primary_exchange: Exchange::from("NASDAQ"),
        currency: Currency::from("USD"),
        ..Default::default()
    };

    let venue = provider.determine_venue(&contract, None);
    // Should use primaryExchange when exchange is SMART
    assert_eq!(venue.as_str(), "NASDAQ");
}

#[rstest]
#[case::comex_id("GCG27.COMEX", 765_079_322, "GCG7", "20270224", true)]
#[case::glbx_alias("GCG27.GLBX", 765_079_322, "GCG7", "20270224", true)]
#[case::other_contract("GCG27.COMEX", 776_689_881, "GCJ7", "20270428", false)]
fn test_contract_matches_every_id_it_loaded_under(
    #[case] instrument_id: &str,
    #[case] contract_id: i32,
    #[case] local_symbol: &str,
    #[case] contract_month: &str,
    #[case] expected: bool,
) {
    let provider = create_test_provider();
    let loaded = gold_future_contract(765_079_322, "GCG7", "20270224");
    for alias in ["GCG27.COMEX", "GCG27.GLBX"] {
        provider.insert_test_contract(gold_future(InstrumentId::from(alias)), loaded.clone());
    }
    let contract = gold_future_contract(contract_id, local_symbol, contract_month);

    let matches = provider
        .contract_matches_instrument(&contract, InstrumentId::from(instrument_id))
        .unwrap();

    assert_eq!(matches, expected);
}

#[rstest]
fn test_contract_with_zero_id_does_not_match_cached_spread() {
    // Spreads are cached with contract ID 0, which identifies no contract
    let provider = create_test_provider();
    let spread_id = InstrumentId::from("(1)SPY C400_((1))SPY C410.SMART");
    provider.insert_test_instrument(
        InstrumentAny::from(create_test_option_spread(spread_id)),
        0,
        1,
    );
    let contract = Contract {
        contract_id: 0,
        symbol: Symbol::from("AAPL"),
        security_type: SecurityType::Stock,
        exchange: Exchange::from("SMART"),
        primary_exchange: Exchange::from("NASDAQ"),
        currency: Currency::from("USD"),
        ..Default::default()
    };

    let matches = provider
        .contract_matches_instrument(&contract, spread_id)
        .unwrap();

    assert!(!matches);
}

#[rstest]
#[case::comex_keeps_its_venue("COMEX", "COMEX")]
#[case::endex_converts_to_mic("ENDEX", "NDEX")]
fn test_determine_future_venue_with_mic_conversion(#[case] exchange: &str, #[case] expected: &str) {
    let config = InteractiveBrokersInstrumentProviderConfig {
        convert_exchange_to_mic_venue: true,
        ..Default::default()
    };
    let provider = InteractiveBrokersInstrumentProvider::new(config).unwrap();
    let contract = Contract {
        contract_id: 765_079_322,
        symbol: Symbol::from("GC"),
        security_type: SecurityType::Future,
        exchange: Exchange::from(exchange),
        currency: Currency::from("USD"),
        ..Default::default()
    };

    assert_eq!(provider.determine_venue(&contract, None).as_str(), expected);
}

#[rstest]
fn test_determine_venue_with_direct_exchange() {
    let provider = create_test_provider();

    let contract = Contract {
        contract_id: 0,
        symbol: Symbol::from("SPY"),
        security_type: SecurityType::Stock,
        exchange: Exchange::from("ARCA"),
        primary_exchange: Exchange::default(),
        currency: Currency::from("USD"),
        ..Default::default()
    };

    let venue = provider.determine_venue(&contract, None);
    // Should use exchange directly when not SMART
    assert_eq!(venue.as_str(), "ARCA");
}

#[rstest]
fn test_determine_stock_venue_uses_primary_exchange_over_fill_exchange() {
    let provider = create_test_provider();

    let contract = Contract {
        contract_id: 0,
        symbol: Symbol::from("META"),
        security_type: SecurityType::Stock,
        exchange: Exchange::from("IBEOS"),
        primary_exchange: Exchange::from("NASDAQ"),
        currency: Currency::from("USD"),
        ..Default::default()
    };

    let venue = provider.determine_venue(&contract, None);

    assert_eq!(venue.as_str(), "NASDAQ");
}

#[rstest]
fn test_determine_stock_venue_reuses_compatible_cached_mic_venue() {
    let config = InteractiveBrokersInstrumentProviderConfig {
        convert_exchange_to_mic_venue: true,
        ..Default::default()
    };

    let provider = InteractiveBrokersInstrumentProvider::new(config).unwrap();
    provider.insert_test_instrument(InstrumentAny::from(equity_aapl()), 265_598, 1);

    let contract = Contract {
        contract_id: 0,
        symbol: Symbol::from("AAPL"),
        security_type: SecurityType::Stock,
        exchange: Exchange::from("IBEOS"),
        primary_exchange: Exchange::from("NASDAQ"),
        currency: Currency::from("USD"),
        ..Default::default()
    };

    let venue = provider.determine_venue(&contract, None);

    assert_eq!(venue.as_str(), "XNAS");
}

#[rstest]
fn test_determine_stock_smart_venue_reuses_cached_symbol_venue() {
    let provider = create_test_provider();
    provider.insert_test_instrument(InstrumentAny::from(equity_aapl()), 265_598, 1);

    let contract = Contract {
        contract_id: 0,
        symbol: Symbol::from("AAPL"),
        security_type: SecurityType::Stock,
        exchange: Exchange::from("SMART"),
        primary_exchange: Exchange::default(),
        currency: Currency::from("USD"),
        ..Default::default()
    };

    let venue = provider.determine_venue(&contract, None);

    assert_eq!(venue.as_str(), "XNAS");
}

#[rstest]
fn test_determine_stock_venue_uses_symbol_to_mic_venue() {
    let config = InteractiveBrokersInstrumentProviderConfig {
        symbol_to_mic_venue: HashMap::from([("AAPL".to_string(), "EQUS".to_string())]),
        convert_exchange_to_mic_venue: true,
        ..Default::default()
    };

    let provider = InteractiveBrokersInstrumentProvider::new(config).unwrap();

    let mapped = Contract {
        contract_id: 0,
        symbol: Symbol::from("AAPL"),
        security_type: SecurityType::Stock,
        exchange: Exchange::from("SMART"),
        primary_exchange: Exchange::from("NASDAQ"),
        currency: Currency::from("USD"),
        ..Default::default()
    };
    let unmapped = Contract {
        symbol: Symbol::from("MSFT"),
        ..mapped.clone()
    };

    assert_eq!(provider.determine_venue(&mapped, None).as_str(), "EQUS");
    assert_eq!(provider.determine_venue(&unmapped, None).as_str(), "XNAS");
}

#[rstest]
fn test_determine_stock_venue_symbol_mapping_wins_over_cached_venue() {
    let config = InteractiveBrokersInstrumentProviderConfig {
        symbol_to_mic_venue: HashMap::from([("AAPL".to_string(), "EQUS".to_string())]),
        ..Default::default()
    };

    let provider = InteractiveBrokersInstrumentProvider::new(config).unwrap();
    provider.insert_test_instrument(InstrumentAny::from(equity_aapl()), 265_598, 1);

    let contract = Contract {
        contract_id: 0,
        symbol: Symbol::from("AAPL"),
        security_type: SecurityType::Stock,
        exchange: Exchange::from("SMART"),
        primary_exchange: Exchange::default(),
        currency: Currency::from("USD"),
        ..Default::default()
    };

    assert_eq!(provider.determine_venue(&contract, None).as_str(), "EQUS");
}

#[rstest]
fn test_symbology_method() {
    let provider = create_test_provider();
    let method = provider.symbology_method();
    // Default should be Simplified
    assert!(matches!(method, crate::config::SymbologyMethod::Simplified));
}

#[rstest]
fn test_get_price_magnifier_defaults_zero_to_one() {
    let provider = create_test_provider();
    let instrument = equity_aapl();
    let instrument_id = instrument.id();

    provider.insert_test_instrument(InstrumentAny::from(instrument), 265_598, 0);

    assert_eq!(provider.get_price_magnifier(&instrument_id), 1);
}

#[rstest]
fn test_force_instrument_update_caching() {
    // Test that force_instrument_update parameter affects caching behavior
    // This is tested indirectly through the load methods
    // The actual caching logic is in fetch_contract_details
    let provider = create_test_provider();
    let instrument_id = InstrumentId::new(NautilusSymbol::from("AAPL"), Venue::from("NASDAQ"));

    // Initially, instrument should not be cached
    assert!(provider.find(&instrument_id).is_none());
}

#[rstest]
fn test_is_spread_instrument_id() {
    // Test spread instrument ID detection
    let spread_id = InstrumentId::new(
        NautilusSymbol::from("(1)AAPL___((2))MSFT"),
        Venue::from("NASDAQ"),
    );
    assert!(is_spread_instrument_id(&spread_id));

    // Test non-spread instrument ID
    let regular_id = InstrumentId::new(NautilusSymbol::from("AAPL"), Venue::from("NASDAQ"));
    assert!(!is_spread_instrument_id(&regular_id));
}

#[rstest]
fn test_parse_spread_instrument_id_to_legs() {
    let leg_tuples = [
        (
            InstrumentId::new(NautilusSymbol::from("MSFT"), Venue::from("NASDAQ")),
            -2,
        ),
        (
            InstrumentId::new(NautilusSymbol::from("AAPL"), Venue::from("NASDAQ")),
            1,
        ),
    ];
    let spread_id = create_spread_instrument_id(&leg_tuples).unwrap();

    assert_eq!(spread_id.symbol.as_str(), "(1)AAPL___((2))MSFT");

    let result = parse_spread_instrument_id_to_legs(&spread_id);
    assert!(result.is_ok());

    let legs = result.unwrap();
    assert_eq!(legs.len(), 2);

    // Check first leg (positive ratio)
    assert_eq!(legs[0].0.symbol.as_str(), "AAPL");
    assert_eq!(legs[0].1, 1);

    // Check second leg (negative ratio)
    assert_eq!(legs[1].0.symbol.as_str(), "MSFT");
    assert_eq!(legs[1].1, -2);
}

#[rstest]
fn test_share_class_space_names_stock_with_space_both_ways() {
    let config = InteractiveBrokersInstrumentProviderConfig {
        symbol_to_mic_venue: HashMap::from([("BRK".to_string(), "EQUS".to_string())]),
        ..Default::default()
    };
    let provider = InteractiveBrokersInstrumentProvider::new(config).unwrap();
    let contract = Contract {
        contract_id: 0,
        symbol: Symbol::from("BRK B"),
        security_type: SecurityType::Stock,
        exchange: Exchange::from("SMART"),
        primary_exchange: Exchange::from("NYSE"),
        currency: Currency::from("USD"),
        local_symbol: "BRK B".to_string(),
        ..Default::default()
    };

    let instrument_id = provider
        .resolve_instrument_id_for_contract(&contract)
        .unwrap();
    let outbound = provider
        .resolve_contract_for_instrument(instrument_id)
        .unwrap();

    assert_eq!(instrument_id, InstrumentId::from("BRK B.EQUS"));
    assert_eq!(outbound.symbol.as_str(), "BRK B");
    assert_eq!(outbound.security_type, SecurityType::Stock);
}

#[rstest]
#[case::comex_loaded_last(&["GCG27.GLBX", "GCG27.COMEX"], "GCG27.COMEX")]
#[case::glbx_loaded_last(&["GCG27.COMEX", "GCG27.GLBX"], "GCG27.COMEX")]
#[case::glbx_only(&["GCG27.GLBX"], "GCG27.GLBX")]
fn test_qualified_contract_resolves_to_its_own_venue_once_loaded(
    #[case] load_order: &[&str],
    #[case] expected: &str,
) {
    let provider = create_test_provider();
    let contract = gold_future_contract(765_079_322, "GCG7", "20270224");
    for alias in load_order {
        provider.insert_test_contract(gold_future(InstrumentId::from(*alias)), contract.clone());
    }
    let expected = InstrumentId::from(expected);

    let resolved = provider
        .resolve_instrument_id_for_contract(&contract)
        .unwrap();
    let loaded = provider.find_by_contract_id(contract.contract_id).unwrap();

    assert_eq!(resolved, expected);
    assert_eq!(loaded.id(), expected);
}

#[rstest]
#[case::glbx_loaded_last(["GCG27.XCEC", "GCG27.GLBX"])]
#[case::xcec_loaded_last(["GCG27.GLBX", "GCG27.XCEC"])]
fn test_contract_resolves_to_largest_id_when_none_is_on_its_venue(#[case] load_order: [&str; 2]) {
    let provider = create_test_provider();
    let contract = gold_future_contract(765_079_322, "GCG7", "20270224");

    for instrument_id in load_order {
        let instrument = gold_future(InstrumentId::from(instrument_id));
        provider.insert_test_contract(instrument, contract.clone());
    }

    let resolved = provider
        .resolve_instrument_id_for_contract(&contract)
        .unwrap();

    assert_eq!(resolved, InstrumentId::from("GCG27.XCEC"));
}

#[rstest]
#[case::nasdaq_loaded_first(["AAPL.NASDAQ", "AAPL.XNAS"])]
#[case::nasdaq_loaded_last(["AAPL.XNAS", "AAPL.NASDAQ"])]
fn test_stock_contract_resolves_to_its_primary_exchange_whichever_alias_loaded_last(
    #[case] load_order: [&str; 2],
) {
    let provider = create_test_provider();
    let contract = aapl_contract(265_598);

    for alias in load_order {
        let mut instrument = equity_aapl();
        instrument.id = InstrumentId::from(alias);
        provider.insert_test_contract(InstrumentAny::from(instrument), contract.clone());
    }

    let resolved = provider
        .resolve_instrument_id_for_contract(&contract)
        .unwrap();

    assert_eq!(resolved, InstrumentId::from("AAPL.NASDAQ"));
}

#[rstest]
fn test_spread_keeps_its_venue_after_one_leg_loads_through_alias() {
    let provider = create_test_provider();
    let february = gold_future_contract(765_079_322, "GCG7", "20270224");
    let april = gold_future_contract(776_689_881, "GCJ7", "20270428");
    let (spread, bag) = gold_calendar_spread("COMEX");
    let spread_id = spread.id();
    provider.insert_test_contract(
        gold_future(InstrumentId::from("GCG27.COMEX")),
        february.clone(),
    );
    provider.insert_test_contract(gold_future(InstrumentId::from("GCJ27.COMEX")), april);
    provider.insert_test_contract(spread, bag.clone());

    // Only the February leg loads again through GLBX
    provider.insert_test_contract(gold_future(InstrumentId::from("GCG27.GLBX")), february);

    let matches = provider
        .contract_matches_instrument(&bag, spread_id)
        .unwrap();

    assert!(matches);
}

#[rstest]
#[case::outrights_loaded_first(true, &["GCG27", "GCJ27"], &[], "GLBX")]
#[case::outrights_loaded_last(false, &["GCG27", "GCJ27"], &[], "GLBX")]
#[case::one_outright_loaded_first(true, &["GCG27"], &[], "GLBX")]
#[case::one_outright_loaded_last(false, &["GCG27"], &[], "GLBX")]
#[case::comex_spread_loaded(true, &["GCG27", "GCJ27"], &["COMEX"], "COMEX")]
#[case::other_alias_spread_loaded(true, &["GCG27", "GCJ27"], &["XCEC"], "GLBX")]
fn test_glbx_spread_matches_its_bag_after_comex_outrights_load(
    #[case] outrights_first: bool,
    #[case] comex_outrights: &[&str],
    #[case] other_spread_venues: &[&str],
    #[case] resolved_venue: &str,
) {
    let provider = create_test_provider();
    let february = gold_future_contract(765_079_322, "GCG7", "20270224");
    let april = gold_future_contract(776_689_881, "GCJ7", "20270428");
    let load_legs = |venue: &str, symbols: &[&str]| {
        for (symbol, contract) in [("GCG27", &february), ("GCJ27", &april)] {
            if symbols.contains(&symbol) {
                let instrument_id = InstrumentId::from(format!("{symbol}.{venue}").as_str());
                provider.insert_test_contract(gold_future(instrument_id), contract.clone());
            }
        }
    };
    let both_legs = ["GCG27", "GCJ27"];
    let (spread, bag) = gold_calendar_spread("GLBX");
    let spread_id = spread.id();

    if outrights_first {
        load_legs("COMEX", comex_outrights);
    }

    for venue in other_spread_venues {
        let (other_spread, other_bag) = gold_calendar_spread(venue);
        load_legs(venue, &both_legs);
        provider.insert_test_contract(other_spread, other_bag);
    }
    load_legs("GLBX", &both_legs);
    provider.insert_test_contract(spread, bag.clone());

    if !outrights_first {
        load_legs("COMEX", comex_outrights);
    }
    let mut reversed = bag.clone();

    for leg in &mut reversed.combo_legs {
        leg.action = match leg.action {
            LegAction::Buy => LegAction::Sell,
            _ => LegAction::Buy,
        };
    }

    let matches = provider
        .contract_matches_instrument(&bag, spread_id)
        .unwrap();
    let reversed_matches = provider
        .contract_matches_instrument(&reversed, spread_id)
        .unwrap();
    let resolved = provider.resolve_instrument_id_for_contract(&bag).unwrap();

    assert!(matches);
    assert!(!reversed_matches);
    assert_eq!(resolved, gold_calendar_spread(resolved_venue).0.id());
}
