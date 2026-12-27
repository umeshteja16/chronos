use chronos_core::{
    DecimalError, DecimalScale, EventHeader, ExchangeId, InstrumentId, LevelUpdate,
    MarketValueError, Price, Quantity, RecordingSequence, Side, SourceSequence, Timestamp, Trade,
    TradeId,
};

#[test]
fn decimal_parsing_uses_the_instrument_scale_exactly() {
    let price_scale = DecimalScale::new(2).unwrap();
    let quantity_scale = DecimalScale::new(8).unwrap();
    let price = Price::parse("+95000.25", price_scale).unwrap();
    let quantity = Quantity::parse("0.015", quantity_scale).unwrap();
    assert_eq!(price.atoms(), 9_500_025);
    assert_eq!(quantity.atoms(), 1_500_000);
    assert_eq!(price.display(price_scale).to_string(), "95000.25");
    assert_eq!(quantity.display(quantity_scale).to_string(), "0.01500000");
    assert_eq!(
        Quantity::parse("-0.00000000", quantity_scale).unwrap(),
        Quantity::from_atoms(0)
    );
}

#[test]
fn signed_values_round_trip_at_every_scale() {
    for places in 0..=DecimalScale::MAX {
        let scale = DecimalScale::new(places).unwrap();
        for atoms in [i64::MIN, -1_000_003, -1, 0, 1, 1_000_003, i64::MAX] {
            let price = Price::from_atoms(atoms);
            let quantity = Quantity::from_atoms(atoms);
            assert_eq!(
                Price::parse(&price.display(scale).to_string(), scale),
                Ok(price)
            );
            assert_eq!(
                Quantity::parse(&quantity.display(scale).to_string(), scale),
                Ok(quantity)
            );
        }
    }
}

#[test]
fn rejects_invalid_scales_syntax_precision_and_overflow() {
    assert_eq!(DecimalScale::new(19), Err(DecimalError::InvalidScale));
    let scale = DecimalScale::new(2).unwrap();
    for invalid in [
        "", "+", "-", ".1", "1.", "--1", "1e2", "1.2.3", " 1", "1 ", "١",
    ] {
        assert_eq!(
            Price::parse(invalid, scale),
            Err(DecimalError::InvalidSyntax)
        );
    }
    assert_eq!(
        Price::parse("0.010", scale),
        Err(DecimalError::ExcessPrecision)
    );
    for overflow in [
        "92233720368547758.08",
        "-92233720368547758.09",
        "1000000000000000000000",
    ] {
        assert_eq!(Price::parse(overflow, scale), Err(DecimalError::Overflow));
    }
}

#[test]
fn trade_and_level_quantities_have_distinct_validation() {
    let price = Price::from_atoms(1);
    let zero = Quantity::from_atoms(0);
    let negative = Quantity::from_atoms(-1);
    let positive = Quantity::from_atoms(2);

    let trade = Trade::new(TradeId(7), Some(Side::Buy), price, positive).unwrap();
    assert_eq!((trade.price(), trade.quantity()), (price, positive));
    for quantity in [zero, negative] {
        assert_eq!(
            Trade::new(TradeId(7), None, price, quantity),
            Err(MarketValueError::NonPositiveTradeQuantity)
        );
    }
    let deletion = LevelUpdate::new(Side::Sell, price, zero).unwrap();
    assert_eq!((deletion.price(), deletion.quantity()), (price, zero));
    assert_eq!(
        LevelUpdate::new(Side::Sell, price, negative),
        Err(MarketValueError::NegativeLevelQuantity)
    );
    for invalid_price in [Price::from_atoms(-1), Price::from_atoms(0)] {
        assert_eq!(
            Trade::new(TradeId(7), None, invalid_price, positive),
            Err(MarketValueError::NonPositivePrice)
        );
        assert_eq!(
            LevelUpdate::new(Side::Buy, invalid_price, positive),
            Err(MarketValueError::NonPositivePrice)
        );
    }
}

#[test]
fn recording_order_uses_receive_time_and_breaks_ties_with_recording_sequence() {
    let first = EventHeader {
        exchange: ExchangeId(1),
        instrument: InstrumentId(2),
        exchange_time: Timestamp(20),
        receive_time: Timestamp(100),
        source_sequence: Some(SourceSequence(80)),
        recording_sequence: RecordingSequence(7),
    };
    let second = EventHeader {
        exchange_time: Timestamp(10),
        source_sequence: Some(SourceSequence(70)),
        recording_sequence: RecordingSequence(8),
        ..first
    };
    assert!(first.recording_key() < second.recording_key());
}
