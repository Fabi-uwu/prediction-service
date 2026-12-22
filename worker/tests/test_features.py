import pytest

from predictor.features import FEATURE_ORDER, Delivery, InvalidFeatures

VALID = {"distance_km": 12.0, "weight_kg": 2.5, "hour": 18, "day_of_week": 5, "carrier_load": 0.9, "weather": "storm"}


def test_valid_delivery_becomes_vector_in_training_order():
    d = Delivery.from_dict(VALID)
    assert d.vector() == [12.0, 2.5, 18.0, 5.0, 0.9, 2.0]
    assert len(d.vector()) == len(FEATURE_ORDER)


def test_integers_are_accepted_for_float_features():
    assert Delivery.from_dict({**VALID, "distance_km": 12}).distance_km == 12.0


@pytest.mark.parametrize(
    "override",
    [
        {"distance_km": 0},
        {"distance_km": 501},
        {"weight_kg": -1},
        {"hour": 24},
        {"day_of_week": 7},
        {"carrier_load": 1.01},
        {"weather": "snow"},
        {"hour": "18"},
        {"hour": True},
        {"distance_km": None},
    ],
)
def test_out_of_range_or_wrong_type_is_rejected(override):
    with pytest.raises(InvalidFeatures):
        Delivery.from_dict({**VALID, **override})


def test_missing_feature_is_rejected():
    raw = dict(VALID)
    del raw["weather"]
    with pytest.raises(InvalidFeatures, match="weather"):
        Delivery.from_dict(raw)


def test_model_scores_a_batch_consistently(predictor):
    deliveries = [Delivery.from_dict(VALID), Delivery.from_dict({**VALID, "weather": "clear", "hour": 10, "carrier_load": 0.1})]
    batch = predictor.predict(deliveries)
    singles = [predictor.predict([d])[0] for d in deliveries]
    assert batch == singles
    assert batch[0]["late_probability"] > batch[1]["late_probability"]  # storm + rush hour + overload is riskier
    assert all(0 <= r["late_probability"] <= 1 for r in batch)
    assert predictor.predict([]) == []
