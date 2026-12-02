import pytest

from retailpulse.config import config_for


def test_each_environment_gets_its_own_catalog():
    assert config_for("dev").catalog == "retailpulse_dev"
    assert config_for("prod").silver_schema == "retailpulse_prod.silver"


def test_landing_paths_live_in_a_unity_catalog_volume():
    assert config_for("sit").landing_folder("sales_events") == "/Volumes/retailpulse_sit/landing/raw/sales_events"


def test_unknown_environment_is_rejected():
    with pytest.raises(ValueError):
        config_for("qa")
