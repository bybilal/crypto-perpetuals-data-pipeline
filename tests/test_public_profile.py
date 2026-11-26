"""A public checkout can render proposals and read publications without a host deployment."""
import pytest

from crypto_pipeline.parallel import binding_gates, completed_canary, one_slot


def test_unbound_installation_rejects_live_entrypoints(tmp_path):
    with pytest.raises(ValueError, match="production installation"):
        one_slot.production_root()
    with pytest.raises(ValueError, match="production root"):
        binding_gates.Deployment(tmp_path, "production")
    with pytest.raises(ValueError, match="trusted production proof"):
        completed_canary.publication(tmp_path, {}, {}, {}, {})
    assert list(tmp_path.iterdir()) == []
