"""Core's strict registry manifests must accept every top-level key OLC's registry allows.

`lakelogic registry validate` (run by every Studio-generated CI) rejected `quality_coverage`
and `relationships` that OLC allows, so valid blueprint contracts failed CI (2026-12-08).
"""

from olc.models.registry_v1 import OLCDomainV1, OLCSystemV1

from lakelogic.registry.models import DomainManifestV1, SystemManifestV1


def test_every_olc_domain_key_is_accepted_by_the_domain_manifest():
    assert set(OLCDomainV1.model_fields) - set(DomainManifestV1.model_fields) == set()


def test_every_olc_system_key_is_accepted_by_the_system_manifest():
    assert set(OLCSystemV1.model_fields) - set(SystemManifestV1.model_fields) == set()


def test_a_domain_with_quality_coverage_and_relationships_validates():
    m = DomainManifestV1.model_validate(
        {
            "domain": "marketing",
            "quality_coverage": {"silver": {"field_check_target": 0.7}},
            "relationships": [{"from": "customer", "to": "order", "verb": "places"}],
        }
    )
    assert m.quality_coverage["silver"]["field_check_target"] == 0.7


def test_an_unknown_key_is_still_rejected():
    import pytest

    with pytest.raises(ValueError, match="not permitted"):
        DomainManifestV1.model_validate({"domain": "d", "quality_coverge": {}})
