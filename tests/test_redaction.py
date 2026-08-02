from app.application.jobs import build_redaction_service
from app.domain.redaction import PRC_ID_PATTERN, MOBILE_PHONE_PATTERN, RedactionRule


def test_prc_id_pattern_matches():
    assert PRC_ID_PATTERN.search("身份证号 110101199001011234 记录")
    assert PRC_ID_PATTERN.search("11010119900101123X")


def test_mobile_pattern_matches():
    assert MOBILE_PHONE_PATTERN.search("电话 13800138000 联系")
    assert not MOBILE_PHONE_PATTERN.search("12345678901")


def test_r1_only_redacts_prc_id():
    rule = RedactionRule(version="R1", types=("PRC_ID",))
    out = rule.redact("身份证号 110101199001011234 电话 13800138000")
    assert "[REDACTED:PRC_ID]" in out
    assert "13800138000" in out


def test_r2_redacts_prc_id_and_mobile():
    rule = RedactionRule(version="R2", types=("PRC_ID", "MOBILE_PHONE"), succeeds="R1")
    out = rule.redact("身份证号 110101199001011234 电话 13800138000")
    assert "110101199001011234" not in out
    assert "13800138000" not in out
    assert "[REDACTED:PRC_ID]" in out
    assert "[REDACTED:MOBILE_PHONE]" in out


def test_latest_version_resolves_chain(catalog):
    svc = build_redaction_service(catalog)
    assert svc.latest_version == "R2"


def test_redaction_is_deterministic():
    rule = RedactionRule(version="R2", types=("PRC_ID", "MOBILE_PHONE"))
    text = "身份证号 110101199001011234 电话 13800138000"
    assert rule.redact(text) == rule.redact(text)
