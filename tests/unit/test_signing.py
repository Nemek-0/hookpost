from app.services.signing import sign, verify

SECRET = "whsec_test_secret"
BODY = b'{"id":"evt_1","type":"invoice.paid"}'
TS = 1_700_000_000


def test_sign_verify_roundtrip() -> None:
    header = sign(SECRET, BODY, timestamp=TS)

    assert header.startswith(f"t={TS},v1=")
    assert verify(SECRET, BODY, header, now=TS)


def test_tampered_body_rejected() -> None:
    header = sign(SECRET, BODY, timestamp=TS)

    assert not verify(SECRET, BODY + b" ", header, now=TS)


def test_wrong_secret_rejected() -> None:
    header = sign("other_secret", BODY, timestamp=TS)

    assert not verify(SECRET, BODY, header, now=TS)


def test_expired_timestamp_rejected() -> None:
    header = sign(SECRET, BODY, timestamp=TS)

    assert not verify(SECRET, BODY, header, now=TS + 301)


def test_malformed_header_rejected() -> None:
    assert not verify(SECRET, BODY, "garbage", now=TS)
