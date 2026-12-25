import subprocess

import pytest

import keychain


def test_parse_ref_accepts_bare_names():
    assert keychain.parse_ref("factory-ai-email-imap") == "factory-ai-email-imap"
    assert keychain.parse_ref("  factory-ai-smtp  ") == "factory-ai-smtp"


def test_parse_ref_rejects_inline_urls_and_empty():
    with pytest.raises(ValueError):
        keychain.parse_ref("smtp://user:pass@host")
    with pytest.raises(ValueError):
        keychain.parse_ref("keychain:factory-ai-email-imap")
    with pytest.raises(ValueError):
        keychain.parse_ref("")
    with pytest.raises(ValueError):
        keychain.parse_ref("   ")
    with pytest.raises(ValueError):
        keychain.parse_ref("has space")
    with pytest.raises(ValueError):
        keychain.parse_ref(123)


def test_env_var_for_ref_folds_to_scoped_name():
    # The name is the fixed prefix plus the folded FULL ref — production
    # refs start with "factory-ai-", so that segment appears twice.
    assert keychain.env_var_for_ref("factory-ai-email-imap") == "FUSION_FACTORY_AI_FACTORY_AI_EMAIL_IMAP"
    assert keychain.env_var_for_ref("KC.Item.1") == "FUSION_FACTORY_AI_KC_ITEM_1"


def test_resolve_secret_prefers_scoped_env_override(monkeypatch):
    monkeypatch.setenv("FUSION_FACTORY_AI_TEST_REF", "from-env")
    called = False

    def fail_run(*args, **kwargs):
        nonlocal called
        called = True
        raise AssertionError("security must not run when the env override is set")

    monkeypatch.setattr(keychain.subprocess, "run", fail_run)
    assert keychain.resolve_secret("test-ref") == "from-env"
    assert called is False


def test_resolve_secret_falls_back_to_keychain(monkeypatch):
    monkeypatch.delenv("FUSION_FACTORY_AI_KC_REF", raising=False)

    def fake_run(cmd, **kwargs):
        assert cmd[:3] == ["/usr/bin/security", "find-generic-password", "-s"]
        assert cmd[3] == "kc-ref"
        return subprocess.CompletedProcess(cmd, 0, stdout="from-keychain\n", stderr="")

    monkeypatch.setattr(keychain.subprocess, "run", fake_run)
    assert keychain.resolve_secret("kc-ref") == "from-keychain"


def test_resolve_secret_raises_when_item_missing(monkeypatch):
    monkeypatch.delenv("FUSION_FACTORY_AI_ABSENT_REF", raising=False)

    def fake_run(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 44, stdout="", stderr="not found")

    monkeypatch.setattr(keychain.subprocess, "run", fake_run)
    with pytest.raises(KeyError):
        keychain.resolve_secret("absent-ref")
