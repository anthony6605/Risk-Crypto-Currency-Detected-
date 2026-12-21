import smtplib

import pytest

from src.alerts.sender import SmtpSettings, send_email

SMTP_VARIABLES = [
    "SMTP_HOST", "SMTP_PORT", "SMTP_USER", "SMTP_PASSWORD", "ALERT_EMAIL_FROM", "ALERT_EMAIL_TO",
]


class FakeSmtp:
    calls = []

    def __init__(self, host, port, timeout):
        self.calls.append(("connect", host, port, timeout))

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def starttls(self, context=None):
        self.calls.append(("starttls",))

    def login(self, user, password):
        self.calls.append(("login", user, password))

    def send_message(self, message):
        self.calls.append(("send", message))


@pytest.fixture
def smtp(monkeypatch):
    monkeypatch.setattr(FakeSmtp, "calls", [])
    monkeypatch.setattr(smtplib, "SMTP", FakeSmtp)
    for name in SMTP_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    return FakeSmtp


def test_without_smtp_settings_the_email_is_only_printed(smtp, capsys):
    settings = SmtpSettings.from_env()
    assert send_email(settings, "Subject line", "Body text", "<p>Body</p>") == "DRY_RUN"
    assert smtp.calls == []
    output = capsys.readouterr().out
    assert "Subject line" in output and "Body text" in output


def test_empty_values_from_docker_compose_are_a_dry_run(smtp, monkeypatch):
    for name in SMTP_VARIABLES:
        monkeypatch.setenv(name, "")
    settings = SmtpSettings.from_env()
    assert settings.port == 587
    assert send_email(settings, "s", "t", "h") == "DRY_RUN"


def test_email_is_sent_over_tls_to_every_recipient(smtp, monkeypatch):
    monkeypatch.setenv("SMTP_HOST", "smtp.example.com")
    monkeypatch.setenv("SMTP_USER", "me@example.com")
    monkeypatch.setenv("SMTP_PASSWORD", "app-password")
    monkeypatch.setenv("ALERT_EMAIL_TO", "a@example.com, b@example.com")

    settings = SmtpSettings.from_env()
    assert "app-password" not in repr(settings)
    assert send_email(settings, "Subject", "Text body", "<p>HTML body</p>") == "SENT"

    # TLS has to start before the password is sent
    assert [call[0] for call in smtp.calls] == ["connect", "starttls", "login", "send"]
    assert smtp.calls[0] == ("connect", "smtp.example.com", 587, 30)
    assert smtp.calls[2] == ("login", "me@example.com", "app-password")
    message = smtp.calls[3][1]
    assert message["To"] == "a@example.com, b@example.com"
    assert message["From"] == "me@example.com"
    assert message.get_content_type() == "multipart/alternative"
