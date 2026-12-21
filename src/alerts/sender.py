import os
import smtplib
import ssl
from dataclasses import dataclass, field
from email.message import EmailMessage

SMTP_TIMEOUT_SECONDS = 30


@dataclass(frozen=True)
class SmtpSettings:
    host: str
    port: int
    user: str
    password: str = field(repr=False)  # keep it out of logs and tracebacks
    sender: str
    recipients: tuple

    @classmethod
    def from_env(cls):
        user = os.getenv("SMTP_USER", "")
        return cls(
            host=os.getenv("SMTP_HOST", ""),
            port=int(os.getenv("SMTP_PORT") or 587),
            user=user,
            password=os.getenv("SMTP_PASSWORD", ""),
            sender=os.getenv("ALERT_EMAIL_FROM") or user,
            recipients=tuple(
                address.strip()
                for address in os.getenv("ALERT_EMAIL_TO", "").split(",")
                if address.strip()
            ),
        )


def send_email(settings, subject, text, html):
    """Send one email and return "SENT", or print it and return "DRY_RUN" when SMTP isn't set up."""
    if not settings.host or not settings.recipients:
        print(f"[dry run] SMTP is not set up, so this email was not sent.\nSubject: {subject}\n\n{text}")
        return "DRY_RUN"

    message = EmailMessage()
    message["Subject"] = subject
    message["From"] = settings.sender
    message["To"] = ", ".join(settings.recipients)
    message.set_content(text)
    message.add_alternative(html, subtype="html")

    with smtplib.SMTP(settings.host, settings.port, timeout=SMTP_TIMEOUT_SECONDS) as smtp:
        smtp.starttls(context=ssl.create_default_context())
        if settings.user:
            smtp.login(settings.user, settings.password)
        smtp.send_message(message)
    return "SENT"
