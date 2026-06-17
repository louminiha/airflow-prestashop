import os
import smtplib
import sys
from datetime import datetime
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

try:
    from dotenv import load_dotenv

    load_dotenv()
    print("[✓] Loaded .env file (python-dotenv)")
except ImportError:
    print("[i] python-dotenv not installed — reading env vars directly")

SMTP_HOST = os.environ.get("SMTP_HOST", "smtp.gmail.com")
SMTP_PORT = int(os.environ.get("SMTP_PORT", 587))
SMTP_USER = os.environ.get("SMTP_USER", "")
SMTP_PASSWORD = os.environ.get("SMTP_PASSWORD", "")
REPORT_RECIPIENT = os.environ.get("REPORT_RECIPIENT", "")
REPORT_SENDER = os.environ.get("REPORT_SENDER", SMTP_USER)

missing = []
if not SMTP_USER:
    missing.append("SMTP_USER")
if not SMTP_PASSWORD:
    missing.append("SMTP_PASSWORD")
if not REPORT_RECIPIENT:
    missing.append("REPORT_RECIPIENT")

if missing:
    print(f"\n[✗] Missing required environment variables: {', '.join(missing)}")
    print("Set them in your shell or in a .env file, then re-run.")
    print("\nExample .env file:")
    print("  SMTP_HOST=smtp.gmail.com")
    print("  SMTP_PORT=587")
    print("  SMTP_USER=you@gmail.com")
    print("  SMTP_PASSWORD=your_app_password")
    print("  REPORT_RECIPIENT=recipient@example.com")
    sys.exit(1)

now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

html_body = f"""
<html>
<body style="font-family:Arial,sans-serif;color:#333;max-width:500px;margin:40px auto;">
    <h2 style="color:#27ae60;">✓ SMTP Test — PrestaShop BI Pipeline</h2>
    <p>This is a test email sent by <code>test_smtp.py</code> at <strong>{now}</strong>.</p>
    <p>If you're reading this, your SMTP configuration works correctly and the
    Airflow report task should be able to send emails too.</p>
    <hr style="border:none;border-top:1px solid #eee;margin:20px 0;">
    <p style="color:#999;font-size:12px;">
        SMTP server: {SMTP_HOST}:{SMTP_PORT}<br>
        Sender: {REPORT_SENDER}<br>
        Recipient: {REPORT_RECIPIENT}
    </p>
</body>
</html>
"""

msg = MIMEMultipart()
msg["From"] = REPORT_SENDER
msg["To"] = REPORT_RECIPIENT
msg["Subject"] = f"✓ SMTP Test — PrestaShop BI ({now})"
msg.attach(MIMEText(html_body, "html"))

print(f"\nConnecting to {SMTP_HOST}:{SMTP_PORT} ...")
try:
    with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=30) as server:
        server.ehlo()
        server.starttls()
        server.ehlo()
        print("[✓] TLS started")

        server.login(SMTP_USER, SMTP_PASSWORD)
        print(f"[✓] Logged in as {SMTP_USER}")
        print(f"[✓] Sending test email to {REPORT_RECIPIENT} ...")
        server.send_message(msg)
        print(f"[✓] Test email sent successfully to {REPORT_RECIPIENT}")

except smtplib.SMTPAuthenticationError:
    print("\n[✗] Authentication failed. Common causes:")
    print("    - Wrong email or password")
    print("    - For Gmail: you need an App Password (not your regular password)")
    print("      https://support.google.com/accounts/answer/185833")
    sys.exit(1)
except smtplib.SMTPConnectError as e:
    print(f"\n[✗] Could not connect to {SMTP_HOST}:{SMTP_PORT}")
    print(f"    Error: {e}")
    sys.exit(1)
except smtplib.SMTPException as e:
    print(f"\n[✗] SMTP error: {e}")
    sys.exit(1)
except Exception as e:
    print(f"\n[✗] Unexpected error: {e}")
    sys.exit(1)
