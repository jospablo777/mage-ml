"""
Email through SMTP (services/email/email.py): with TLS and a login when the settings have a
user, a timeout for a server that does not answer, and the connection closed on a failure
(I-910).
"""
import smtplib
import socket
import threading
import time
import unittest
from unittest.mock import MagicMock, patch

from mage_ai.services.email import email as email_module
from mage_ai.services.email.email import EmailConfig, send_email


def smtp_mock():
    smtp = MagicMock()
    server = smtp.return_value.__enter__.return_value
    return smtp, server


class TestEmailSending(unittest.TestCase):
    def test_send_email_successful(self):
        config = EmailConfig(
            smtp_mail_from='sender@example.com',
            to_emails=['recipient@example.com'],
            smtp_host='smtp.example.com',
            smtp_port=587,
            smtp_user='username',
            smtp_password='password'
        )
        smtp, server = smtp_mock()
        with patch('smtplib.SMTP', smtp):
            send_email(config, 'Test Subject', 'This is a test message', verbose=False)

        smtp.assert_called_once_with('smtp.example.com', 587,
                                     timeout=email_module.SMTP_TIMEOUT_SECONDS)
        server.starttls.assert_called_once()
        server.login.assert_called_once_with('username', 'password')
        server.send_message.assert_called_once()
        smtp.return_value.__exit__.assert_called_once()

    def test_send_email_no_tls(self):
        config = EmailConfig(
            smtp_mail_from='sender@example.com',
            to_emails=['recipient@example.com'],
            smtp_host='smtp.example.com',
            smtp_port=25,
        )
        smtp, server = smtp_mock()
        with patch('smtplib.SMTP', smtp):
            send_email(config, 'Test Subject', 'This is a test message', verbose=False)

        smtp.assert_called_once_with('smtp.example.com', 25,
                                     timeout=email_module.SMTP_TIMEOUT_SECONDS)
        self.assertEqual(server.starttls.called, False)
        self.assertEqual(server.login.called, False)
        server.send_message.assert_called_once()

    def test_send_email_missing_subject_or_message(self):
        config = EmailConfig(
            smtp_mail_from='sender@example.com',
            to_emails=['recipient@example.com'],
            smtp_host='smtp.example.com',
            smtp_port=587,
            smtp_user='your_username',
            smtp_password='your_password'
        )
        with patch('smtplib.SMTP') as smtp:
            send_email(config, None, 'Test message', verbose=False)
        self.assertEqual(smtp.called, False)

    def test_a_failed_login_closes_the_connection(self):
        config = EmailConfig(
            smtp_mail_from='sender@example.com', to_emails=['a@example.com'],
            smtp_host='smtp.example.com', smtp_port=587, smtp_user='u', smtp_password='p',
        )
        smtp, server = smtp_mock()
        server.login.side_effect = OSError('authentication failed')
        with patch('smtplib.SMTP', smtp), self.assertRaisesRegex(OSError, 'authentication'):
            send_email(config, 'subject', 'message', verbose=False)
        smtp.return_value.__exit__.assert_called_once()
        server.send_message.assert_not_called()

    def test_a_server_that_never_answers_times_out(self):
        listener = socket.socket()
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        accepted = []
        stop = threading.Event()

        def accept():
            connection, _ = listener.accept()
            accepted.append(connection)
            stop.wait(10)
            connection.close()

        threading.Thread(target=accept, daemon=True).start()
        self.addCleanup(listener.close)
        self.addCleanup(stop.set)
        config = EmailConfig(
            smtp_mail_from='sender@example.com', to_emails=['a@example.com'],
            smtp_host='127.0.0.1', smtp_port=listener.getsockname()[1],
        )
        started = time.monotonic()
        with patch.object(email_module, 'SMTP_TIMEOUT_SECONDS', 1), \
                self.assertRaisesRegex((smtplib.SMTPServerDisconnected, TimeoutError),
                                       'timed out'):
            send_email(config, 'subject', 'message', verbose=False)
        self.assertLess(time.monotonic() - started, 5)
        self.assertEqual(len(accepted), 1)
