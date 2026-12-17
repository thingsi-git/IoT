from datetime import datetime
import smtplib
from email.message import EmailMessage


# sender_email = 'noreply.plc@ibgroup.co.in'
# password = 'bcl8vw$j'
# recipient_email = 'ankit.tiwary@thingsi.ai'


class ErrorNotificationService:

    def __init__(self):
        self.sender_email = 'noreply.plc@ibgroup.co.in'
        self.password = 'bcl8vw$j'
        self.recipient_email = 'ankit.tiwary@thingsi.ai'
        # self.recipient_email = 'abhishek.sahoo@thingsi.ai'

    def send_email(self, filename: str, message: str, table_name=None):
        msg = EmailMessage()
        msg['Subject'] = f"[Failure] {filename} - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
        msg['From'] =  f"{self.sender_email}"
        msg['Cc'] =  f"{'vinod.kothimera@thingsi.ai'},{'abhishek.sahoo@thingsi.ai'}"
        msg['To'] = self.recipient_email

        # HTML version
        msg.add_alternative(f"""
        <html>
            <body>
                <p>Hi Team,</p>
                <p><b>In '{filename}' has failed.</b></p>
                <p>{message}</p>
                <p>Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</p>
                <p>Best regards,<br>ThingsI Team.</p>
            </body>
        </html>
        """, subtype="html")
        try:
            # with smtplib.SMTP_SSL('smtp.gmail.com', 465) as smtp:
            with smtplib.SMTP('mail.ibgroup.co.in', 587) as smtp:
                smtp.login(self.sender_email, self.password)
                smtp.send_message(msg)
            print(f"Email sent to {self.recipient_email}")
        except Exception as e:
            print(f"Failed to send email: {e}")
