from datetime import datetime
import smtplib
from email.message import EmailMessage
import re


# sender_email = 'noreply.plc@ibgroup.co.in'
# password = 'bcl8vw$j'
# recipient_email = 'ankit.tiwary@thingsi.ai'


class ErrorNotificationService:
    def __init__(self):
        self.sender_email = 'noreply.plc@ibgroup.co.in'
        self.password = 'bcl8vw$j'
        self.recipient_email = 'ankit.tiwary@thingsi.ai'
        # print("-------------------------------------***ERROR_NOTIFICATION_THROUGH_EMAIL***------------------------------------------")

    def email_to_name(self, email: str) -> str:
        # Extract part before '@'
        username = email.split('@')[0]
        
        # Remove digits completely
        username = re.sub(r'\d+', '', username)
        
        # Replace dots, underscores, and hyphens with spaces
        username = re.sub(r'[._-]+', ' ', username)
        
        # Normalize multiple spaces
        username = re.sub(r'\s+', ' ', username).strip()
        
        # Capitalize each word
        name = username.title()
        
        return name
    
    def send_email(self, filename: str, message: str, table_name=None):
        msg = EmailMessage()
        msg['Subject'] = f"[Failure] {filename} - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
        msg['From'] =  f"{self.sender_email}"
        msg['Cc'] =   f"{'abhishek.sahoo@thingsi.ai'}, {'vinod.kothimera@thingsi.ai'}, {'aman.nayak@thingsi.ai'}"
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
            print(f"[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: Email sent to {self.recipient_email}")
        except Exception as e:
            print(f"[ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: Failed to send email: {e}")