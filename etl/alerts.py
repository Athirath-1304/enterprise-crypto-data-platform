"""
Alerting module for data quality failures and pipeline issues.
Handles email and logging alerts for failed ETL runs.
"""

import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import logging
from datetime import datetime
from typing import List, Optional
from .utils import get_logger

logger = get_logger("alerts")

class AlertManager:
    """Manages alerts for data quality failures and pipeline issues."""
    
    def __init__(self, email_config: Optional[dict] = None):
        """
        Initialize alert manager.
        
        Args:
            email_config: Dictionary with email configuration
                {
                    'smtp_server': 'smtp.gmail.com',
                    'smtp_port': 587,
                    'username': 'your_email@gmail.com',
                    'password': 'your_app_password',
                    'from_email': 'alerts@yourcompany.com',
                    'to_emails': ['admin@yourcompany.com']
                }
        """
        self.email_config = email_config or {}
        self.alert_history = []
    
    def log_alert(self, message: str, level: str = "ERROR", context: dict = None):
        """
        Log an alert message.
        
        Args:
            message: Alert message
            level: Log level (ERROR, WARNING, INFO)
            context: Additional context data
        """
        timestamp = datetime.utcnow().isoformat()
        alert_data = {
            'timestamp': timestamp,
            'level': level,
            'message': message,
            'context': context or {}
        }
        
        self.alert_history.append(alert_data)
        
        # Log to standard logger
        log_message = f"[ALERT] {message}"
        if context:
            log_message += f" | Context: {context}"
        
        if level == "ERROR":
            logger.error(log_message)
        elif level == "WARNING":
            logger.warning(log_message)
        else:
            logger.info(log_message)
    
    def send_email_alert(self, subject: str, message: str, context: dict = None) -> bool:
        """
        Send email alert.
        
        Args:
            subject: Email subject
            message: Email message
            context: Additional context data
            
        Returns:
            bool: True if email sent successfully, False otherwise
        """
        if not self.email_config:
            logger.warning("Email configuration not provided, skipping email alert")
            return False
        
        try:
            # Create email message
            msg = MIMEMultipart()
            msg['From'] = self.email_config.get('from_email', 'alerts@dataeng.com')
            msg['To'] = ', '.join(self.email_config.get('to_emails', ['admin@dataeng.com']))
            msg['Subject'] = f"[DATA QUALITY ALERT] {subject}"
            
            # Add context to message body
            body = message
            if context:
                body += f"\n\nContext:\n"
                for key, value in context.items():
                    body += f"- {key}: {value}\n"
            
            msg.attach(MIMEText(body, 'plain'))
            
            # Send email
            server = smtplib.SMTP(
                self.email_config.get('smtp_server', 'localhost'),
                self.email_config.get('smtp_port', 25)
            )
            
            if self.email_config.get('username') and self.email_config.get('password'):
                server.starttls()
                server.login(
                    self.email_config['username'],
                    self.email_config['password']
                )
            
            text = msg.as_string()
            server.sendmail(
                self.email_config.get('from_email', 'alerts@dataeng.com'),
                self.email_config.get('to_emails', ['admin@dataeng.com']),
                text
            )
            server.quit()
            
            logger.info("Email alert sent successfully")
            return True
            
        except Exception as e:
            logger.error("Failed to send email alert: %s", str(e))
            return False
    
    def alert_data_quality_failure(self, error_message: str, dag_run_id: str = None, 
                                 task_id: str = None, retry_count: int = 0) -> None:
        """
        Alert for data quality validation failure.
        
        Args:
            error_message: Description of the validation failure
            dag_run_id: Airflow DAG run ID
            task_id: Airflow task ID
            retry_count: Number of retry attempts
        """
        subject = "Data Quality Validation Failed"
        message = f"""
Data quality validation failed in the crypto prices ETL pipeline.

Error: {error_message}

Pipeline Details:
- DAG Run ID: {dag_run_id or 'Unknown'}
- Task ID: {task_id or 'Unknown'}
- Retry Count: {retry_count}
- Timestamp: {datetime.utcnow().isoformat()}

Please investigate the data source and validation rules.
        """
        
        context = {
            'dag_run_id': dag_run_id,
            'task_id': task_id,
            'retry_count': retry_count,
            'error_type': 'data_quality_validation'
        }
        
        # Log the alert
        self.log_alert(f"Data quality validation failed: {error_message}", 
                      level="ERROR", context=context)
        
        # Send email alert
        self.send_email_alert(subject, message, context)
    
    def alert_pipeline_failure(self, error_message: str, dag_run_id: str = None,
                             task_id: str = None, max_retries: int = 0) -> None:
        """
        Alert for pipeline failure after all retries exhausted.
        
        Args:
            error_message: Description of the pipeline failure
            dag_run_id: Airflow DAG run ID
            task_id: Airflow task ID
            max_retries: Maximum number of retries attempted
        """
        subject = "ETL Pipeline Failed - All Retries Exhausted"
        message = f"""
The crypto prices ETL pipeline has failed after all retry attempts.

Error: {error_message}

Pipeline Details:
- DAG Run ID: {dag_run_id or 'Unknown'}
- Task ID: {task_id or 'Unknown'}
- Max Retries: {max_retries}
- Timestamp: {datetime.utcnow().isoformat()}

Manual intervention required to resolve the issue.
        """
        
        context = {
            'dag_run_id': dag_run_id,
            'task_id': task_id,
            'max_retries': max_retries,
            'error_type': 'pipeline_failure'
        }
        
        # Log the alert
        self.log_alert(f"Pipeline failed after all retries: {error_message}", 
                      level="ERROR", context=context)
        
        # Send email alert
        self.send_email_alert(subject, message, context)

# Global alert manager instance
alert_manager = AlertManager()

def get_alert_manager() -> AlertManager:
    """Get the global alert manager instance."""
    return alert_manager
