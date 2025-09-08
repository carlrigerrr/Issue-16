from PySide6.QtWidgets import (
    QDialog, QVBoxLayout, QHBoxLayout, QLabel, QPushButton, 
    QLineEdit, QTextEdit, QGroupBox, QMessageBox
)
from PySide6.QtCore import Qt, QTimer
from PySide6.QtGui import QFont
from PySide6.QtWidgets import QApplication

class ManualAuthDialog(QDialog):
    """Dialog for manual YouTube authentication"""
    
    def __init__(self, auth_url, parent=None):
        super().__init__(parent)
        self.auth_url = auth_url
        self.auth_code = None
        
        self.setWindowTitle("📺 Manual YouTube Authentication")
        self.setModal(True)
        self.resize(600, 400)
        
        self.setup_ui()
    
    def setup_ui(self):
        """Setup the manual authentication UI"""
        layout = QVBoxLayout(self)
        
        # Title
        title = QLabel("📺 Manual YouTube Authentication")
        title.setFont(QFont("Arial", 14, QFont.Bold))
        title.setAlignment(Qt.AlignCenter)
        layout.addWidget(title)
        
        # Instructions
        instructions_group = QGroupBox("📝 Instructions")
        instructions_layout = QVBoxLayout(instructions_group)
        
        instructions = QLabel(
            "1. Click 'Copy URL' or manually copy the URL below\n"
            "2. Open the URL in your preferred browser\n"
            "3. Sign in to your Google account if needed\n"
            "4. Grant permissions to the application\n"
            "5. Copy the authorization code shown in the browser\n"
            "6. Paste the code in the field below and click 'Authenticate'"
        )
        instructions.setWordWrap(True)
        instructions_layout.addWidget(instructions)
        layout.addWidget(instructions_group)
        
        # URL Section
        url_group = QGroupBox("🔗 Authorization URL")
        url_layout = QVBoxLayout(url_group)
        
        # URL display
        self.url_text = QTextEdit()
        self.url_text.setPlainText(self.auth_url)
        self.url_text.setReadOnly(True)
        self.url_text.setMaximumHeight(80)
        self.url_text.setStyleSheet("""
            QTextEdit {
                font-family: monospace;
                font-size: 10px;
                background-color: #f0f0f0;
                border: 1px solid #ccc;
                padding: 5px;
            }
        """)
        url_layout.addWidget(self.url_text)
        
        # Copy URL button
        url_button_layout = QHBoxLayout()
        
        self.copy_url_btn = QPushButton("📋 Copy URL")
        self.copy_url_btn.clicked.connect(self.copy_url)
        self.copy_url_btn.setStyleSheet("""
            QPushButton {
                background-color: #2196F3;
                color: white;
                border: none;
                padding: 8px 16px;
                border-radius: 4px;
                font-weight: bold;
            }
            QPushButton:hover {
                background-color: #1976D2;
            }
        """)
        url_button_layout.addWidget(self.copy_url_btn)
        
        self.open_browser_btn = QPushButton("🌐 Open in Browser")
        self.open_browser_btn.clicked.connect(self.open_in_browser)
        self.open_browser_btn.setStyleSheet("""
            QPushButton {
                background-color: #4CAF50;
                color: white;
                border: none;
                padding: 8px 16px;
                border-radius: 4px;
                font-weight: bold;
            }
            QPushButton:hover {
                background-color: #45a049;
            }
        """)
        url_button_layout.addWidget(self.open_browser_btn)
        
        url_button_layout.addStretch()
        url_layout.addLayout(url_button_layout)
        
        layout.addWidget(url_group)
        
        # Authorization Code Section
        code_group = QGroupBox("🔑 Authorization Code")
        code_layout = QVBoxLayout(code_group)
        
        code_instruction = QLabel("Paste the authorization code from your browser:")
        code_layout.addWidget(code_instruction)
        
        self.code_input = QLineEdit()
        self.code_input.setPlaceholderText("Enter the authorization code here...")
        self.code_input.setStyleSheet("""
            QLineEdit {
                padding: 8px;
                font-size: 12px;
                border: 2px solid #ccc;
                border-radius: 4px;
            }
            QLineEdit:focus {
                border-color: #2196F3;
            }
        """)
        code_layout.addWidget(self.code_input)
        
        layout.addWidget(code_group)
        
        # Buttons
        button_layout = QHBoxLayout()
        
        self.authenticate_btn = QPushButton("✅ Authenticate")
        self.authenticate_btn.clicked.connect(self.authenticate)
        self.authenticate_btn.setStyleSheet("""
            QPushButton {
                background-color: #FF0000;
                color: white;
                border: none;
                padding: 10px 20px;
                border-radius: 6px;
                font-weight: bold;
                font-size: 12px;
            }
            QPushButton:hover {
                background-color: #CC0000;
            }
            QPushButton:disabled {
                background-color: #BDBDBD;
            }
        """)
        button_layout.addWidget(self.authenticate_btn)
        
        self.cancel_btn = QPushButton("❌ Cancel")
        self.cancel_btn.clicked.connect(self.reject)
        button_layout.addWidget(self.cancel_btn)
        
        layout.addLayout(button_layout)
    
    def copy_url(self):
        """Copy URL to clipboard"""
        clipboard = QApplication.clipboard()
        clipboard.setText(self.auth_url)
        
        # Update button text temporarily
        original_text = self.copy_url_btn.text()
        self.copy_url_btn.setText("✅ Copied!")
        self.copy_url_btn.setEnabled(False)
        
        # Reset after 2 seconds
        QTimer.singleShot(2000, lambda: self.reset_copy_button(original_text))
    
    def reset_copy_button(self, original_text):
        """Reset copy button text"""
        self.copy_url_btn.setText(original_text)
        self.copy_url_btn.setEnabled(True)
    
    def open_in_browser(self):
        """Open URL in default browser"""
        import webbrowser
        webbrowser.open(self.auth_url)
    
    def authenticate(self):
        """Validate and return the authorization code"""
        auth_code = self.code_input.text().strip()
        
        if not auth_code:
            QMessageBox.warning(self, "No Code", "Please enter the authorization code.")
            return
        
        self.auth_code = auth_code
        self.accept()
    
    def get_auth_code(self):
        """Get the entered authorization code"""
        return self.auth_code