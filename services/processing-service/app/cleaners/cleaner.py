import re
import unicodedata
from bs4 import BeautifulSoup

class DocumentCleaner:
    @staticmethod
    def strip_html(text: str) -> str:
        if not text:
            return ""
        soup = BeautifulSoup(text, "html.parser")
        return soup.get_text(separator=" ")

    @staticmethod
    def normalize_unicode(text: str) -> str:
        if not text:
            return ""
        return unicodedata.normalize("NFC", text)

    @staticmethod
    def remove_pii(text: str) -> str:
        if not text:
            return ""
        # Let's scrub out any email addresses for privacy
        text = re.sub(r'[\w\.-]+@[\w\.-]+\.\w+', '[EMAIL_REMOVED]', text)
        # Let's hide phone numbers too (just US formats for now, but we can add more later)
        text = re.sub(r'\b\d{3}[-.]?\d{3}[-.]?\d{4}\b', '[PHONE_REMOVED]', text)
        return text

    @classmethod
    def clean(cls, text: str) -> str:
        text = cls.strip_html(text)
        text = cls.normalize_unicode(text)
        text = cls.remove_pii(text)
        # Clean up any weird, extra spaces to keep the text neat
        text = re.sub(r'\s+', ' ', text).strip()
        return text
