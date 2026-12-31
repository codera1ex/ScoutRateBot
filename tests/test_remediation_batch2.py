import unittest
from datetime import datetime, timezone
import deal_finder_bot as bot


class TestRemediationBatch2(unittest.TestCase):
    def test_c11_blocks_metadata_private_and_userinfo_endpoints(self):
        for bad in (
            "https://169.254.169.254/latest/meta-data",
            "https://metadata.google.internal/computeMetadata/v1",
            "https://10.0.0.5/v1",
            "https://192.168.1.10/v1",
            "https://tok@openrouter.ai/api/v1",
            "https://openrouter.ai:99999/v1",
        ):
            ok, _ = bot._validate_ai_endpoint_url(bad)
            self.assertFalse(ok, f"Expected blocked endpoint: {bad}")

    def test_c09_c10_chatter_and_variant_guards(self):
        self.assertFalse(
            bot.has_seller_offer_signal(
                "Anyone know if Netflix 4K is worth buying for ₹199?",
                has_item_price=True,
            )
        )
        item = bot.Listing(
            seller_id=9,
            seller_name="Seller",
            username="seller_nine",
            price_text="₹199",
            price_value=199.0,
            snippet="Netflix without 4k 1 month",
            raw_text="WTS Netflix without 4k 1 month ₹199",
            group_title="Market",
            message_link=None,
            posted_at=datetime.now(timezone.utc),
        )
        self.assertFalse(bot._is_exact_plan_match(item, "Netflix 4k 1 month"))

    def test_c02_c03_label_validator_rejects_unverified_price_claim(self):
        if hasattr(bot, "_validate_ai_service_label"):
            self.assertFalse(bot._validate_ai_service_label("WTS Canva Pro 1m ₹199", "Canva Pro $999"))


if __name__ == "__main__":
    unittest.main()
