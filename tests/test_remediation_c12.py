import unittest
from datetime import datetime, timezone
import deal_finder_bot as bot


class TestRemediationCombinedC01ToC12(unittest.TestCase):
    def test_ai_endpoint_validator_blocks_insecure_and_credentialed_urls(self):
        self.assertEqual(bot._validate_ai_endpoint_url("https://openrouter.ai/api/v1"), (True, ""))
        self.assertEqual(bot._validate_ai_endpoint_url("http://127.0.0.1:8080/v1"), (True, ""))
        ok, _ = bot._validate_ai_endpoint_url("http://openrouter.ai/api/v1")
        self.assertFalse(ok)
        ok_cred, _ = bot._validate_ai_endpoint_url("https://user:pass@openrouter.ai/api/v1")
        self.assertFalse(ok_cred)

    def test_negated_plan_variant_is_not_exact_match(self):
        item = bot.Listing(
            seller_id=1,
            seller_name="Seller",
            username="seller_one",
            price_text="₹150",
            price_value=150.0,
            snippet="Netflix no 4k 1 month",
            raw_text="WTS Netflix no 4k 1 month ₹150",
            group_title="Market",
            message_link=None,
            posted_at=datetime.now(timezone.utc),
        )
        self.assertFalse(bot._is_exact_plan_match(item, "Netflix 4k 1 month"))

    def test_oversized_numeric_config_returns_validation_error(self):
        env = {
            "API_ID": "123456",
            "API_HASH": "hash",
            "BOT_TOKEN": "123456:token",
            "SESSION_STRINGS": "sess1",
            "CACHE_TTL_SECONDS": "9" * 120,
        }
        with self.assertRaises(ValueError) as ctx:
            bot.validate_config_env(env)
        self.assertIn("CACHE_TTL_SECONDS", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
