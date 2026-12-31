import unittest
import deal_finder_bot as bot


def _valid_env(**overrides) -> dict[str, str]:
    base = {
        "API_ID": "123456",
        "API_HASH": "abcdef1234567890",
        "BOT_TOKEN": "123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11",
        "SESSION_STRINGS": "dummy_session_string_1",
    }
    base.update(overrides)
    return base


class TestPhase0ConfigValidation(unittest.TestCase):
    def test_valid_minimal_config_allows_empty_admins(self):
        bot.validate_config_env(_valid_env())
        self.assertEqual(bot._parse_admin_ids(""), [])

    def test_missing_required_fields_fail_closed(self):
        with self.assertRaises(ValueError) as ctx:
            bot.validate_config_env({})
        msg = str(ctx.exception)
        for key in ("API_ID", "API_HASH", "BOT_TOKEN", "SESSION_STRINGS"):
            self.assertIn(key, msg)

    def test_invalid_admin_ids_rejected(self):
        for bad in ("abc", "123,xyz", "0", "-100123"):
            with self.assertRaises(ValueError) as ctx:
                bot.validate_config_env(_valid_env(ADMIN_IDS=bad))
            self.assertIn("ADMIN_IDS", str(ctx.exception))

    def test_valid_admin_ids_accepted(self):
        bot.validate_config_env(_valid_env(ADMIN_IDS="111111, 222222"))

    def test_invalid_int_and_out_of_range_rejected(self):
        with self.assertRaises(ValueError) as ctx:
            bot.validate_config_env(_valid_env(LOOKBACK_HOURS="99", CACHE_TTL_SECONDS="abc"))
        msg = str(ctx.exception)
        self.assertIn("LOOKBACK_HOURS", msg)
        self.assertIn("CACHE_TTL_SECONDS", msg)

    def test_invalid_float_and_nan_rejected(self):
        for bad in ("0.2", "30.0", "nan", "inf", "fast"):
            with self.assertRaises(ValueError) as ctx:
                bot.validate_config_env(_valid_env(AI_TIMEOUT_SECONDS=bad))
            self.assertIn("AI_TIMEOUT_SECONDS", str(ctx.exception))

    def test_invalid_bool_and_url_and_groups_rejected(self):
        with self.assertRaises(ValueError) as ctx:
            bot.validate_config_env(
                _valid_env(
                    AI_FILTER_ENABLED="maybe",
                    AI_API_BASE_URL="ftp://bad.example.com",
                    TARGET_GROUPS="bad group name!",
                )
            )
        msg = str(ctx.exception)
        self.assertIn("AI_FILTER_ENABLED", msg)
        self.assertIn("AI_API_BASE_URL", msg)
        self.assertIn("TARGET_GROUPS", msg)


if __name__ == "__main__":
    unittest.main()
