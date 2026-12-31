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


class TestRemediationPhase0ConfigAndAdmin(unittest.TestCase):
    def test_env_example_has_blank_admin_ids_and_valid_lookback(self):
        from pathlib import Path
        content = Path(".env.example").read_text(encoding="utf-8")
        lines = [ln.strip() for ln in content.splitlines() if ln.strip() and not ln.strip().startswith("#")]
        self.assertIn("ADMIN_IDS=", lines)
        self.assertFalse(any(ln.startswith("ADMIN_IDS=") and len(ln) > len("ADMIN_IDS=") for ln in lines))
        self.assertIn("LOOKBACK_HOURS=12", lines)

    def test_duplicate_and_malformed_admin_ids_rejected_and_empty_denies_all(self):
        for bad in ("111111,111111", "111111,,222222", ",111111", "111111,", "0"):
            with self.assertRaises(ValueError) as ctx:
                bot.validate_config_env(_valid_env(ADMIN_IDS=bad))
            self.assertIn("ADMIN_IDS", str(ctx.exception))

        self.assertFalse(bot.is_admin_user(123456789, admin_ids=[]))
        self.assertFalse(bot.is_admin_user(None, admin_ids=[111111]))
        self.assertFalse(bot.is_admin_user(222222, admin_ids=[111111]))
        self.assertTrue(bot.is_admin_user(111111, admin_ids=[111111]))

    def test_all_numeric_and_float_knobs_validated_and_non_finite_safe(self):
        for key, bad in (
            ("MAX_CONCURRENT_CHATS", "0"),
            ("MAX_CONCURRENT_CHATS", "99"),
            ("RESULTS_PER_PAGE", "11"),
            ("USER_COOLDOWN_SECONDS", "abc"),
            ("CHAT_SCAN_TIMEOUT_SECONDS", "nan"),
            ("LIVE_SEARCH_TIMEOUT_SECONDS", "inf"),
            ("USD_TO_INR_RATE", "-5"),
            ("AI_TIMEOUT_SECONDS", "inf"),
            ("AI_CONSENT_CONFIRMED", "maybe"),
            ("SUPPORT_GROUP_URL", "ftp://bad"),
        ):
            with self.assertRaises(ValueError) as ctx:
                bot.validate_config_env(_valid_env(**{key: bad}))
            self.assertIn(key, str(ctx.exception))

        # Module-level _env_int / _env_float must not raise OverflowError on inf/nan
        import os
        from unittest.mock import patch
        with patch.dict(os.environ, {"TEST_INT_INF": "inf", "TEST_FLT_NAN": "nan"}):
            self.assertEqual(bot._env_int("TEST_INT_INF", 7), 7)
            self.assertEqual(bot._env_float("TEST_FLT_NAN", 2.5), 2.5)
