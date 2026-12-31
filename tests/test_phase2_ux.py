import re
import unittest
from datetime import datetime, timedelta, timezone
import deal_finder_bot as bot


def _make_listing(
    *,
    seller_id: int,
    username: str,
    snippet: str,
    price_text=None,
    price_value=None,
    minutes_ago: int = 0,
) -> bot.Listing:
    return bot.Listing(
        seller_id=seller_id,
        seller_name=f"Seller {seller_id}",
        username=username,
        price_text=price_text,
        price_value=price_value,
        snippet=snippet,
        raw_text=f"WTS {snippet} {price_text or ''}".strip(),
        group_title="Authorized Market",
        message_link=None,
        posted_at=datetime.now(timezone.utc) - timedelta(minutes=minutes_ago),
    )


class TestPhase2UXAndResultIntegrity(unittest.TestCase):
    def test_pagination_never_skips_or_repeats_when_cards_hit_char_limit(self):
        # #4: Long snippets force char-limit splits earlier than RESULTS_PER_PAGE
        items = [
            _make_listing(
                seller_id=100 + i,
                username=f"seller_{i}",
                snippet=f"Canva Pro Plan #{i} " + ("x" * 130),
                price_text=f"₹{100 + i * 10}",
                price_value=float(100 + i * 10),
            )
            for i in range(1, 9)
        ]
        session = bot.EphemeralCache(ttl_seconds=120).put(1, "canva pro", list(items))
        pages = bot._build_result_pages(session.listings, session.query, per_page=5, max_chars=900, header_reserve=120)
        self.assertGreater(len(pages), 2)

        seen_indices = []
        seen_usernames = []
        for pg_no in range(1, len(pages) + 1):
            text, _kb = bot.format_results_page(session, page=pg_no, per_page=5, max_chars=900)
            for m in re.finditer(r"<b>(\d+)\.\s+Seller\s+\d+</b>", text):
                seen_indices.append(int(m.group(1)))
            for m in re.finditer(r"@(seller_\d+)", text):
                seen_usernames.append(m.group(1))

        self.assertEqual(seen_indices, list(range(1, 9)))
        self.assertEqual(len(seen_usernames), 8)
        self.assertEqual(len(set(seen_usernames)), 8)

    def test_dedup_preserves_distinct_sellers_and_distinct_plans_from_same_seller(self):
        # #9: Two different sellers with identical text must BOTH stay
        a1 = _make_listing(seller_id=1, username="alice", snippet="Canva Pro 1 Month", price_text="₹99", price_value=99.0, minutes_ago=5)
        b1 = _make_listing(seller_id=2, username="bob", snippet="Canva Pro 1 Month", price_text="₹99", price_value=99.0, minutes_ago=4)
        # Same seller with a distinct plan must ALSO stay
        a2 = _make_listing(seller_id=1, username="alice", snippet="Canva Pro 1 Year", price_text="₹499", price_value=499.0, minutes_ago=3)
        # Exact repost bump from Alice must be deduplicated
        a1_dup = _make_listing(seller_id=1, username="alice", snippet="Canva Pro 1 Month", price_text="₹99", price_value=99.0, minutes_ago=1)

        out = bot.deduplicate_and_rank([a1, b1, a2, a1_dup])
        keys = {(x.username, x.snippet) for x in out}
        self.assertEqual(len(out), 3)
        self.assertIn(("alice", "Canva Pro 1 Month"), keys)
        self.assertIn(("bob", "Canva Pro 1 Month"), keys)
        self.assertIn(("alice", "Canva Pro 1 Year"), keys)

    def test_plan_comparison_separates_exact_duration_from_alternatives_and_keeps_units(self):
        # #10: User asks for "Canva Pro 1 year" -> 1y / 12m must appear BEFORE cheaper 1m alternative,
        # alternatives separated under their own header, original currency units preserved.
        alt_1m = _make_listing(seller_id=10, username="cheap1m", snippet="Canva Pro 1 month", price_text="₹80", price_value=80.0)
        exact_12m = _make_listing(seller_id=11, username="yr_usd", snippet="Canva Pro 12 months", price_text="$6", price_value=510.0)
        exact_1y = _make_listing(seller_id=12, username="yr_inr", snippet="Canva Pro 1 year", price_text="₹450", price_value=450.0)

        session = bot.EphemeralCache(ttl_seconds=120).put(1, "Canva Pro 1 year", [alt_1m, exact_12m, exact_1y])
        text, _kb = bot.format_results_page(session, page=1)

        self.assertIn("Exact Plan Matches", text)
        self.assertIn("Other Plans / Alternatives", text)
        # Original units preserved
        self.assertIn("₹450", text)
        self.assertIn("$6", text)
        self.assertIn("₹80", text)
        # Exact matches appear before Alternatives header, and ₹450 before $6 (510 INR)
        self.assertLess(text.index("@yr_inr"), text.index("@yr_usd"))
        self.assertLess(text.index("@yr_usd"), text.index("Other Plans / Alternatives"))
        self.assertLess(text.index("Other Plans / Alternatives"), text.index("@cheap1m"))

    def test_unknown_command_routed_to_help_and_guide_docs_consistent(self):
        # #13: Unknown command returns clear "Unknown command" + supported commands
        self.assertEqual(bot.extract_slash_command("/foobar@ScoutRateBot arg"), "foobar")
        text, kb = bot.format_unknown_command("/doesnotexist")
        self.assertIn("Unknown command", text)
        self.assertIn("/doesnotexist", text)
        for cmd, _desc in bot.PUBLIC_COMMANDS:
            self.assertIn(cmd, text)

        guide_text, _ = bot.format_guide()
        for cmd, _desc in bot.PUBLIC_COMMANDS:
            self.assertIn(cmd, guide_text)
        # No undocumented public commands promised in guide
        self.assertIn("help", bot.KNOWN_COMMAND_NAMES)
        self.assertIn("about", bot.KNOWN_COMMAND_NAMES)
        self.assertIn("start", bot.KNOWN_COMMAND_NAMES)


if __name__ == "__main__":
    unittest.main()
