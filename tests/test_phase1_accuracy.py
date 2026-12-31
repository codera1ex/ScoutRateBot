import asyncio
import unittest
from datetime import datetime, timezone
from unittest.mock import patch
import deal_finder_bot as bot


def _make_listing(
    *,
    snippet: str,
    raw_text: str,
    price_text=None,
    price_value=None,
    seller_id: int = 101,
    username: str = "seller_demo",
) -> bot.Listing:
    return bot.Listing(
        seller_id=seller_id,
        seller_name="Demo Seller",
        username=username,
        price_text=price_text,
        price_value=price_value,
        snippet=snippet,
        raw_text=raw_text,
        group_title="Authorized Market",
        message_link=None,
        posted_at=datetime.now(timezone.utc),
    )


class TestPhase1AccuracyAndAITrust(unittest.TestCase):
    def test_missing_price_never_borrows_from_other_item_in_raw_text(self):
        # #1: Item has no price, even though raw_text has another item's price ($50)
        item = _make_listing(
            snippet="Canva Pro 1 Month",
            raw_text="WTS Netflix 4K $50\nCanva Pro 1 Month",
            price_text=None,
            price_value=None,
        )
        card = bot._format_card(1, item)
        self.assertIsNone(item.price_text)
        self.assertIn("Price not specified", card)
        self.assertNotIn("$50", card)

    def test_ai_cannot_invent_or_overwrite_price(self):
        # #2: AI returns an invented price "$99"; item has no confirmed price -> must stay None
        item = _make_listing(
            snippet="WTS Canva Pro",
            raw_text="WTS Canva Pro DM @seller_demo",
            price_text=None,
            price_value=None,
        )
        fake_target = {
            "id": "t1",
            "role": "primary",
            "base_url": "https://example.invalid/v1",
            "api_key": "k",
            "model": "demo-model",
        }
        fake_ai_resp = ({0: {"service": "Canva Pro", "price": "$99"}}, {}, {})
        with patch.object(bot, "AI_FILTER_ENABLED", True), \
             patch.object(bot, "AI_API_KEY", "k"), \
             patch.object(bot.ai_monitor, "get_targets", return_value=[fake_target]), \
             patch.object(bot.ai_monitor, "is_on_cooldown", return_value=(False, 0)), \
             patch.object(bot.ai_monitor, "record_success", return_value=None), \
             patch.object(bot, "_call_ai_endpoint_sync", return_value=fake_ai_resp):
            out = asyncio.run(bot._ai_judge_listings("canva", [item]))

        self.assertEqual(len(out), 1)
        self.assertIsNone(out[0].price_text)
        self.assertIsNone(out[0].price_value)
        self.assertEqual(out[0].ai_service, "Canva Pro")
        self.assertEqual(out[0].ai_status, "verified")

    def test_ai_rejection_drops_items_instead_of_resurrecting(self):
        # #3: When AI rejects all head items (keep_ids=empty), return [] instead of head[:3]
        head = [
            _make_listing(snippet="WTS Item A", raw_text="WTS Item A $5", price_text="$5", price_value=420.0),
            _make_listing(snippet="WTS Item B", raw_text="WTS Item B $8", price_text="$8", price_value=672.0),
        ]
        out = bot._apply_ai_fallback(head, [], set())
        self.assertEqual(out, [])

    def test_ai_unavailable_and_unreviewed_states_are_distinct(self):
        # #3: Disabled AI marks listings as unavailable; tail items are marked unreviewed
        item_a = _make_listing(snippet="WTS Item A", raw_text="WTS Item A $5", price_text="$5", price_value=420.0)
        with patch.object(bot, "AI_FILTER_ENABLED", False):
            out_unavail = asyncio.run(bot._ai_judge_listings("item", [item_a]))
        self.assertEqual(out_unavail[0].ai_status, "unavailable")
        self.assertTrue(out_unavail[0].ai_unverified)
        self.assertIn("AI unavailable", bot._format_card(1, out_unavail[0]))

        head = [_make_listing(snippet="WTS Head", raw_text="WTS Head $5", price_text="$5", price_value=420.0)]
        tail = [_make_listing(snippet="WTS Tail", raw_text="WTS Tail $6", price_text="$6", price_value=504.0)]
        combined = bot._apply_ai_fallback(head, tail, {0})
        self.assertEqual(combined[0].ai_status, "verified")
        self.assertEqual(combined[1].ai_status, "unreviewed")
        self.assertIn("Unreviewed", bot._format_card(2, combined[1]))

    def test_ordinary_chat_with_price_is_not_seller_offer(self):
        # #11: Ordinary conversation mentioning a price must NOT pass as a seller offer
        self.assertFalse(bot.has_seller_offer_signal("Netflix costs $15 in USA now", has_item_price=True))
        self.assertFalse(bot.has_seller_offer_signal("Spotify is ₹119 per month", has_item_price=True))
        # Genuine seller offer MUST pass
        self.assertTrue(bot.has_seller_offer_signal("WTS Netflix 4K 1 Month - ₹150 DM @seller_demo", has_item_price=True))


if __name__ == "__main__":
    unittest.main()
