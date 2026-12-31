import asyncio
import unittest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch
import deal_finder_bot as bot


def _listing(seller_id: int, username: str, snippet: str, price_text: str = "₹149", price_val: float = 149.0) -> bot.Listing:
    return bot.Listing(
        seller_id=seller_id,
        seller_name=username,
        username=username,
        price_text=price_text,
        price_value=price_val,
        snippet=snippet,
        raw_text=f"WTS {snippet} {price_text}",
        group_title="Authorized Market",
        message_link=None,
        posted_at=datetime.now(timezone.utc),
    )


class TestRemediationPhase2StabilityAndIntegrity(unittest.TestCase):
    def test_retry_after_extraction_for_delivery_backpressure(self):
        self.assertEqual(bot._extract_retry_after_seconds({"parameters": {"retry_after": 12}}), 12.0)
        self.assertEqual(bot._extract_retry_after_seconds("FloodWait: retry_after=7s"), 7.0)
        self.assertIsNone(bot._extract_retry_after_seconds({"ok": False}))

    def test_safe_edit_avoids_blind_resend_on_uncertain_rpc_error(self):
        class DummyRPCError(bot.RPCError):
            def __str__(self) -> str:
                return "TIMEOUT_UNCERTAIN"

        msg = MagicMock()
        msg.media = None
        msg.photo = None
        msg.edit_text = AsyncMock(side_effect=DummyRPCError())
        msg.reply_text = AsyncMock()

        asyncio.run(bot._safe_edit_or_reply(msg, "plain text", reply_markup=None))
        msg.reply_text.assert_not_awaited()

    def test_dedup_preserves_distinct_sellers_with_identical_wording(self):
        a = _listing(101, "seller_alpha", "Canva Pro 1 month")
        b = _listing(202, "seller_beta", "Canva Pro 1 month")
        out = bot.deduplicate_and_rank([a, b])
        usernames = {x.username for x in out}
        self.assertEqual(usernames, {"seller_alpha", "seller_beta"})

    def test_worker_preserves_completed_results_when_another_chat_times_out(self):
        pool = bot.WorkerPool()
        pool._assigned_chats = {0: [(10, "SlowChat"), (20, "FastChat")]}
        fast_item = _listing(303, "fast_seller", "Canva Pro 1m")

        async def fake_scan(_client, chat_id, _title, _q, _toks, _cutoff):
            if chat_id == 10:
                await asyncio.sleep(0.5)
                return []
            return [fast_item]

        with patch.object(bot, "CHAT_SCAN_TIMEOUT_SECONDS", 0.05), \
             patch.object(pool, "_scan_single_chat", side_effect=fake_scan):
            out = asyncio.run(
                pool._search_worker(0, object(), "canva", ["canva"], datetime.now(timezone.utc))
            )
        self.assertEqual([x.username for x in out], ["fast_seller"])


if __name__ == "__main__":
    unittest.main()
