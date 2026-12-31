import asyncio
import unittest
from datetime import datetime, timezone
from unittest.mock import patch
import deal_finder_bot as bot


def _auth_listing(seller_id: int, username: str, snippet: str, price_text: str = "₹199", price_val: float = 199.0) -> bot.Listing:
    return bot.Listing(
        seller_id=seller_id,
        seller_name=f"Authorized {username}",
        username=username,
        price_text=price_text,
        price_value=price_val,
        snippet=snippet,
        raw_text=f"WTS {snippet} {price_text}",
        group_title="Consented Market",
        message_link=None,
        posted_at=datetime.now(timezone.utc),
    )


class TestRemediationC04C06C07C08(unittest.TestCase):
    def test_c07_admission_controller_blocks_overlap_and_releases_on_cancel(self):
        ctrl = bot._SearchAdmissionController(max_inflight_per_user=1)
        self.assertTrue(ctrl.try_acquire(42))
        self.assertFalse(ctrl.try_acquire(42))
        ctrl.release(42)
        self.assertTrue(ctrl.try_acquire(42))
        ctrl.release(42)

    def test_c06_worker_timeout_preserves_completed_authorized_results(self):
        pool = bot.WorkerPool()
        pool._assigned_chats = {0: [(1, "Slow"), (2, "Fast")]}
        ok_item = _auth_listing(501, "consented_seller", "Canva Pro 1m")

        async def fake_scan(_client, chat_id, _title, _q, _toks, _cutoff):
            if chat_id == 1:
                await asyncio.sleep(0.4)
                return []
            return [ok_item]

        with patch.object(bot, "CHAT_SCAN_TIMEOUT_SECONDS", 0.05), \
             patch.object(pool, "_scan_single_chat", side_effect=fake_scan):
            out = asyncio.run(pool._search_worker(0, object(), "canva", ["canva"], datetime.now(timezone.utc)))
        self.assertEqual([x.username for x in out], ["consented_seller"])

    def test_c08_authorized_seller_consented_offers_do_not_collapse(self):
        first = _auth_listing(601, "seller_one", "Figma Pro 1m", "₹299", 299.0)
        second = _auth_listing(602, "seller_two", "Figma Pro 1m", "₹299", 299.0)
        ranked = bot.deduplicate_and_rank([first, second])
        self.assertEqual({x.username for x in ranked}, {"seller_one", "seller_two"})


if __name__ == "__main__":
    unittest.main()
