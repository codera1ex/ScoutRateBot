import asyncio
import time
import unittest
from datetime import datetime, timezone
from unittest.mock import patch
import deal_finder_bot as bot


def _make_listing(seller_id: int = 1, username: str = "demo_seller", snippet: str = "Canva Pro 1m") -> bot.Listing:
    return bot.Listing(
        seller_id=seller_id,
        seller_name="Demo Seller",
        username=username,
        price_text="₹99",
        price_value=99.0,
        snippet=snippet,
        raw_text=f"WTS {snippet} ₹99",
        group_title="Authorized Market",
        message_link=None,
        posted_at=datetime.now(timezone.utc),
    )


class TestPhase3ResilienceAndIsolation(unittest.TestCase):
    def test_session_ownership_fails_closed_for_none_and_other_users(self):
        # #5: Session ownership check must deny None, 0, and other user IDs
        cache = bot.EphemeralCache(ttl_seconds=120)
        session = cache.put(user_id=501, query="canva", listings=[_make_listing()])

        self.assertTrue(bot.can_access_session(session, 501))
        self.assertFalse(bot.can_access_session(session, 502))
        self.assertFalse(bot.can_access_session(session, None))
        self.assertFalse(bot.can_access_session(session, 0))
        self.assertFalse(bot.can_access_session(None, 501))

        # tos target only links back for owning user
        self.assertEqual(bot.resolve_tos_target(cache, session.search_id, 501, 2), (session.search_id, 2))
        self.assertEqual(bot.resolve_tos_target(cache, session.search_id, 502, 2), (None, 1))
        self.assertEqual(bot.resolve_tos_target(cache, session.search_id, None, 2), (None, 1))

    def test_ephemeral_cache_enforces_max_entries_and_longer_search_id(self):
        # #5 & #8: Cache must evict oldest entries at capacity and issue 12-hex IDs
        cache = bot.EphemeralCache(ttl_seconds=120, max_entries=3)
        s1 = cache.put(1, "q1", [_make_listing(1)])
        s2 = cache.put(2, "q2", [_make_listing(2)])
        s3 = cache.put(3, "q3", [_make_listing(3)])
        s4 = cache.put(4, "q4", [_make_listing(4)])

        self.assertEqual(len(s1.search_id), 12)
        self.assertEqual(cache.active_count, 3)
        self.assertIsNone(cache.get(s1.search_id))
        self.assertIsNotNone(cache.get(s2.search_id))
        self.assertIsNotNone(cache.get(s3.search_id))
        self.assertIsNotNone(cache.get(s4.search_id))

    def test_rolling_store_rejects_stale_and_handles_closed_db_safely(self):
        # #8: Stale offers below cutoff are rejected; post-close operations fail safely without raising
        store = bot.RollingSellerStore(":memory:")
        now_ts = time.time()
        cutoff_ts = now_ts - 3600

        stale_ok = store.upsert_offer(
            chat_id=-1001,
            chat_title="Market",
            seller_key="10",
            seller_id=10,
            seller_name="Old Seller",
            username="old_seller",
            raw_text="WTS Netflix 4K ₹150",
            has_price=True,
            message_link=None,
            posted_at_ts=cutoff_ts - 60,
            cutoff_ts=cutoff_ts,
        )
        self.assertFalse(stale_ok)
        self.assertEqual(store.count(), 0)

        fresh_ok = store.upsert_offer(
            chat_id=-1001,
            chat_title="Market",
            seller_key="11",
            seller_id=11,
            seller_name="Fresh Seller",
            username="fresh_seller",
            raw_text="WTS Netflix 4K ₹150",
            has_price=True,
            message_link=None,
            posted_at_ts=now_ts,
            cutoff_ts=cutoff_ts,
        )
        self.assertTrue(fresh_ok)
        self.assertEqual(store.count(), 1)

        store.close()
        store.close()  # Idempotent close
        self.assertEqual(store.count(), 0)
        self.assertEqual(store.query_candidates(["netflix"], cutoff_ts), [])
        self.assertEqual(store.prune_expired(cutoff_ts), (0, 0))
        self.assertFalse(
            store.upsert_offer(
                chat_id=-1001,
                chat_title="Market",
                seller_key="12",
                seller_id=12,
                seller_name="After Close",
                username="after_close",
                raw_text="WTS Netflix 4K ₹150",
                has_price=True,
                message_link=None,
                posted_at_ts=now_ts,
                cutoff_ts=cutoff_ts,
            )
        )

    def test_worker_isolates_timeout_and_exception_without_losing_healthy_chats(self):
        # #7: One stalled chat and one crashing chat must not drop results from healthy chats
        pool = bot.WorkerPool()
        pool._assigned_chats = {0: [(1, "Hung"), (2, "Crash"), (3, "Healthy")]}
        healthy_item = _make_listing(seller_id=77, username="healthy_seller", snippet="Canva Pro 1m")

        async def fake_scan(_client, chat_id, _title, _q, _toks, _cutoff):
            if chat_id == 1:
                await asyncio.sleep(2.0)
                return []
            if chat_id == 2:
                raise RuntimeError("boom")
            return [healthy_item]

        with patch.object(bot, "CHAT_SCAN_TIMEOUT_SECONDS", 0.05), \
             patch.object(pool, "_scan_single_chat", side_effect=fake_scan):
            out = asyncio.run(
                pool._search_worker(0, object(), "canva", ["canva"], datetime.now(timezone.utc))
            )

        self.assertEqual(len(out), 1)
        self.assertEqual(out[0].username, "healthy_seller")

    def test_search_all_marks_ai_unavailable_when_ai_disabled(self):
        # #3 + #7: When AI is disabled, search_all still marks results ai_status='unavailable'
        pool = bot.WorkerPool()
        item = _make_listing(seller_id=88, username="local_seller", snippet="Canva Pro 1m")

        async def fake_local(_tokens, _cutoff):
            return [item]

        with patch.object(bot, "ROLLING_CACHE_ENABLED", True), \
             patch.object(bot, "LIVE_FALLBACK_MAX_GROUPS", 0), \
             patch.object(bot, "AI_FILTER_ENABLED", False), \
             patch.object(pool, "_store", object()), \
             patch.object(pool, "_search_local_store", side_effect=fake_local):
            _q, out = asyncio.run(pool.search_all("canva pro"))

        self.assertEqual(len(out), 1)
        self.assertEqual(out[0].ai_status, "unavailable")
        self.assertTrue(out[0].ai_unverified)


if __name__ == "__main__":
    unittest.main()
