import unittest
from concurrent.futures import ThreadPoolExecutor

from p2p.peer_store import PeerStore


class FakeClock:
    def __init__(self, initial: float = 100.0) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class PeerStoreTests(unittest.TestCase):
    def test_upsert_refreshes_and_prunes_stale_peers(self) -> None:
        clock = FakeClock(initial=10.0)
        store = PeerStore(ttl=5.0, clock=clock)

        store.upsert("peer-a", "127.0.0.1", 5001)
        clock.advance(3.0)  # t = 13.0
        store.upsert("peer-b", "127.0.0.1", 5002)

        # Refresh peer-a at t = 14.0; peer-b last seen at 13.0.
        clock.advance(1.0)  # t = 14.0
        store.upsert("peer-a", "127.0.0.1", 5001)

        # Advance to t = 18.5: peer-a age is 4.5s (fresh), peer-b age is 5.5s (expired).
        clock.advance(4.5)
        expired = store.prune_expired()

        self.assertEqual([p.peer_id for p in expired], ["peer-b"])
        remaining = store.list_peers(prune=False)
        self.assertEqual([p.peer_id for p in remaining], ["peer-a"])
        self.assertIsNone(store.get("127.0.0.1", 5002))

    def test_concurrent_upserts_and_reads_are_thread_safe(self) -> None:
        store = PeerStore(ttl=30.0)

        def _worker(idx: int) -> None:
            port = 6000 + (idx % 4)
            store.upsert(f"peer-{port}", "127.0.0.1", port)
            _ = store.list_peers(prune=False)

        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = [pool.submit(_worker, i) for i in range(40)]
            for f in futures:
                f.result(timeout=3.0)

        self.assertEqual(len(store), 4)
        self.assertTrue(store.remove("127.0.0.1", 6000))
        self.assertFalse(store.remove("127.0.0.1", 6000))
        self.assertEqual(len(store), 3)


if __name__ == "__main__":
    unittest.main()