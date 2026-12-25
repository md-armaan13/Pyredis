"""Unit tests for pyredis/thread_pool.py: the worker pool from Ch 14."""

import contextlib
import io
import threading
import time
import unittest

from pyredis.thread_pool import ThreadPool

WAIT = 2.0  # seconds; generous, so a slow machine doesn't fail a correct pool


class TestThreadPool(unittest.TestCase):
    def test_runs_a_job(self):
        pool = ThreadPool(2)
        done = threading.Event()
        pool.submit(lambda event: event.set(), done)
        self.assertTrue(done.wait(WAIT), "the job never ran")

    def test_passes_the_argument(self):
        pool = ThreadPool(1)
        got, done = [], threading.Event()

        def job(arg):
            got.append(arg)
            done.set()

        pool.submit(job, {"key": b"big"})
        self.assertTrue(done.wait(WAIT))
        self.assertEqual(got, [{"key": b"big"}])

    def test_runs_on_a_worker_thread_not_the_caller(self):
        pool = ThreadPool(2)
        ran_on, done = [], threading.Event()

        def job(_):
            ran_on.append(threading.current_thread())
            done.set()

        pool.submit(job, None)
        self.assertTrue(done.wait(WAIT))
        self.assertIsNot(ran_on[0], threading.main_thread())
        self.assertIn(ran_on[0], pool.threads)

    def test_threads_are_started_daemons(self):
        # Workers loop forever; non-daemon threads would stop the server from exiting
        pool = ThreadPool(3)
        self.assertEqual(len(pool.threads), 3)
        for t in pool.threads:
            self.assertTrue(t.is_alive())
            self.assertTrue(t.daemon)

    def test_rejects_zero_threads(self):
        with self.assertRaises(AssertionError):
            ThreadPool(0)

    def test_every_job_runs_exactly_once(self):
        pool = ThreadPool(4)
        n = 1000
        seen, lock, done = [], threading.Lock(), threading.Event()

        def job(i):
            with lock:
                seen.append(i)
                if len(seen) == n:
                    done.set()

        for i in range(n):
            pool.submit(job, i)
        self.assertTrue(done.wait(WAIT), f"only {len(seen)} of {n} jobs ran")
        time.sleep(0.05)  # room for any duplicate to show up
        self.assertEqual(sorted(seen), list(range(n)))

    def test_many_producers_at_once(self):
        # The queue is shared: concurrent submits must not lose or duplicate jobs
        pool = ThreadPool(4)
        producers, per_producer = 8, 250
        total = producers * per_producer
        seen, lock, done = [], threading.Lock(), threading.Event()

        def job(i):
            with lock:
                seen.append(i)
                if len(seen) == total:
                    done.set()

        start = threading.Barrier(producers)

        def produce(p):
            start.wait()
            for k in range(per_producer):
                pool.submit(job, p * per_producer + k)

        ts = [threading.Thread(target=produce, args=(p,)) for p in range(producers)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        self.assertTrue(done.wait(WAIT), f"only {len(seen)} of {total} jobs ran")
        self.assertEqual(sorted(seen), list(range(total)))

    def test_workers_survive_heavy_contention(self):
        # Lesson 14.4: a notified worker can lose the job to a worker that was
        # already awake. With `if` instead of `while` around wait(), it then pops
        # an empty deque, the IndexError ends its thread, and the pool quietly
        # shrinks (in practice to a single worker, which nobody can rob)
        pool = ThreadPool(4)
        total = 80_000
        ran, lock, done = [0], threading.Lock(), threading.Event()

        def job(_):
            with lock:
                ran[0] += 1
                if ran[0] == total:
                    done.set()

        def produce():
            for _ in range(total // 4):
                pool.submit(job, None)

        with contextlib.redirect_stderr(io.StringIO()):
            ps = [threading.Thread(target=produce) for _ in range(4)]
            for p in ps:
                p.start()
            for p in ps:
                p.join()
            self.assertTrue(done.wait(10), f"only {ran[0]} of {total} jobs ran")
        self.assertEqual(sum(t.is_alive() for t in pool.threads), 4, "workers died under contention")

    def test_one_worker_runs_jobs_in_order(self):
        pool = ThreadPool(1)
        order, done = [], threading.Event()
        for i in range(100):
            pool.submit(order.append, i)
        pool.submit(lambda event: event.set(), done)
        self.assertTrue(done.wait(WAIT))
        self.assertEqual(order, list(range(100)))

    def test_a_failing_job_does_not_kill_its_worker(self):
        # Without try/except, each failure ends a worker; after num_threads failures
        # nobody is left and every later job just sits in the queue
        pool = ThreadPool(2)
        done = threading.Event()
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            for _ in range(5):
                pool.submit(lambda x: 1 / x, 0)
            pool.submit(lambda event: event.set(), done)
            self.assertTrue(done.wait(WAIT), "a failed job killed the workers")
        for t in pool.threads:
            self.assertTrue(t.is_alive())

    def test_a_running_job_does_not_hold_the_lock(self):
        # Jobs must run outside the lock: while one job is busy, submit() must still
        # return and the other worker must still pick up work
        pool = ThreadPool(2)
        release, second_ran = threading.Event(), threading.Event()
        pool.submit(lambda event: event.wait(WAIT), release)  # occupies one worker
        time.sleep(0.05)
        t0 = time.perf_counter()
        pool.submit(lambda event: event.set(), second_ran)
        self.assertLess(time.perf_counter() - t0, 0.5, "submit() blocked behind a running job")
        self.assertTrue(second_ran.wait(1.0), "the second worker never got the job")
        release.set()

    def test_idle_workers_use_no_cpu(self):
        # Idle workers must sleep in wait(), not spin checking the queue
        pool = ThreadPool(4)
        time.sleep(0.1)  # let them reach wait()
        cpu0 = time.process_time()  # CPU time of every thread in this process
        time.sleep(0.5)
        used = time.process_time() - cpu0
        self.assertLess(used, 0.1, f"idle pool used {used:.2f} s of CPU in 0.5 s")
        self.assertEqual(len(pool.threads), 4)


if __name__ == "__main__":
    unittest.main()
