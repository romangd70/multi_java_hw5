package edu.hse.concurrency.links;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static edu.hse.concurrency.links.LinkResult.Status.HTTP_ERROR;
import static edu.hse.concurrency.links.LinkResult.Status.OK;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(10)
class LinkCheckerContractTest {

    private static final URI ROOT = URI.create("https://docs.example/");
    private static final Duration TIMEOUT = Duration.ofSeconds(4);

    @Test
    void emptyRequestNeverTimesOutOrStartsTasks() throws Exception {
        LinkChecker checker = new LinkCheckerImpl(uri -> {
            throw new AssertionError("No page should be fetched");
        });

        CheckReport report = checker.check(new CheckRequest("empty", List.of(), 0,
                Duration.ofNanos(1), 1, 1));

        assertEquals(new CheckReport(false, Map.of()), report);
    }

    @Test
    void rejectsNullConstructorAndCheckArguments() {
        PageFetcher fetcher = uri -> page();
        assertThrows(NullPointerException.class, () -> new LinkCheckerImpl(null));
        assertThrows(NullPointerException.class,
                () -> new LinkCheckerImpl(null, Thread.ofVirtual().factory()));
        assertThrows(NullPointerException.class, () -> new LinkCheckerImpl(fetcher, null));
        assertThrows(NullPointerException.class, () -> new LinkCheckerImpl(fetcher).check(null));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void alreadyInterruptedCallerFailsEvenForEmptyRequest(boolean empty) {
        LinkChecker checker = new LinkCheckerImpl(uri -> {
            throw new AssertionError("An interrupted check must not fetch pages");
        });
        var request = new CheckRequest("interrupted", empty ? List.of() : List.of(ROOT),
                0, TIMEOUT, 1, 1);

        Thread.currentThread().interrupt();
        try {
            assertThrows(InterruptedException.class, () -> checker.check(request));
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void slowerShortPathWinsOverFasterLongPath() throws Exception {
        URI fast = ROOT.resolve("fast");
        URI slow = ROOT.resolve("slow");
        URI middle = ROOT.resolve("middle");
        URI target = ROOT.resolve("target");
        URI child = ROOT.resolve("child");
        var calls = new ConcurrentHashMap<URI, AtomicInteger>();
        LinkChecker checker = new LinkCheckerImpl(uri -> {
            calls.computeIfAbsent(uri, ignored -> new AtomicInteger()).incrementAndGet();
            if (uri.equals(slow)) {
                Thread.sleep(150);
                return page(target);
            }
            if (uri.equals(fast)) {
                return page(middle);
            }
            if (uri.equals(middle)) {
                return page(target);
            }
            return uri.equals(target) ? page(child) : page();
        });

        CheckReport report = checker.check(new CheckRequest("shortest", List.of(fast, slow),
                2, TIMEOUT, 8, 8));

        assertFalse(report.timedOut());
        assertEquals(new LinkResult(1, OK, 200), report.results().get(target));
        assertEquals(new LinkResult(2, OK, 200), report.results().get(child));
        assertEquals(Set.of(fast, slow, middle, target, child), report.results().keySet());
        calls.values().forEach(count -> assertEquals(1, count.get()));
    }

    @ParameterizedTest
    @ValueSource(ints = {100, 199, 200, 204, 299, 300, 404, 599})
    void classifiesEntireHttpStatusRangeAndOnlyFollowsSuccessfulPages(int statusCode) throws Exception {
        URI child = ROOT.resolve("child");
        LinkChecker checker = new LinkCheckerImpl(uri -> uri.equals(ROOT)
                ? new Page(statusCode, List.of(child)) : page());

        CheckReport report = checker.check(new CheckRequest("status", List.of(ROOT),
                1, TIMEOUT, 1, 1));

        boolean successful = statusCode >= 200 && statusCode < 300;
        assertFalse(report.timedOut());
        assertEquals(new LinkResult(0, successful ? OK : HTTP_ERROR, statusCode), report.results().get(ROOT));
        assertEquals(successful ? Set.of(ROOT, child) : Set.of(ROOT), report.results().keySet());
    }

    @Test
    void concurrentChecksHaveIndependentLimitsResultsAndContext() throws Exception {
        int checks = 6;
        var started = new CountDownLatch(checks);
        var release = new CountDownLatch(1);
        var identifiers = ConcurrentHashMap.<String>newKeySet();
        LinkChecker checker = new LinkCheckerImpl(uri -> {
            String checkId = CheckContext.CHECK_ID.get();
            if (uri.equals(ROOT)) {
                identifiers.add(checkId);
                started.countDown();
                release.await();
                return page(ROOT.resolve(checkId));
            }
            assertEquals("/" + checkId, uri.getPath());
            return page();
        });

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<CheckReport>> reports = new ArrayList<>();
            for (int index = 0; index < checks; index++) {
                String checkId = "check-" + index;
                reports.add(executor.submit(() -> {
                    CheckReport report = checker.check(new CheckRequest(checkId, List.of(ROOT),
                            1, TIMEOUT, 1, 1));
                    assertFalse(CheckContext.CHECK_ID.isBound());
                    return report;
                }));
            }
            try {
                assertTrue(started.await(2, SECONDS), "Every check should get its own permits");
            } finally {
                release.countDown();
            }
            assertEquals(checks, identifiers.size());
            for (int index = 0; index < checks; index++) {
                CheckReport report = reports.get(index).get(2, SECONDS);
                assertFalse(report.timedOut());
                assertEquals(Set.of(ROOT, ROOT.resolve("check-" + index)), report.results().keySet());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void usesDistinctThreadsFromFactoryAndRestoresOuterContext(boolean virtual) throws Exception {
        List<Thread> created = new CopyOnWriteArrayList<>();
        Set<Thread> used = ConcurrentHashMap.newKeySet();
        ThreadFactory factory = virtual ? Thread.ofVirtual().factory() : Thread.ofPlatform().factory();
        LinkChecker checker = new LinkCheckerImpl(uri -> {
            assertEquals(virtual, Thread.currentThread().isVirtual());
            assertEquals("inner", CheckContext.CHECK_ID.get());
            used.add(Thread.currentThread());
            return page();
        }, task -> {
            Thread thread = factory.newThread(task);
            created.add(thread);
            return thread;
        });
        List<URI> seeds = IntStream.range(0, 5).mapToObj(index -> ROOT.resolve("page-" + index)).toList();

        ScopedValue.where(CheckContext.CHECK_ID, "outer").call(() -> {
            CheckReport report = checker.check(new CheckRequest("inner", seeds, 0, TIMEOUT, 2, 1));
            assertEquals(5, report.results().size());
            assertFalse(report.timedOut());
            assertEquals("outer", CheckContext.CHECK_ID.get());
            return null;
        });

        assertEquals(5, used.size());
        assertEquals(Set.copyOf(created), used);
        assertTrue(created.stream().noneMatch(Thread::isAlive));
        assertFalse(CheckContext.CHECK_ID.isBound());
    }

    @Test
    void interruptCancelsPermitWaitersAndCheckerCanBeReused() throws Exception {
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var createdAll = new CountDownLatch(12);
        List<Thread> workers = new CopyOnWriteArrayList<>();
        var calls = new AtomicInteger();
        var active = new AtomicInteger();
        List<URI> seeds = IntStream.range(0, 12)
                .mapToObj(index -> URI.create("https://host" + index % 3 + ".example/page-" + index))
                .toList();
        LinkChecker checker = new LinkCheckerImpl(uri -> {
            calls.incrementAndGet();
            active.incrementAndGet();
            started.countDown();
            try {
                release.await();
                return page();
            } finally {
                active.decrementAndGet();
            }
        }, task -> {
            Thread worker = Thread.ofVirtual().unstarted(task);
            workers.add(worker);
            createdAll.countDown();
            return worker;
        });
        var outcome = new CompletableFuture<Throwable>();
        Thread owner = Thread.ofVirtual().start(() -> {
            try {
                checker.check(new CheckRequest("cancel", seeds, 0, TIMEOUT, 1, 1));
                outcome.complete(null);
            } catch (Throwable error) {
                outcome.complete(error);
            }
        });

        try {
            assertTrue(started.await(2, SECONDS));
            assertTrue(createdAll.await(2, SECONDS));
            owner.interrupt();
            assertInstanceOf(InterruptedException.class, outcome.get(2, SECONDS));
            assertEquals(0, active.get());
            assertEquals(1, calls.get());
            assertTrue(workers.stream().noneMatch(Thread::isAlive));
        } finally {
            release.countDown();
            owner.interrupt();
            owner.join(Duration.ofSeconds(2));
        }

        CheckReport next = checker.check(new CheckRequest("reuse", seeds, 0, TIMEOUT, 1, 1));
        assertFalse(next.timedOut());
        assertEquals(seeds.size(), next.results().size());
        assertEquals(0, active.get());
        assertTrue(workers.stream().noneMatch(Thread::isAlive));
    }

    @Test
    void timeoutIncludesWaitingForPermitsAndStopsEveryWorker() throws Exception {
        List<Thread> workers = new CopyOnWriteArrayList<>();
        var calls = new AtomicInteger();
        var active = new AtomicInteger();
        var neverReleased = new CountDownLatch(1);
        LinkChecker checker = new LinkCheckerImpl(uri -> {
            calls.incrementAndGet();
            active.incrementAndGet();
            try {
                neverReleased.await();
                return page();
            } finally {
                active.decrementAndGet();
            }
        }, task -> {
            Thread worker = Thread.ofVirtual().unstarted(task);
            workers.add(worker);
            return worker;
        });
        List<URI> seeds = List.of(ROOT, ROOT.resolve("waiting"), URI.create("https://other.example/"));

        CheckReport report = checker.check(new CheckRequest("timeout", seeds, 0,
                Duration.ofMillis(500), 1, 1));

        assertTrue(report.timedOut());
        assertTrue(report.results().isEmpty());
        assertEquals(1, calls.get());
        assertEquals(0, active.get());
        assertEquals(3, workers.size());
        assertTrue(workers.stream().noneMatch(Thread::isAlive));
    }

    @Test
    void interruptionDuringTimeoutCleanupTakesPriority() throws Exception {
        var cancelling = new CountDownLatch(1);
        var cleanup = new CompletableFuture<Void>();
        var finished = new CountDownLatch(1);
        LinkChecker checker = new LinkCheckerImpl(uri -> {
            try {
                new CountDownLatch(1).await();
                return page();
            } catch (InterruptedException error) {
                cancelling.countDown();
                cleanup.join();
                throw error;
            } finally {
                finished.countDown();
            }
        });
        var outcome = new CompletableFuture<Throwable>();
        Thread owner = Thread.ofVirtual().start(() -> {
            try {
                checker.check(new CheckRequest("race", List.of(ROOT), 0,
                        Duration.ofMillis(500), 1, 1));
                outcome.complete(null);
            } catch (Throwable error) {
                outcome.complete(error);
            }
        });

        try {
            assertTrue(cancelling.await(2, SECONDS));
            assertFalse(outcome.isDone(), "check must wait until request cleanup is finished");
            owner.interrupt();
            cleanup.complete(null);
            assertInstanceOf(InterruptedException.class, outcome.get(2, SECONDS));
            assertEquals(0, finished.getCount());
        } finally {
            cleanup.complete(null);
            owner.interrupt();
            owner.join(Duration.ofSeconds(2));
        }
    }

    @Test
    void earlierIoErrorsRemainInPartialReportAcrossLevels() throws Exception {
        URI slow = ROOT.resolve("slow");
        LinkChecker checker = new LinkCheckerImpl(uri -> {
            if (uri.equals(ROOT)) {
                return page(URI.create("/broken"), slow);
            }
            if (uri.equals(slow)) {
                new CountDownLatch(1).await();
            }
            throw new IOException("unreachable");
        });

        CheckReport report = checker.check(new CheckRequest("partial", List.of(ROOT), 2,
                Duration.ofMillis(500), 2, 2));

        assertTrue(report.timedOut());
        assertEquals(Map.of(ROOT, new LinkResult(0, OK, 200),
                ROOT.resolve("broken"), new LinkResult(1, LinkResult.Status.IO_ERROR, null)), report.results());
    }

    private static Page page(URI... links) {
        return new Page(200, List.of(links));
    }
}
