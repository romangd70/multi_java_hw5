package edu.hse.concurrency.links;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicBoolean;

public class LinkCheckerImpl implements LinkChecker {

    private final PageFetcher fetcher;
    private final ThreadFactory threadFactory;

    public LinkCheckerImpl(PageFetcher fetcher) {
        this(fetcher, Thread.ofVirtual().factory());
    }

    public LinkCheckerImpl(PageFetcher fetcher, ThreadFactory threadFactory) {
        this.fetcher = Objects.requireNonNull(fetcher, "fetcher");
        this.threadFactory = Objects.requireNonNull(threadFactory, "threadFactory");
    }

    @Override
    public CheckReport check(CheckRequest request) throws InterruptedException {
        long started = System.nanoTime();
        Objects.requireNonNull(request, "request");
        checkInterrupted();
        CheckReport report = ScopedValue.where(CheckContext.CHECK_ID, request.checkId())
                .call(() -> new Traversal(request, started).run());
        checkInterrupted();
        return report;
    }

    private static void checkInterrupted() throws InterruptedException {
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }
    }

    private final class Traversal {

        private final CheckRequest request;
        private final long deadline;
        private final Semaphore totalPermits;
        private final Map<String, Semaphore> hostPermits = new HashMap<>();
        private final Map<URI, LinkResult> results = new ConcurrentHashMap<>();
        private final Set<URI> visited = new HashSet<>();
        private final AtomicBoolean deadlineReached = new AtomicBoolean();

        private Traversal(CheckRequest request, long started) {
            this.request = request;
            deadline = started + request.timeout().toNanos();
            totalPermits = new Semaphore(request.maxConcurrentRequests());
        }

        private CheckReport run() throws InterruptedException {
            List<URI> level = request.startUris();
            visited.addAll(level);
            int depth = 0;
            while (!level.isEmpty()) {
                checkInterrupted();
                if (expired()) {
                    return new CheckReport(true, results);
                }

                Map<URI, Page> pages = new ConcurrentHashMap<>();
                if (!checkLevel(level, depth, pages)) {
                    return new CheckReport(true, results);
                }
                if (depth == request.maxDepth()) {
                    break;
                }

                List<URI> nextLevel = new ArrayList<>();
                for (var entry : pages.entrySet()) {
                    for (URI link : entry.getValue().links()) {
                        checkInterrupted();
                        if (expired()) {
                            return new CheckReport(true, results);
                        }
                        PageUris.follow(entry.getKey(), link).ifPresent(uri -> {
                            if (visited.add(uri)) {
                                nextLevel.add(uri);
                            }
                        });
                    }
                }
                level = nextLevel;
                depth++;
            }
            return new CheckReport(false, results);
        }

        private boolean checkLevel(List<URI> level, int depth, Map<URI, Page> pages)
                throws InterruptedException {
            int scheduled = 0;
            boolean timedOut = false;
            try (var scope = StructuredTaskScope.open(StructuredTaskScope.Joiner.awaitAll(),
                    configuration -> configuration.withThreadFactory(threadFactory)
                            .withTimeout(Duration.ofNanos(Math.max(1, deadline - System.nanoTime()))))) {
                for (URI uri : level) {
                    if (Thread.currentThread().isInterrupted() || scope.isCancelled() || expired()) {
                        break;
                    }
                    Semaphore host = hostPermits.computeIfAbsent(uri.getHost(),
                            ignored -> new Semaphore(request.maxRequestsPerHost()));
                    scope.fork(() -> {
                        checkPage(uri, depth, host, pages);
                        return null;
                    });
                    scheduled++;
                }
                scope.join();
            } catch (StructuredTaskScope.TimeoutException timeout) {
                timedOut = true;
            }
            checkInterrupted();
            return !timedOut && !deadlineReached.get() && scheduled == level.size();
        }

        private void checkPage(URI uri, int depth, Semaphore host, Map<URI, Page> pages)
                throws InterruptedException {
            host.acquire();
            try {
                totalPermits.acquire();
                try {
                    checkInterrupted();
                    if (expired()) {
                        deadlineReached.set(true);
                        return;
                    }
                    Page page;
                    try {
                        page = fetcher.fetch(uri);
                    } catch (IOException error) {
                        if (!expired()) {
                            results.put(uri, new LinkResult(depth, LinkResult.Status.IO_ERROR, null));
                        } else {
                            deadlineReached.set(true);
                        }
                        return;
                    }
                    if (expired()) {
                        deadlineReached.set(true);
                        return;
                    }
                    boolean successful = page.statusCode() >= 200 && page.statusCode() < 300;
                    results.put(uri, new LinkResult(depth,
                            successful ? LinkResult.Status.OK : LinkResult.Status.HTTP_ERROR, page.statusCode()));
                    if (successful && depth < request.maxDepth()) {
                        pages.put(uri, page);
                    }
                } finally {
                    totalPermits.release();
                }
            } finally {
                host.release();
            }
        }

        private boolean expired() {
            return deadline - System.nanoTime() <= 0;
        }
    }
}
