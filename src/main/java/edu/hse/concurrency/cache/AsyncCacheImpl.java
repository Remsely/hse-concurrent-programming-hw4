package edu.hse.concurrency.cache;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.function.LongSupplier;

public class AsyncCacheImpl<K, V> implements AsyncCache<K, V> {
    private final Object lock = new Object();
    private final Map<K, Entry> entries = new HashMap<>();
    private final ThreadPoolExecutor workers;
    private final ScheduledThreadPoolExecutor timer;
    private final CacheLoader<K, V> loader;
    private final LongSupplier clock;
    private final long freshTtl;
    private final long totalTtl;
    private final long timeout;
    private boolean closed;

    private class Entry {
        V value;
        long publishedAt;
        Attempt attempt;
    }

    private class Attempt implements Runnable {
        final K key;
        final Entry entry;
        final CompletableFuture<V> result = new CompletableFuture<>();
        final long startedAt = System.nanoTime();
        ScheduledFuture<?> alarm;
        boolean running;
        boolean expired;

        Attempt(K key, Entry entry) {
            this.key = key;
            this.entry = entry;
        }

        boolean overdue() {
            return System.nanoTime() - startedAt >= timeout;
        }

        @Override
        public void run() {
            boolean tooLate;
            synchronized (lock) {
                if (closed || entry.attempt != this) {
                    return;
                }
                tooLate = expired || overdue();
                if (tooLate) {
                    expired = true;
                    entry.attempt = null;
                    alarm.cancel(false);
                } else {
                    running = true;
                }
            }
            if (tooLate) {
                result.completeExceptionally(new TimeoutException());
                return;
            }
            try {
                CompletionStage<V> stage = Objects.requireNonNull(loader.load(key, AsyncCacheImpl.this));
                stage.whenComplete((value, error) -> finish(this, value, error));
            } catch (Throwable error) {
                finish(this, null, error);
            }
        }
    }

    public AsyncCacheImpl(CacheConfig config, CacheLoader<K, V> loader) {
        this(config, loader, System::nanoTime);
    }


    public AsyncCacheImpl(CacheConfig config, CacheLoader<K, V> loader, LongSupplier nanoTime) {
        Objects.requireNonNull(config);
        this.loader = Objects.requireNonNull(loader);
        this.clock = Objects.requireNonNull(nanoTime);
        freshTtl = config.freshTtl().toNanos();
        totalTtl = freshTtl + config.staleTtl().toNanos();
        timeout = config.loadTimeout().toNanos();
        workers = new ThreadPoolExecutor(config.workers(), config.workers(),
                0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(config.queueCapacity()),
                new ThreadPoolExecutor.AbortPolicy());
        timer = new ScheduledThreadPoolExecutor(1);
        timer.setRemoveOnCancelPolicy(true);
    }


    @Override
    public CompletableFuture<V> get(K key) {
        Objects.requireNonNull(key);
        V cached = null;
        Attempt attempt;
        Throwable rejection = null;
        boolean timedOut;
        synchronized (lock) {
            if (closed) {
                return CompletableFuture.failedFuture(new IllegalStateException("кеш закрыт"));
            }
            Entry entry = entries.computeIfAbsent(key, ignored -> new Entry());
            if (entry.value != null) {
                long age = clock.getAsLong() - entry.publishedAt;
                if (age < freshTtl) {
                    return CompletableFuture.completedFuture(entry.value);
                }
                if (age < totalTtl) {cached = entry.value;}
            }
            attempt = entry.attempt;
            if (attempt == null) {
                attempt = new Attempt(key, entry);
                entry.attempt = attempt;
                Attempt submitted = attempt;
                try {
                    attempt.alarm = timer.schedule(() -> expire(submitted), timeout, TimeUnit.NANOSECONDS);
                    workers.execute(attempt);
                } catch (RejectedExecutionException error) {
                    entry.attempt = null;
                    if (attempt.alarm != null) {
                        attempt.alarm.cancel(false);
                    }
                    rejection = error;
                }
            }
            timedOut = attempt.expired || attempt.overdue();
        }
        if (rejection != null) {
            attempt.result.completeExceptionally(rejection);
        } else if (timedOut) {
            expire(attempt);
        }
        if (cached != null) {
            return CompletableFuture.completedFuture(cached);
        }
        if (timedOut) {
            return CompletableFuture.failedFuture(new TimeoutException());
        }
        return attempt.result.copy();
    }

    private void expire(Attempt attempt) {
        synchronized (lock) {
            if (closed || attempt.entry.attempt != attempt) {
                return;
            }
            attempt.expired = true;
            if (!attempt.running) {
                workers.remove(attempt);
                attempt.entry.attempt = null;
            }
            attempt.alarm.cancel(false);
        }
        attempt.result.completeExceptionally(new TimeoutException());
    }

    private void finish(Attempt attempt, V value, Throwable error) {
        while (error instanceof CompletionException && error.getCause() != null) {
            error = error.getCause();
        }
        if (error == null && value == null) {
            error = new NullPointerException("загрусчик вернул ноль");
        }
        synchronized (lock) {
            if (closed || attempt.entry.attempt != attempt) {
                return;
            }
            if (attempt.expired || attempt.overdue()) {
                error = new TimeoutException();
            } else if (error == null) {
                attempt.entry.value = value;
                attempt.entry.publishedAt = clock.getAsLong();
            }
            attempt.entry.attempt = null;
            attempt.alarm.cancel(false);
        }
        if (error == null) {
            attempt.result.complete(value);
        } else {
            attempt.result.completeExceptionally(error);
        }
    }

    @Override
    public void close() {
        var pending = new ArrayList<Attempt>();
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            for (Entry entry : entries.values()) {
                if (entry.attempt != null) {
                    pending.add(entry.attempt);
                }
            }
            entries.clear();
        }
        workers.shutdownNow();
        timer.shutdownNow();
        for (Attempt attempt : pending) {
            attempt.result.completeExceptionally(new IllegalStateException("кеш закрыт"));
        }
    }
}
