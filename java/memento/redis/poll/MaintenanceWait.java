package memento.redis.poll;

import clojure.lang.IPersistentVector;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** A maintenance observation wakes the owner, not the load's result promise. */
public abstract class MaintenanceWait {
    public static volatile long INVALIDATION_TIMEOUT_MS = positiveLongProperty(
            "memento.redis.invalidation_wait_timeout", 60_000L);
    private final CountDownLatch ready = new CountDownLatch(1);
    private volatile Throwable failure;

    public static long positiveLongProperty(String name, long defaultValue) {
        String raw = System.getProperty(name);
        long value;
        if (raw == null) {
            value = defaultValue;
        } else {
            try {
                value = Long.parseLong(raw);
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(name + " must be a positive integer, got: " + raw, e);
            }
        }
        if (value <= 0) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    public static int positiveIntProperty(String name, int defaultValue) {
        int value = intProperty(name, defaultValue);
        if (value <= 0) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    public static int minIntProperty(String name, int defaultValue, int minimum) {
        int value = intProperty(name, defaultValue);
        if (value < minimum) {
            throw new IllegalArgumentException(name + " must be at least " + minimum);
        }
        return value;
    }

    private static int intProperty(String name, int defaultValue) {
        String raw = System.getProperty(name);
        if (raw == null) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be a positive integer, got: " + raw, e);
        }
    }

    public synchronized void complete(Throwable failure) {
        if (ready.getCount() != 0) {
            this.failure = failure;
            ready.countDown();
        }
    }

    protected void await(Object context, boolean invalidation) throws Throwable {
        if (!invalidation) {
            ready.await();
        } else if (!ready.await(INVALIDATION_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
            throw new IllegalStateException(
                    "Redis secondary-ID invalidation did not complete within "
                    + INVALIDATION_TIMEOUT_MS
                    + " milliseconds; the completion may be leaked or waiting on its own lockout: "
                    + context);
        }
        if (failure != null) {
            throw failure;
        }
    }

    public abstract void await(Object context) throws Throwable;

    public static final class ForeignLoad extends MaintenanceWait {
        @Override
        public void await(Object context) throws Throwable {
            await(context, false);
        }
    }

    public static final class InvalidationRecord extends MaintenanceWait {
        private final byte[] key;

        public InvalidationRecord(byte[] key) {
            this.key = key;
        }

        public byte[] getKey() {
            return key;
        }

        @Override
        public void await(Object context) throws Throwable {
            await(context, true);
        }
    }

    public static final class SecondaryIds extends MaintenanceWait {
        private final IPersistentVector keys;

        public SecondaryIds(IPersistentVector keys) {
            this.keys = keys;
        }

        public IPersistentVector getKeys() {
            return keys;
        }

        @Override
        public void await(Object context) throws Throwable {
            await(context, true);
        }
    }
}
