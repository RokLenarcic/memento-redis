package memento.redis.poll;

import memento.base.EntryMeta;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

/** Coordinates callers sharing an in-flight Redis load. */
public final class RedisPromise {

    private static final AltResult NIL = new AltResult(null);
    private static final int AVAILABLE = 0;
    private static final int INTERRUPTING = 1;
    private static final int COMPLETE = 2;
    @SuppressWarnings("rawtypes")
    private static final AtomicReferenceFieldUpdater<RedisPromise, Object> RESULT =
            AtomicReferenceFieldUpdater.newUpdater(RedisPromise.class, Object.class, "result");
    private static final AtomicIntegerFieldUpdater<RedisPromise> STATE =
            AtomicIntegerFieldUpdater.newUpdater(RedisPromise.class, "state");

    private final CountDownLatch ready = new CountDownLatch(1);
    private volatile Thread owner;
    private volatile Object result;
    private volatile int state = AVAILABLE;

    public void ownerThread() {
        owner = Thread.currentThread();
    }

    public Object await(Object stackOverflowContext) throws Throwable {
        if (owner == Thread.currentThread()) {
            throw new StackOverflowError("Recursive load on key: " + stackOverflowContext);
        }
        Object current = result;
        if (current == null) {
            ready.await();
            current = result;
        }
        if (current instanceof AltResult) {
            Throwable failure = ((AltResult) current).failure;
            if (failure != null) {
                throw failure;
            }
            return null;
        }
        return current;
    }

    public boolean deliver(Object value) {
        return RESULT.compareAndSet(this, null, value == null ? NIL : value);
    }

    public boolean deliverException(Throwable failure) {
        return RESULT.compareAndSet(this, null, new AltResult(failure));
    }

    public Object getNow() {
        if (ready.getCount() != 0) {
            return EntryMeta.absent;
        }
        Object current = result;
        if (current instanceof AltResult) {
            return ((AltResult) current).failure == null ? null : EntryMeta.absent;
        }
        return current == null ? EntryMeta.absent : current;
    }

    public void invalidate() {
        result = EntryMeta.absent;
        Thread thread = owner;
        if (thread != null && STATE.compareAndSet(this, AVAILABLE, INTERRUPTING)) {
            thread.interrupt();
            state = COMPLETE;
        }
    }

    public boolean isInvalid() {
        return result == EntryMeta.absent;
    }

    public void releaseResult() {
        if (!STATE.compareAndSet(this, AVAILABLE, COMPLETE)) {
            while (state == INTERRUPTING) {
                Thread.onSpinWait();
            }
            if (owner == Thread.currentThread()) {
                Thread.interrupted();
            }
        }
        // An invalidator can release joiners, but the owner must clean up its
        // own interrupt when it exits the load.
        if (owner == Thread.currentThread()) {
            owner = null;
        }
        ready.countDown();
    }

    private static final class AltResult {
        private final Throwable failure;

        private AltResult(Throwable failure) {
            this.failure = failure;
        }
    }
}
