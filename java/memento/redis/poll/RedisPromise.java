package memento.redis.poll;

import memento.base.EntryMeta;

import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

/** Coordinates callers sharing an in-flight Redis load. */
public final class RedisPromise {

    private static final AltResult NIL = new AltResult(null);
    private static final int AVAILABLE = 0;
    private static final int INTERRUPTING = 1;
    private static final int INTERRUPTED = 2;
    private static final int COMPLETE = 3;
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
        Object previous = RESULT.getAndUpdate(this, current ->
                current instanceof Aborted ? current : EntryMeta.absent);
        if (!(previous instanceof Aborted)) {
            interruptOwner(true);
        }
    }

    boolean abort(CancellationException failure) {
        if (!RESULT.compareAndSet(this, null, new Aborted(failure))) {
            return false;
        }
        ready.countDown();
        return true;
    }

    CancellationException abortFailure() {
        Object current = result;
        if (current instanceof Aborted) {
            return (CancellationException) ((AltResult) current).failure;
        }
        return null;
    }

    boolean isStopped() {
        Object current = result;
        return current == EntryMeta.absent || current instanceof Aborted;
    }

    private static boolean canInterrupt(Thread thread, boolean allowSelfInterrupt) {
        return thread != null && (allowSelfInterrupt || thread != Thread.currentThread());
    }

    void interruptOwner(boolean allowSelfInterrupt) {
        Thread thread = owner;
        if (canInterrupt(thread, allowSelfInterrupt)
                && STATE.compareAndSet(this, AVAILABLE, INTERRUPTING)) {
            int nextState = COMPLETE;
            try {
                thread.interrupt();
                nextState = INTERRUPTED;
            } finally {
                state = nextState;
            }
        }
    }

    public boolean isInvalid() {
        return result == EntryMeta.absent;
    }

    // Owner only: stop cancellation interrupts before doing cleanup I/O.
    void finishOwnerInterrupts() {
        if (STATE.compareAndSet(this, AVAILABLE, COMPLETE)) {
            return;
        }
        while (state == INTERRUPTING) {
            Thread.onSpinWait();
        }
        if (state == INTERRUPTED) {
            Thread.interrupted();
            state = COMPLETE;
        }
    }

    public void releaseResult() {
        if (owner == Thread.currentThread()) {
            finishOwnerInterrupts();
            owner = null;
        }
        ready.countDown();
    }

    private static class AltResult {
        private final Throwable failure;

        private AltResult(Throwable failure) {
            this.failure = failure;
        }
    }

    private static final class Aborted extends AltResult {
        private Aborted(CancellationException failure) {
            super(failure);
        }
    }
}
