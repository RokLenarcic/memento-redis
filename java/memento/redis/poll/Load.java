package memento.redis.poll;

import java.nio.ByteBuffer;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import memento.redis.EntryEnvelope;

public class Load {

    private static final int MARKER_LEN = 17;

    public static UUID newLoadMarker() {
        return UUID.randomUUID();
    }

    public static byte[] loadMarkerBytes(UUID marker) {
        ByteBuffer bb = ByteBuffer.allocate(MARKER_LEN);
        bb.put(EntryEnvelope.TYPE_LOAD_MARKER);
        bb.putLong(marker.getMostSignificantBits());
        bb.putLong(marker.getLeastSignificantBits());
        return bb.array();
    }

    /**
     * True iff {@code bytes} is the 17-byte raw load-marker wire shape
     * {@code [0x03][16B UUID]}.
     */
    public static boolean isLoadMarker(byte[] bytes) {
        return bytes.length == MARKER_LEN && bytes[0] == EntryEnvelope.TYPE_LOAD_MARKER;
    }

    public static UUID loadMarker(byte[] bytes) {
        if (!isLoadMarker(bytes)) {
            return null;
        }
        ByteBuffer bb = ByteBuffer.wrap(bytes);
        bb.get();
        return new UUID(bb.getLong(), bb.getLong());
    }

    private final RedisPromise promise;
    private volatile UUID loadMarker;
    private volatile Long validationEpoch;
    private volatile MaintenanceWait maintenanceWait;
    /** KeysGenerator used by this cache. */
    private final Object keysGenerator;

    public Load() {
        this(null, newLoadMarker());
    }

    public Load(Object keysGenerator) {
        this(keysGenerator, newLoadMarker());
    }

    Load(Object keysGenerator, UUID loadMarker) {
        this.promise = new RedisPromise();
        this.loadMarker = loadMarker;
        this.keysGenerator = keysGenerator;
    }

    public RedisPromise getPromise() {
        return promise;
    }

    public UUID getLoadMarker() {
        return loadMarker;
    }

    public byte[] loadMarkerBytes() {
        UUID marker = loadMarker;
        if (marker == null) {
            return null;
        } else {
            return loadMarkerBytes(marker);
        }
    }

    public Long getValidationEpoch() {
        return validationEpoch;
    }

    public void setValidationEpoch(Long validationEpoch) {
        this.validationEpoch = validationEpoch;
    }

    public Object getKeysGenerator() {
        return keysGenerator;
    }

    public MaintenanceWait getMaintenanceWait() {
        return maintenanceWait;
    }

    public void awaitMaintenance(MaintenanceWait wait, Object context) throws Throwable {
        maintenanceWait = wait;
        try {
            // Cancellation may have happened before this wait was registered.
            if (!promise.isStopped()) {
                wait.await(context);
            }
        } finally {
            maintenanceWait = null;
        }
    }

    /** Fail pending callers and return the claim token for equality-checked deletion. */
    public byte[] abort() {
        UUID marker = loadMarker;
        CancellationException failure = new CancellationException("Redis cache load cancelled during shutdown");
        if (promise.abort(failure)) {
            // An in-flight retry may have prepared a new claim just before cancellation.
            // Keep the earlier token if the owner already cleared it during cleanup.
            UUID latest = loadMarker;
            if (latest != null) {
                marker = latest;
            }
            MaintenanceWait wait = maintenanceWait;
            if (wait != null) {
                wait.complete(failure);
            }
            promise.interruptOwner(false);
        }
        return marker == null ? null : loadMarkerBytes(marker);
    }

    public void ourLoad() {
        promise.ownerThread();
    }

    public void clearLoadMarker() {
        loadMarker = null;
    }

    /** A new token for each claim attempt; never revive an earlier ownership claim. */
    public void prepareFetch() {
        loadMarker = newLoadMarker();
        validationEpoch = null;
    }

}
