package memento.redis.poll;

import clojure.lang.IPersistentSet;
import clojure.lang.IPersistentVector;
import memento.base.Segment;

import java.util.List;

public interface LoaderSupport {

    /**
     * {@link #completeLoad} return code: the value was written to Redis successfully.
     * Emitted by both finish-load.lua and finish-load-w-sec.lua.
     */
    int COMPLETE_LOAD_STORED = 1;

    /**
     * {@link #completeLoad} return code: nothing was written because the load marker
     * stored under the key no longer matches ours. Another loader or invalidation
     * cleared/replaced our claim, so callers must retry through Redis.
     */
    int COMPLETE_LOAD_MARKER_MISMATCH = 0;

    /**
     * {@link #completeLoad} return code (secondary-indexed variant only): one of the secondary IDs we
     * depended on was invalidated between {@link #fetchEntry} (which captured
     * the validation epoch) and finalization. The script removed our load marker
     * from Redis. The local owner retries while joiners remain on its result promise.
     * Emitted only by finish-load-w-sec.lua.
     */
    int COMPLETE_LOAD_STALE_SEC_ID = -1;

    /** The load depends on a secondary ID whose invalidation interval is still active. */
    int COMPLETE_LOAD_ACTIVE_INVALIDATION = -2;

    IPersistentVector fetchEntry(Object conn, Object k, Load load, Object loadMs, Object fadeMs);

    IPersistentVector fetchCachedEntry(Object conn, Object keysGenerator, Object k, Object fadeMs);

    int completeLoad(Object conn, IPersistentVector keys, Object value, Load load, Long expire,
                     Segment segment, Object argsKey);

    void putValue(Object conn, Object keysGenerator, Object key, Object value, Long expire,
                  Segment segment, Object argsKey);

    void putValues(Object conn, Object keysGenerator, List<Object> keys, List<Object> values, Long expire,
                   Segment segment, List<Object> argsKeys);

    int abandonLoad(Object conn, Object key, Load load);

    int abandonIndexedLoad(Object conn, IPersistentVector keys, Load load);

    IPersistentVector completeLoadKeys(Object keysGenerator, Object key, IPersistentSet secIds);

    /**
     * Issue a {@code DEL key} against {@code conn}. Used by the corrupt-
     * discriminator path in {@link Loader#get}'s hit branch for livelock prevention.
     */
    void delEntry(Object conn, Object key);
}
