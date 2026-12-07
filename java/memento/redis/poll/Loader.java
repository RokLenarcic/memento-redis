package memento.redis.poll;

import clojure.lang.*;
import memento.base.Durations;
import memento.base.EntryMeta;
import memento.base.Segment;
import memento.redis.EntryEnvelope;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class Loader {

    /**
     * How long before a load marker fades. This is to prevent JVM exiting or dying from leaving LoadMarkers
     * in Redis indefinitely, causing everyone to block on that key forever. This time is refreshed every
     * second by a daemon thread, however a long GC will cause LoadMarkers to fade when they shouldn't.
     *
     *   Adjust this setting appropriately via memento.redis.load_marker_fade system property.
     *
     */
    public static final int LOAD_MARKER_FADE_SEC = Integer.getInteger("memento.redis.load_marker_fade", 5);
    public static final long INVALIDATION_POLL_MS = Long.getLong("memento.redis.invalidation_poll", 40L);


    private final Object keysGenerator;

    private final IFn retFn;
    private final IFn retExFn;

    private final Object ttl;
    private final Object fade;

    private final IFn ttlFn;

    private final boolean doHitDetection;

    private final ConcurrentHashMap<Object, ConcurrentHashMap<Object, Load>> maint;

    public Loader(Object keysGenerator, IFn retFn, IFn retExFn, Object ttl, Object fade, IFn ttlFn, boolean doHitDetection, ConcurrentHashMap<Object, ConcurrentHashMap<Object, Load>> maint, LoaderSupport s) {
        this.keysGenerator = keysGenerator;
        this.retFn = retFn;
        this.retExFn = retExFn;
        this.ttl = ttl;
        this.fade = fade;
        this.ttlFn = ttlFn;
        this.doHitDetection = doHitDetection;
        this.maint = maint;
        this.s = s;
    }

    private final LoaderSupport s;

    private IPersistentVector completeLoadKeys(Object k, IPersistentSet secIds) {

        return s.completeLoadKeys(keysGenerator, k, secIds);
    }

    public ConcurrentHashMap<Object, Load> connMap(Object conn) {
        return maint.computeIfAbsent(conn, x -> new ConcurrentHashMap<>(16, 0.75f, 8));
    }


    public void putEntries(Object conn, Segment segment, IPersistentMap argsToVals, IFn keyFn) {
        HashMap<Long, ArrayList<EntryPut>> plainByExpiry = new HashMap<>();
        for (ISeq seq = argsToVals.seq(); seq != null; seq = seq.next()) {
            IMapEntry e = (IMapEntry) seq.first();
            Object key = keyFn.invoke(segment, e.key());
            Object value = e.val();
            IPersistentSet secIds = secIds(value);
            Long expire = expiryMs(segment, key, value);
            if (secIds != null && secIds.count() > 0) {
                s.putValue(conn, keysGenerator, key, value, expire);
            } else {
                plainByExpiry.computeIfAbsent(expire, x -> new ArrayList<>()).add(new EntryPut(key, value));
            }
        }
        for (Map.Entry<Long, ArrayList<EntryPut>> e : plainByExpiry.entrySet()) {
            ArrayList<EntryPut> puts = e.getValue();
            for (int offset = 0; offset < puts.size(); offset += 100) {
                int end = Math.min(offset + 100, puts.size());
                ArrayList<Object> keys = new ArrayList<>(end - offset);
                ArrayList<Object> values = new ArrayList<>(end - offset);
                for (int i = offset; i < end; i++) {
                    EntryPut put = puts.get(i);
                    keys.add(put.key);
                    values.add(put.value);
                }
                s.putValues(conn, keysGenerator, keys, values, e.getKey());
            }
        }
    }

    private static IPersistentSet secIds(Object value) {
        if (value instanceof EntryMeta) {
            EntryMeta entry = (EntryMeta) value;
            if (entry.isNoCache()) {
                throw new IllegalArgumentException("Cannot store a no-cache EntryMeta");
            }
            return entry.getSecIds();
        }
        return null;
    }

    private static final class EntryPut {
        private final Object key;
        private final Object value;

        private EntryPut(Object key, Object value) {
            this.key = key;
            this.value = value;
        }
    }

    private Long fadeMs(Segment segment) {
        IPersistentMap segmentConf = segment.getConf();
        IFn ttlFn = (IFn) segmentConf.valAt(ttlFnKw);
        Object fade = segmentConf.valAt(Durations.fadeKw);
        Object ttl = segmentConf.valAt(Durations.ttlKw);
        Object ret;
        if (ttlFn == null && fade == null && ttl == null) {
            ret = this.fade;
        } else {
            ret = fade;
        }
        return ret == null ? null : Durations.millis(ret);
    }

    private static final Keyword ttlFnKw = Keyword.intern("memento.redis", "ttl-fn");
    private static final Keyword cachedKw = Keyword.intern("memento.redis", "cached?");

    public Long expiryMs(Segment segment, Object key, Object v) {
        IPersistentMap segmentConf = segment.getConf();

        IFn ttlFn = (IFn) segmentConf.valAt(ttlFnKw);
        Object fade = segmentConf.valAt(Durations.fadeKw);
        Object ttl = segmentConf.valAt(Durations.ttlKw);
        if (ttlFn == null && fade == null && ttl == null) {
            ttlFn = this.ttlFn;
            fade = this.fade;
            ttl = this.ttl;
        }
        Object ret = null;
        if (ttlFn != null) {
            ret = ttlFn.invoke(segment, key, EntryMeta.unwrap(v));
        }
        if (ret == null) {
            ret = ttl;
            if (ret == null) {
                ret = fade;
            }
        }
        return ret == null ? null : Durations.millis(ret);
    }

    private IObj markCachedMeta(IObj o) {
        IPersistentMap meta = o.meta();
        return o.withMeta(meta == null ? new PersistentArrayMap(new Object[]{cachedKw, true}) : meta.assoc(cachedKw, true));
    }

    private Object markCached(Object o) {
        if (doHitDetection) {
            if (o instanceof IObj) {
                return markCachedMeta((IObj) o);
            } else if (o instanceof EntryMeta) {
                EntryMeta em = (EntryMeta) o;
                if (em.getV() instanceof IObj) {
                    return EntryMeta.merge(em, markCachedMeta((IObj) em.getV()));
                }
            }
        }
        return o;
    }

    private Object await(Object key, Load l) throws Throwable {
        // Local joiners count as hits and need the same entry metadata as the owner.
        return markCached(l.getPromise().await(key));
    }

    private static Object readEntry(IPersistentVector reply, byte[] raw) {
        Object value = EntryEnvelope.readEnvelope(raw);
        if (raw[0] == EntryEnvelope.TYPE_PLAIN) {
            value = EntryMeta.unwrap(value);
            if (((Number) reply.valAt(2)).longValue() == 1) {
                // Older writers indexed loads in Redis without serializing their IDs.
                // This value can be read but cannot safely be copied to another tier.
                return EntryMeta.doNotCache(value);
            }
        }
        return value;
    }

    private Object transformResult(ISeq args, Object result) {
        if (result instanceof EntryMeta) {
            EntryMeta original = (EntryMeta) result;
            return EntryMeta.merge(original, retFn.invoke(args, original.getV()));
        }
        return retFn.invoke(args, result);
    }

    /**
     * One local owner retries Redis claims and maintenance waits while joiners await
     * its final result. Cancellation returns {@link EntryMeta#absent} for an outer retry.
     * Redis-level retries keep the same promise pending; only a final result, failure,
     * or local cancellation releases joiners.
     */
    public Object get(Object conn, Segment segment, ISeq args, Object key) throws Throwable {
        // Join an existing local owner, or become the owner of all Redis retries.
        Load newLoad = new Load(keysGenerator);
        ConcurrentHashMap<Object, Load> loads = connMap(conn);
        Load prevLoad = loads.putIfAbsent(key, newLoad);
        if (prevLoad != null) {
            return await(key, prevLoad);
        }

        RedisPromise p = newLoad.getPromise();
        Throwable failure = null;
        try {
            p.ownerThread();
            Long readFade = fadeMs(segment);
            while (!p.isInvalid()) {
                newLoad.prepareFetch();
                IPersistentVector entry = s.fetchEntry(conn, key, newLoad,
                        LOAD_MARKER_FADE_SEC * 1000, readFade);
                // Cancellation may race with fetch, even if it successfully claimed a
                // marker. The finally block cleans up any claim before this owner exits.
                if (p.isInvalid()) {
                    return EntryMeta.absent;
                }
                // Read blocked by an active invalidation: we claimed no marker.
                // Wait for that record, then re-fetch to check for other blockers.
                if (entry.count() == 2) {
                    newLoad.clearLoadMarker();
                    newLoad.awaitMaintenance(new MaintenanceWait.InvalidationRecord(entry.valAt(1)),
                                              "entry " + key);
                    continue;
                }

                // Existing Redis entry: a foreign marker, corrupt data, or a cache hit.
                // car/parse-raw decodes Lua true as 1 and false as nil.
                if (entry.valAt(0) != null) {
                    byte[] raw = (byte[]) entry.valAt(1);
                    newLoad.clearLoadMarker();
                    if (Load.isLoadMarker(raw)) {
                        // Polling only wakes us; fetch must revalidate/read the value.
                        newLoad.awaitMaintenance(new MaintenanceWait.ForeignLoad(),
                                                  key);
                        continue;
                    }
                    if (!EntryEnvelope.isEntryEnvelope(raw)) {
                        // Remove an unknown wire format rather than retry it forever.
                        s.delEntry(conn, key);
                        continue;
                    }
                    Object marked = markCached(readEntry(entry, raw));
                    return p.deliver(marked) ? marked : EntryMeta.absent;
                }

                // Cache miss: fetch installed our marker and captured an epoch.
                // Compute once for all local joiners, then validate before delivery.
                newLoad.setValidationEpoch(((Number) entry.valAt(2)).longValue());
                IFn f = segment.getF();
                Object result = f instanceof RestFn ? f.applyTo(args) : AFn.applyToHelper(f, args);
                // User code may have ignored the cancellation interrupt.
                if (p.isInvalid()) {
                    return EntryMeta.absent;
                }
                if (retFn != null) {
                    result = transformResult(args, result);
                }
                Long writeExpiry = expiryMs(segment, key, result);
                boolean isNoCache = false;
                IPersistentSet secIds = null;
                if (result instanceof EntryMeta) {
                    EntryMeta em = (EntryMeta) result;
                    isNoCache = em.isNoCache();
                    secIds = em.getSecIds();
                }
                IPersistentVector keys = completeLoadKeys(key, secIds);
                // Result/expiry callbacks may also race with cancellation.
                if (p.isInvalid()) {
                    return EntryMeta.absent;
                }
                // Cacheable results replace our marker. No-cache results only remove
                // it, but still need secondary-ID validation before callers can use them.
                int completion;
                if (isNoCache) {
                    completion = secIds == null || secIds.count() == 0
                                 ? s.abandonLoad(conn, key, newLoad)
                                 : s.abandonIndexedLoad(conn, keys, newLoad);
                } else {
                    completion = s.completeLoad(conn, keys, result, newLoad, writeExpiry);
                }
                if (completion == LoaderSupport.COMPLETE_LOAD_STORED) {
                    newLoad.clearLoadMarker();
                    // Only already-joined callers share a no-cache result.
                    if (isNoCache) {
                        loads.remove(key, newLoad);
                    }
                    return p.deliver(result) ? result : EntryMeta.absent;
                }
                if (completion == LoaderSupport.COMPLETE_LOAD_ACTIVE_INVALIDATION) {
                    // Retain our marker while waiting so foreign JVMs also wait.
                    // Then abandon it and recompute; the old result is discarded.
                    newLoad.awaitMaintenance(new MaintenanceWait.SecondaryIds(keys),
                                              "secondary index keys " + keys);
                    s.abandonLoad(conn, key, newLoad);
                } else if (completion == LoaderSupport.COMPLETE_LOAD_MARKER_MISMATCH) {
                    // Our claim expired or was replaced. Back off before re-fetching.
                    Thread.sleep(INVALIDATION_POLL_MS);
                }
                // STALE_SEC_ID already deleted our marker and needs no wait.
                // Every unsuccessful completion retries with a fresh claim token,
                // leaving the local result promise pending for existing joiners.
                newLoad.clearLoadMarker();
            }
            return EntryMeta.absent;
        } catch (Throwable t) {
            // Share the transformed failure unless local cancellation won delivery.
            failure = t;
            Throwable delivered = deliverException(p, args, t);
            if (delivered != null) {
                failure = delivered;
                throw delivered;
            }
            return EntryMeta.absent;
        } finally {
            finishLoad(conn, key, newLoad, loads, p, failure);
        }
    }

    /**
     * Release a local load after its owner exits.
     * <p>
     * A non-null marker is a candidate claim that may have reached Redis even when the
     * fetch call failed before its reply arrived. Abandoning it is marker-equality
     * protected, so it cannot remove a replacement value or another loader's marker.
     * The local map entry and result latch are always released, even if Redis cleanup
     * fails. Cleanup failures are suppressed onto the owner failure when available;
     * otherwise they are reported because the load has already produced a result.
     */
    private void finishLoad(Object conn, Object key, Load load,
                            ConcurrentHashMap<Object, Load> loads, RedisPromise promise,
                            Throwable failure) {
        try {
            if (load.getLoadMarker() != null) {
                s.abandonLoad(conn, key, load);
            }
        } catch (Throwable cleanupFailure) {
            if (failure != null) {
                if (cleanupFailure != failure) {
                    failure.addSuppressed(cleanupFailure);
                }
            } else {
                cleanupFailure.printStackTrace();
            }
        } finally {
            load.clearLoadMarker();
            loads.remove(key, load);
            promise.releaseResult();
        }
    }

    private Throwable deliverException(RedisPromise promise, ISeq args, Throwable failure) {
        if (promise.isInvalid()) {
            return null;
        }
        Throwable published;
        try {
            Throwable transformed = retExFn == null ? null : (Throwable) retExFn.invoke(args, failure);
            published = transformed == null ? failure : transformed;
        } catch (Throwable transformFailure) {
            if (transformFailure != failure) {
                transformFailure.addSuppressed(failure);
            }
            published = transformFailure;
        }
        return promise.deliverException(published) ? published : null;
    }

    public Object ifCached(Object conn, Segment segment, Object key) {
        try {
            Load localLoad = connMap(conn).get(key);
            if (localLoad != null) {
                return localLoad.getPromise().getNow();
            }
            Long fadeMs = fadeMs(segment);
            IPersistentVector entry = s.fetchCachedEntry(conn, keysGenerator, key, fadeMs);
            // car/parse-raw decodes Lua true as 1 and false as nil.
            if (entry.valAt(0) != null) {
                byte[] raw = (byte[])entry.valAt(1);
                if (Load.isLoadMarker(raw)) {
                    // A foreign loader currently owns this key. Do not delete
                    // the marker; just report absent so the caller treats this
                    // as "no completed entry available right now".
                    return EntryMeta.absent;
                }
                if (EntryEnvelope.isEntryEnvelope(raw)) {
                    return readEntry(entry, raw);
                }
                // Unknown / corrupt bytes: drop the key so we don't keep
                // returning absent forever.
                s.delEntry(conn, key);
                return EntryMeta.absent;
            }
            return EntryMeta.absent;
        } catch (Exception e) {
            return EntryMeta.absent;
        }
    }

    public void invalidate(Object conn, Object k) {
        ConcurrentHashMap<Object, Load> m = connMap(conn);
        Load l = m.remove(k);
        if (l != null) {
            l.getPromise().invalidate();
            l.getPromise().releaseResult();
        }
    }

    public void invalidateByPred(Object conn, IFn pred) {
        ConcurrentHashMap<Object, Load> m = connMap(conn);
        Iterator<Map.Entry<Object, Load>> iter = m.entrySet().iterator();
        List<RedisPromise> promises = new ArrayList<>();
        while(iter.hasNext()) {
            Map.Entry<Object, Load> e = iter.next();
            if (pred.invoke(e.getKey()) == Boolean.TRUE && m.remove(e.getKey(), e.getValue())) {
                RedisPromise p = e.getValue().getPromise();
                p.invalidate();
                promises.add(p);
            }
        }
        for(RedisPromise p : promises) {
            p.releaseResult();
        }
    }

    public ConcurrentHashMap<Object, ConcurrentHashMap<Object, Load>> getMaint() {
        return maint;
    }

}
