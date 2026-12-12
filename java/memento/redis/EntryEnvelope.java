package memento.redis;

import clojure.lang.IFn;
import clojure.lang.IPersistentSet;
import clojure.lang.IPersistentVector;
import clojure.lang.PersistentVector;
import clojure.lang.RT;
import clojure.lang.Symbol;
import memento.base.EntryMeta;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;

public final class EntryEnvelope {

    // -------------------------------------------------------------------------
    // Wire protocol (see doc/internals.md)
    //
    // All Redis values are framed with a leading discriminator byte:
    //   0x01  plain entry:     [0x01][nippy(value)][optional nippy/freeze([segId argsKey])]
    //   0x02  indexed entry:   [0x02][nippy(secIds)][nippy(value)][optional nippy/freeze([segId argsKey])]
    //   0x03  load marker:     [0x03][16B UUID] (handled by Load)
    // -------------------------------------------------------------------------

    public static final byte TYPE_PLAIN = 0x01;
    public static final byte TYPE_INDEXED = 0x02;
    public static final byte TYPE_LOAD_MARKER = 0x03;

    private static final IFn FREEZE;
    private static final IFn THAW;
    private static final IFn FREEZE_TO_OUT;
    private static final IFn THAW_FROM_IN;

    static {
        RT.var("clojure.core", "require").invoke(Symbol.intern("taoensso.nippy"));
        FREEZE = RT.var("taoensso.nippy", "freeze");
        THAW = RT.var("taoensso.nippy", "thaw");
        FREEZE_TO_OUT = RT.var("taoensso.nippy", "freeze-to-out!");
        THAW_FROM_IN = RT.var("taoensso.nippy", "thaw-from-in!");
    }

    private EntryEnvelope() {
    }

    private static ByteArrayOutputStream writeValuePrefix(Object value) {
        Object entryValue = value;
        IPersistentSet secIds = null;
        if (value instanceof EntryMeta) {
            EntryMeta entry = (EntryMeta) value;
            if (entry.isNoCache()) {
                throw new IllegalArgumentException("Cannot store a no-cache EntryMeta");
            }
            entryValue = entry.getV();
            secIds = entry.getSecIds();
        }
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream(64);
            DataOutputStream dos = new DataOutputStream(baos);
            if (secIds == null || secIds.count() == 0) {
                dos.writeByte(TYPE_PLAIN);
                FREEZE_TO_OUT.invoke(dos, entryValue);
            } else {
                dos.writeByte(TYPE_INDEXED);
                FREEZE_TO_OUT.invoke(dos, secIds);
                FREEZE_TO_OUT.invoke(dos, entryValue);
            }
            dos.flush();
            return baos;
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public static byte[] writeEnvelope(Object value) {
        return writeValuePrefix(value).toByteArray();
    }

    /**
     * Write an entry envelope carrying trailing {@code [segmentId argsKey]}
     * metadata for {@code as-map}. Hot-path {@link #readEnvelope} stops right
     * after the value and never decodes the trailing bytes.
     *
     * Uses {@code nippy/freeze} for the trailing metadata so large argument
     * structures (&gt; 8 KB) are LZ4-compressed automatically. If the key
     * metadata contains a type that Nippy cannot freeze, the trailing bytes
     * are omitted so caching still succeeds.
     */
    public static byte[] writeEnvelope(Object value, Object segmentId, Object argsKey) {
        ByteArrayOutputStream baos = writeValuePrefix(value);
        try {
            byte[] keyMeta = (byte[]) FREEZE.invoke(PersistentVector.create(segmentId, argsKey));
            baos.write(keyMeta, 0, keyMeta.length);
        } catch (Exception ignored) {
            // Key metadata is only used for as-map; do not fail cache writes
            // when an Equibytes-supported argument type is not Nippy-freezable.
        }
        return baos.toByteArray();
    }

    /**
     * Returns true if {@code value} is a non-empty {@code byte[]} whose first
     * byte is a known value-envelope discriminator (0x01 plain or 0x02
     * secondary-indexed). Returns false for load markers, other byte sequences, and
     * non-byte[] values. Callers that need to distinguish entries from load
     * markers or corrupt bytes should test with this before decoding.
     */
    public static boolean isEntryEnvelope(Object value) {
        if (!(value instanceof byte[])) {
            return false;
        }
        byte[] env = (byte[]) value;
        if (env.length == 0) {
            return false;
        }
        byte tag = env[0];
        return tag == TYPE_PLAIN || tag == TYPE_INDEXED;
    }

    /**
     * Decode an envelope byte array. Pure: no side effects, no callbacks.
     *   0x01 plain             → value (cached nil is wrapped as EntryMeta)
     *   0x02 secondary-indexed → EntryMeta carrying secondary IDs
     *   0x03 load marker → EntryMeta.absent
     *   anything else → EntryMeta.absent
     *
     * Stops immediately after reading the value; any trailing {@code as-map}
     * key metadata is ignored.
     *
     * Callers that wish to delete corrupt or unexpected bytes from Redis
     * must do so explicitly; this method never mutates Redis state.
     */
    public static Object readEnvelope(byte[] env) {
        if (env == null || env.length == 0) {
            return EntryMeta.absent;
        }
        byte tag = env[0];
        if (tag != TYPE_PLAIN && tag != TYPE_INDEXED) {
            return EntryMeta.absent;
        }
        ByteArrayInputStream bais = new ByteArrayInputStream(env, 1, env.length - 1);
        DataInputStream dis = new DataInputStream(bais);
        if (tag == TYPE_PLAIN) {
            Object value = THAW_FROM_IN.invoke(dis);
            return value == null ? new EntryMeta(null, false, null) : value;
        }
        IPersistentSet secIds = (IPersistentSet) THAW_FROM_IN.invoke(dis);
        return new EntryMeta(THAW_FROM_IN.invoke(dis), false, secIds);
    }

    /**
     * Convenience for {@code asMap}-style readers: if {@code value} is a known
     * entry envelope (0x01 or 0x02), decode it; otherwise return
     * {@link EntryMeta#absent} so the caller can elide the pair.
     */
    public static Object readEnvelopeIfEntry(Object value) {
        if (!isEntryEnvelope(value)) {
            return EntryMeta.absent;
        }
        return readEnvelope((byte[]) value);
    }

    /**
     * Decode an envelope for {@code as-map}. Returns {@code null} if
     * {@code raw} is not a known entry envelope (e.g. a load marker, missing,
     * or corrupt bytes); otherwise returns a 2-element vector
     * {@code [keyMeta unwrappedValue]}, where {@code keyMeta} is the thawed
     * {@code [segmentId argsKey]} vector if present or {@code null} otherwise.
     */
    public static IPersistentVector readAsMapEntry(Object raw) {
        if (!isEntryEnvelope(raw)) {
            return null;
        }
        byte[] env = (byte[]) raw;
        byte tag = env[0];
        ByteArrayInputStream bais = new ByteArrayInputStream(env, 1, env.length - 1);
        DataInputStream dis = new DataInputStream(bais);
        if (tag == TYPE_INDEXED) {
            THAW_FROM_IN.invoke(dis);
        }
        Object value = THAW_FROM_IN.invoke(dis);
        Object keyMeta = null;
        int remaining = bais.available();
        if (remaining > 0) {
            byte[] metaBytes = Arrays.copyOfRange(env, env.length - remaining, env.length);
            keyMeta = THAW.invoke(metaBytes);
        }
        return PersistentVector.create(keyMeta, value);
    }
}
