package memento.redis;

import clojure.lang.IFn;
import clojure.lang.IPersistentSet;
import clojure.lang.RT;
import clojure.lang.Symbol;
import memento.base.EntryMeta;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

public final class EntryEnvelope {

    // -------------------------------------------------------------------------
    // Wire protocol (see doc/secondary-index-invalidation.md)
    //
    // All Redis values are framed with a leading discriminator byte:
    //   0x01  plain entry:     [0x01][nippy(value)]
    //   0x02  indexed entry:   [0x02][nippy(secIds)][nippy(value)]
    //   0x03  load marker:     [0x03][16B UUID] (handled by Load)
    // -------------------------------------------------------------------------

    public static final byte TYPE_PLAIN = 0x01;
    public static final byte TYPE_INDEXED = 0x02;
    public static final byte TYPE_LOAD_MARKER = 0x03;

    private static final IFn FREEZE_TO_OUT;
    private static final IFn THAW_FROM_IN;

    static {
        RT.var("clojure.core", "require").invoke(Symbol.intern("taoensso.nippy"));
        FREEZE_TO_OUT = RT.var("taoensso.nippy", "freeze-to-out!");
        THAW_FROM_IN = RT.var("taoensso.nippy", "thaw-from-in!");
    }

    private EntryEnvelope() {
    }

    public static byte[] writeEnvelope(Object value) {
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
            return baos.toByteArray();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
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
}
