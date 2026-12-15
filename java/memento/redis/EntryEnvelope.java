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
import java.io.EOFException;
import java.io.IOException;
import java.util.Arrays;
import java.util.zip.Deflater;
import java.util.zip.Inflater;
import java.util.zip.InflaterInputStream;
import java.util.zip.ZipException;

public final class EntryEnvelope {

    // -------------------------------------------------------------------------
    // Wire protocol (see doc/internals.md)
    //
    // All Redis values are framed with a leading discriminator byte:
    //   0x01  plain entry:            [0x01][nippy(value)][optional keyMeta]
    //   0x02  indexed entry:          [0x02][nippy(secIds)][nippy(value)][optional keyMeta]
    //   0x03  load marker:            [0x03][16B UUID] (handled by Load)
    //   0x04  deflated plain entry:   [0x04][4B compLen][raw-deflate(nippy(value))][optional keyMeta]
    //   0x05  deflated indexed entry: [0x05][4B compLen][raw-deflate(nippy(secIds) + nippy(value))][optional keyMeta]
    //
    // Optional trailing keyMeta encodes [segmentId argsKey] for as-map:
    //   0x00  raw:                    [0x00][nippy([segId argsKey])]
    //   0x01  deflated:               [0x01][raw-deflate(nippy([segId argsKey]))]
    // -------------------------------------------------------------------------

    public static final byte TYPE_PLAIN = 0x01;
    public static final byte TYPE_INDEXED = 0x02;
    public static final byte TYPE_LOAD_MARKER = 0x03;
    public static final byte TYPE_PLAIN_DEFLATE = 0x04;
    public static final byte TYPE_INDEXED_DEFLATE = 0x05;

    private static final byte META_RAW = 0x00;
    private static final byte META_DEFLATE = 0x01;
    public static final int COMPRESS_THRESHOLD = 2048;

    private static final IFn FREEZE_TO_OUT;
    private static final IFn THAW_FROM_IN;

    static {
        RT.var("clojure.core", "require").invoke(Symbol.intern("taoensso.nippy"));
        FREEZE_TO_OUT = RT.var("taoensso.nippy", "freeze-to-out!");
        THAW_FROM_IN = RT.var("taoensso.nippy", "thaw-from-in!");
    }

    private EntryEnvelope() {
    }

    /**
     * Compresses {@code raw[off .. off+len)} using raw DEFLATE (BEST_SPEED, nowrap=true).
     * Returns the compressed bytes only when {@code compLen + headerOverhead < len},
     * otherwise returns {@code null} (stopping early if output would not shrink).
     */
    private static byte[] tryDeflate(byte[] raw, int off, int len, int headerOverhead) {
        if (len <= COMPRESS_THRESHOLD) {
            return null;
        }
        int maxOut = len - headerOverhead - 1;
        if (maxOut <= 0) {
            return null;
        }
        byte[] out = new byte[maxOut];
        Deflater deflater = new Deflater(Deflater.BEST_SPEED, true);
        try {
            deflater.setInput(raw, off, len);
            deflater.finish();
            int pos = 0;
            while (!deflater.finished() && pos < maxOut) {
                int n = deflater.deflate(out, pos, maxOut - pos);
                if (n == 0) {
                    break;
                }
                pos += n;
            }
            if (!deflater.finished()) {
                return null;
            }
            return pos == out.length ? out : Arrays.copyOf(out, pos);
        } finally {
            deflater.end();
        }
    }

    private static void writeIntBE(ByteArrayOutputStream out, int v) {
        out.write((v >>> 24) & 0xFF);
        out.write((v >>> 16) & 0xFF);
        out.write((v >>> 8) & 0xFF);
        out.write(v & 0xFF);
    }

    private static int readIntBE(byte[] buf, int off) {
        return ((buf[off] & 0xFF) << 24)
                | ((buf[off + 1] & 0xFF) << 16)
                | ((buf[off + 2] & 0xFF) << 8)
                | (buf[off + 3] & 0xFF);
    }

    /**
     * InflaterInputStream for raw DEFLATE ({@code nowrap=true}) that feeds the
     * single trailing dummy byte required by {@link Inflater#Inflater(boolean)}
     * when the underlying slice reaches EOF.
     */
    private static InflaterInputStream newRawInflaterStream(byte[] data, int off, int length, Inflater inflater) {
        return new InflaterInputStream(new ByteArrayInputStream(data, off, length), inflater) {
            private boolean eofDummyFed = false;

            @Override
            protected void fill() throws IOException {
                len = in.read(buf, 0, buf.length);
                if (len == -1) {
                    if (eofDummyFed) {
                        throw new EOFException("Unexpected end of DEFLATE input stream");
                    }
                    eofDummyFed = true;
                    buf[0] = 0;
                    len = 1;
                }
                inf.setInput(buf, 0, len);
            }
        };
    }

    private static EntryMeta requireCacheableMeta(Object value) {
        if (!(value instanceof EntryMeta)) {
            return null;
        }
        EntryMeta entry = (EntryMeta) value;
        if (entry.isNoCache()) {
            throw new IllegalArgumentException("Cannot store a no-cache EntryMeta");
        }
        return entry;
    }

    private static ByteArrayOutputStream maybeDeflatePrefix(ByteArrayOutputStream baos, boolean indexed) {
        int rawPayloadLen = baos.size() - 1;
        if (rawPayloadLen <= COMPRESS_THRESHOLD) {
            return baos;
        }
        byte[] full = baos.toByteArray();
        byte[] comp = tryDeflate(full, 1, rawPayloadLen, 4);
        if (comp == null) {
            return baos;
        }
        ByteArrayOutputStream compBaos = new ByteArrayOutputStream(5 + comp.length + 32);
        compBaos.write(indexed ? TYPE_INDEXED_DEFLATE : TYPE_PLAIN_DEFLATE);
        writeIntBE(compBaos, comp.length);
        compBaos.write(comp, 0, comp.length);
        return compBaos;
    }

    private static ByteArrayOutputStream freezeValuePrefix(Object entryValue, IPersistentSet secIds) throws IOException {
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
    }

    private static ByteArrayOutputStream writeValuePrefix(Object value) {
        EntryMeta entry = requireCacheableMeta(value);
        Object entryValue = entry != null ? entry.getV() : value;
        IPersistentSet secIds = entry != null ? entry.getSecIds() : null;
        boolean indexed = secIds != null && secIds.count() > 0;
        try {
            return maybeDeflatePrefix(freezeValuePrefix(entryValue, secIds), indexed);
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
     * Uses {@code nippy/freeze-to-out!} with raw DEFLATE compression when the
     * serialized metadata exceeds {@link #COMPRESS_THRESHOLD} bytes and shrinks.
     * If the key metadata contains a type that Nippy cannot freeze, the trailing
     * bytes are omitted so caching still succeeds.
     */
    public static byte[] writeEnvelope(Object value, Object segmentId, Object argsKey) {
        ByteArrayOutputStream baos = writeValuePrefix(value);
        try {
            ByteArrayOutputStream metaBaos = new ByteArrayOutputStream(64);
            DataOutputStream metaDos = new DataOutputStream(metaBaos);
            FREEZE_TO_OUT.invoke(metaDos, PersistentVector.create(segmentId, argsKey));
            metaDos.flush();
            byte[] metaRaw = metaBaos.toByteArray();
            byte[] metaComp = tryDeflate(metaRaw, 0, metaRaw.length, 0);
            if (metaComp != null) {
                baos.write(META_DEFLATE);
                baos.write(metaComp, 0, metaComp.length);
            } else {
                baos.write(META_RAW);
                baos.write(metaRaw, 0, metaRaw.length);
            }
        } catch (Exception ignored) {
            // Key metadata is only used for as-map; do not fail cache writes
            // when an Equibytes-supported argument type is not Nippy-freezable.
        }
        return baos.toByteArray();
    }

    /**
     * Returns true if {@code value} is a non-empty {@code byte[]} whose first
     * byte is a known value-envelope discriminator (0x01, 0x02, 0x04, or 0x05).
     * Returns false for load markers, other byte sequences, and non-byte[]
     * values. Callers that need to distinguish entries from load markers or
     * corrupt bytes should test with this before decoding.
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
        return tag == TYPE_PLAIN
                || tag == TYPE_INDEXED
                || tag == TYPE_PLAIN_DEFLATE
                || tag == TYPE_INDEXED_DEFLATE;
    }

    /**
     * Returns true if {@code env} is a plain (non-indexed) entry envelope
     * (0x01 raw or 0x04 deflated).
     */
    public static boolean isPlainEntry(byte[] env) {
        if (env == null || env.length == 0) {
            return false;
        }
        byte tag = env[0];
        return tag == TYPE_PLAIN || tag == TYPE_PLAIN_DEFLATE;
    }

    private static Object thawValue(boolean indexed, DataInputStream dis) {
        if (!indexed) {
            Object value = THAW_FROM_IN.invoke(dis);
            return value == null ? new EntryMeta(null, false, null) : value;
        }
        IPersistentSet secIds = (IPersistentSet) THAW_FROM_IN.invoke(dis);
        return new EntryMeta(THAW_FROM_IN.invoke(dis), false, secIds);
    }

    private static Object thawUnwrappedValue(boolean indexed, DataInputStream dis) {
        if (indexed) {
            THAW_FROM_IN.invoke(dis);
        }
        return THAW_FROM_IN.invoke(dis);
    }

    private static Object readKeyMeta(byte[] env, int metaOff) {
        if (metaOff >= env.length) {
            return null;
        }
        byte metaTag = env[metaOff];
        int dataOff = metaOff + 1;
        int dataLen = env.length - dataOff;
        if (metaTag == META_RAW) {
            DataInputStream dis = new DataInputStream(new ByteArrayInputStream(env, dataOff, dataLen));
            return THAW_FROM_IN.invoke(dis);
        }
        if (metaTag == META_DEFLATE) {
            Inflater inflater = new Inflater(true);
            try (InflaterInputStream iis = newRawInflaterStream(env, dataOff, dataLen, inflater);
                 DataInputStream dis = new DataInputStream(iis)) {
                return THAW_FROM_IN.invoke(dis);
            } catch (IOException e) {
                throw new RuntimeException(e);
            } finally {
                inflater.end();
            }
        }
        return null;
    }

    private static int deflatedLength(byte[] env) {
        if (env.length < 5) {
            return -1;
        }
        int compLen = readIntBE(env, 1);
        return (compLen <= 0 || compLen > env.length - 5) ? -1 : compLen;
    }

    private static Object readDeflatedValue(byte[] env, int compLen, boolean indexed, boolean unwrap) {
        Inflater inflater = new Inflater(true);
        try (InflaterInputStream iis = newRawInflaterStream(env, 5, compLen, inflater);
             DataInputStream dis = new DataInputStream(iis)) {
            return unwrap ? thawUnwrappedValue(indexed, dis) : thawValue(indexed, dis);
        } catch (IOException e) {
            throw new RuntimeException(e);
        } finally {
            inflater.end();
        }
    }

    private static boolean isRawEnvelopeTag(byte tag) {
        return tag == TYPE_PLAIN || tag == TYPE_INDEXED;
    }

    private static boolean isDeflatedEnvelopeTag(byte tag) {
        return tag == TYPE_PLAIN_DEFLATE || tag == TYPE_INDEXED_DEFLATE;
    }

    private static boolean isMalformedPayload(Throwable failure) {
        // Nippy wraps I/O errors while decoding a typed value. Other thaw
        // failures, such as a missing custom reader, can be JVM-specific.
        for (int depth = 0; failure != null && depth < 64; depth++, failure = failure.getCause()) {
            if (failure instanceof EOFException || failure instanceof ZipException) {
                return true;
            }
        }
        return false;
    }

    /**
     * Decode an envelope byte array. Pure: no side effects, no callbacks.
     *   0x01 / 0x04 plain             → value (cached nil is wrapped as EntryMeta)
     *   0x02 / 0x05 secondary-indexed → EntryMeta carrying secondary IDs
     *   0x03 load marker              → EntryMeta.absent
     *   unknown or malformed framing, EOF, invalid DEFLATE → EntryMeta.absent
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
        try {
            if (isRawEnvelopeTag(tag)) {
                DataInputStream dis = new DataInputStream(new ByteArrayInputStream(env, 1, env.length - 1));
                return thawValue(tag == TYPE_INDEXED, dis);
            }
            if (isDeflatedEnvelopeTag(tag)) {
                int compLen = deflatedLength(env);
                return compLen < 0 ? EntryMeta.absent : readDeflatedValue(env, compLen, tag == TYPE_INDEXED_DEFLATE, false);
            }
            return EntryMeta.absent;
        } catch (Exception failure) {
            if (isMalformedPayload(failure)) {
                return EntryMeta.absent;
            }
            throw failure;
        }
    }

    /**
     * Convenience for {@code asMap}-style readers: if {@code value} is a known
     * entry envelope (0x01, 0x02, 0x04, or 0x05), decode it; otherwise return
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
        if (isRawEnvelopeTag(tag)) {
            ByteArrayInputStream bais = new ByteArrayInputStream(env, 1, env.length - 1);
            Object value = thawUnwrappedValue(tag == TYPE_INDEXED, new DataInputStream(bais));
            return PersistentVector.create(readKeyMeta(env, env.length - bais.available()), value);
        }
        int compLen = deflatedLength(env);
        if (compLen < 0) {
            return null;
        }
        Object value = readDeflatedValue(env, compLen, tag == TYPE_INDEXED_DEFLATE, true);
        return PersistentVector.create(readKeyMeta(env, 5 + compLen), value);
    }
}
