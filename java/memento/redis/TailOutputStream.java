package memento.redis;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * Streaming tail encoder for Redis keys.
 *
 * <p>Writes a leading mode byte ({@link #TAIL_RAW} = {@code 0x00}) into the
 * caller's {@link ByteArrayOutputStream} and passes tail bytes straight through
 * while the tail stays within {@code threshold} bytes. If the tail exceeds
 * {@code threshold}, spills over into a {@link ThreadLocal} SHA-256
 * {@link MessageDigest}, feeding previously written tail bytes and streaming
 * all remaining bytes without growing the underlying buffer further.
 */
public final class TailOutputStream extends OutputStream {

    public static final byte TAIL_RAW = 0x00;
    public static final byte TAIL_SHA256 = 0x01;
    public static final int DEFAULT_THRESHOLD = 128;

    private static final ThreadLocal<MessageDigest> TL_SHA256 = ThreadLocal.withInitial(() -> {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    });

    private final ByteArrayOutputStream out;
    private final int threshold;
    private final int modePos;
    private final int tailStart;
    private int tailBytes;
    private boolean spilled;
    private byte[] prefixAndInitialTail;
    private MessageDigest digest;

    public TailOutputStream(ByteArrayOutputStream out) {
        this(out, DEFAULT_THRESHOLD);
    }

    public TailOutputStream(ByteArrayOutputStream out, int threshold) {
        if (threshold < 0) {
            throw new IllegalArgumentException("threshold must be non-negative: " + threshold);
        }
        this.out = out;
        this.threshold = threshold;
        this.modePos = out.size();
        out.write(TAIL_RAW);
        this.tailStart = out.size();
    }

    private void spill() {
        prefixAndInitialTail = out.toByteArray();
        digest = TL_SHA256.get();
        digest.reset();
        if (tailBytes > 0) {
            digest.update(prefixAndInitialTail, tailStart, tailBytes);
        }
        spilled = true;
    }

    @Override
    public void write(int b) {
        if (spilled) {
            digest.update((byte) b);
        } else if (tailBytes < threshold) {
            out.write(b);
            tailBytes++;
        } else {
            spill();
            digest.update((byte) b);
        }
    }

    @Override
    public void write(byte[] b, int off, int len) {
        if (len == 0) {
            return;
        }
        if (spilled) {
            digest.update(b, off, len);
        } else if (len <= threshold - tailBytes) {
            out.write(b, off, len);
            tailBytes += len;
        } else {
            spill();
            digest.update(b, off, len);
        }
    }

    /**
     * Completes encoding and returns {@code [prefix][0x00][raw-tail]} if within
     * threshold, or {@code [prefix][0x01][32B SHA-256]} if spilled.
     */
    public byte[] finish() {
        if (!spilled) {
            return out.toByteArray();
        }
        byte[] hash = digest.digest();
        byte[] result = new byte[modePos + 1 + hash.length];
        if (modePos > 0) {
            System.arraycopy(prefixAndInitialTail, 0, result, 0, modePos);
        }
        result[modePos] = TAIL_SHA256;
        System.arraycopy(hash, 0, result, modePos + 1, hash.length);
        return result;
    }
}
