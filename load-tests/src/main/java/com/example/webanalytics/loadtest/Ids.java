package com.example.webanalytics.loadtest;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * Deterministic, collision-resistant ids without any state: a UUID is {@code (scope hash, sequence)}.
 * The most significant half is a 64-bit hash of the scope with the RFC 4122 version nibble set to 4;
 * the least significant half carries the variant bits and the 62-bit sequence, so the sequence can be
 * read back from a stored id ({@link #sequence}) — the oracle needs no list of generated ids.
 */
public final class Ids {

    private static final long SEQUENCE_MASK = 0x3FFF_FFFF_FFFF_FFFFL;

    private Ids() {
    }

    /** UUID for {@code sequence} (0 ≤ sequence < 2^62) within {@code scope}. Never the nil UUID. */
    public static UUID uuid(long scope, long sequence) {
        if (sequence < 0 || sequence > SEQUENCE_MASK) {
            throw new IllegalArgumentException("sequence out of range: " + sequence);
        }
        long msb = (scope & ~0xF000L) | 0x4000L;
        long lsb = sequence | 0x8000_0000_0000_0000L;
        return new UUID(msb, lsb);
    }

    /** The scope part {@link #uuid} puts into the most significant half. */
    public static long scopeBits(long scope) {
        return (scope & ~0xF000L) | 0x4000L;
    }

    /** Sequence of an id made by {@link #uuid} with the given scope, or -1 if it belongs to another scope. */
    public static long sequence(UUID id, long scope) {
        if (id.getMostSignificantBits() != scopeBits(scope)
                || (id.getLeastSignificantBits() & 0xC000_0000_0000_0000L) != 0x8000_0000_0000_0000L) {
            return -1;
        }
        return id.getLeastSignificantBits() & SEQUENCE_MASK;
    }

    /** Stable 64-bit hash of the parts (FNV-1a over UTF-8 with separators, then a SplitMix64 finalizer). */
    public static long hash(Object... parts) {
        long h = 0xcbf29ce484222325L;
        for (Object part : parts) {
            for (byte b : String.valueOf(part).getBytes(StandardCharsets.UTF_8)) {
                h = (h ^ (b & 0xff)) * 0x100000001b3L;
            }
            h = (h ^ 0x1f) * 0x100000001b3L;
        }
        return mix(h);
    }

    /** SplitMix64 finalizer. */
    public static long mix(long z) {
        z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
        z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
        return z ^ (z >>> 31);
    }
}
