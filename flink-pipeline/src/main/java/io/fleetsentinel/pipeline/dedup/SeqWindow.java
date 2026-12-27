package io.fleetsentinel.pipeline.dedup;

import java.io.Serializable;
import java.util.Arrays;

/** 전송 키마다 최근 순번의 수신 여부를 한 비트씩 기록한다. 기본 4,096개에 512바이트를 쓴다. */
public final class SeqWindow implements Serializable {
    private static final long serialVersionUID = 1L;
    public static final int DEFAULT_WINDOW = 4096;

    private final int window;
    private final int mask;
    private final byte[] bits;
    private String bootId;
    // 지금까지 본 가장 큰 순번이 창의 오른쪽 끝이다.
    private long lastSeen = -1;

    // 기존 Kryo 체크포인트가 두 필드를 순서대로 읽는다. 결번 집계는 더 이상 갱신하지 않는다.
    @SuppressWarnings("unused")
    private long contiguous, lost;

    public SeqWindow() {
        this(DEFAULT_WINDOW);
    }

    public SeqWindow(int window) {
        validateSize(window);
        this.window = window;
        this.mask = window - 1;
        this.bits = new byte[(window + Byte.SIZE - 1) / Byte.SIZE];
    }

    static void validateSize(int size) {
        if (size <= 0 || Integer.bitCount(size) != 1) {
            throw new IllegalArgumentException("dedup-window는 양의 2의 거듭제곱이어야 한다: " + size);
        }
    }

    SeqWindow resizedTo(int size) {
        if (size == window) return this;
        var resized = new SeqWindow(size);
        resized.bootId = bootId;
        resized.lastSeen = lastSeen;

        // 창 크기가 바뀌면 같은 순번의 비트 위치도 바뀐다. 두 창이 겹치는 구간만 옮긴다.
        int overlap = Math.min(window, size);
        for (int offset = 0; offset < overlap && offset <= lastSeen; offset++) {
            long seq = lastSeen - offset;
            if (received(seq)) resized.markReceived(seq);
        }
        return resized;
    }

    public Verdict accept(String boot, long seq) {
        if (bootId == null || !bootId.equals(boot)) {
            Verdict first = bootId == null ? Verdict.ACCEPT : Verdict.BOOT_RESET;
            bootId = boot;
            lastSeen = seq;
            Arrays.fill(bits, (byte) 0);
            markReceived(seq);
            return first;
        }

        // 창 밖의 순번은 이미 다른 순번이 같은 비트를 쓸 수 있어 조회 전에 걸러낸다.
        if (seq <= lastSeen - window) return Verdict.TOO_OLD;
        if (seq <= lastSeen) {
            if (received(seq)) return Verdict.DUPLICATE;
            markReceived(seq);
            return Verdict.LATE;
        }

        // 한 바퀴 이상 건너뛰면 기존 비트가 모두 만료된다. 그 외에는 새로 들어온 자리만 비운다.
        if (seq - lastSeen >= window) {
            Arrays.fill(bits, (byte) 0);
        } else {
            // seq가 Long.MAX_VALUE여도 마지막 순번을 넘기지 않는다.
            for (long previous = lastSeen; previous < seq; previous++) clear(previous + 1);
        }
        lastSeen = seq;
        markReceived(seq);
        return Verdict.ACCEPT;
    }

    private int index(long seq) {
        // 창 크기가 2의 거듭제곱이므로 하위 비트만 남기면 같은 자리를 순환한다.
        return (int) (seq & mask);
    }

    private boolean received(long seq) {
        int slot = index(seq);
        return (bits[slot / Byte.SIZE] & (1 << (slot % Byte.SIZE))) != 0;
    }

    private void markReceived(long seq) {
        int slot = index(seq);
        bits[slot / Byte.SIZE] |= (byte) (1 << (slot % Byte.SIZE));
    }

    private void clear(long seq) {
        int slot = index(seq);
        bits[slot / Byte.SIZE] &= (byte) ~(1 << (slot % Byte.SIZE));
    }

    public enum Verdict { ACCEPT, LATE, BOOT_RESET, DUPLICATE, TOO_OLD }
}
