package io.fleetsentinel.pipeline.dedup;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.fleetsentinel.pipeline.dedup.SeqWindow.Verdict;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SeqWindowTest {

    private static final String BOOT = "boot-a";

    @Nested
    @DisplayName("기본 판정")
    class Basic {

        @Test
        @DisplayName("순차 도착은 전부 통과한다")
        void sequential() {
            var w = new SeqWindow(64);
            for (long i = 0; i < 200; i++) {
                assertThat(w.accept(BOOT, i)).isEqualTo(Verdict.ACCEPT);
            }
        }

        @ParameterizedTest
        @ValueSource(ints = {1, 2, 4})
        @DisplayName("8개 미만의 순번을 담는 창도 한 바퀴 돌면 같은 비트를 재사용한다")
        void subByteWindow(int size) {
            var window = new SeqWindow(size);
            assertThat(window.accept(BOOT, 0)).isEqualTo(Verdict.ACCEPT);
            assertThat(window.accept(BOOT, size)).isEqualTo(Verdict.ACCEPT);
            assertThat(window.accept(BOOT, 0)).isEqualTo(Verdict.TOO_OLD);
            assertThat(window.accept(BOOT, size)).isEqualTo(Verdict.DUPLICATE);
        }

        @Test
        @DisplayName("가장 큰 순번에 도달해도 창 이동이 끝나고 남은 결번을 메울 수 있다")
        void sequenceAtLongLimit() {
            var window = new SeqWindow(8);
            long last = Long.MAX_VALUE;
            window.accept(BOOT, last - 8);
            window.accept(BOOT, last - 2);
            assertThat(window.accept(BOOT, last)).isEqualTo(Verdict.ACCEPT);
            assertThat(window.accept(BOOT, last - 8)).isEqualTo(Verdict.TOO_OLD);
            assertThat(window.accept(BOOT, last - 1)).isEqualTo(Verdict.LATE);
            assertThat(window.accept(BOOT, last - 2)).isEqualTo(Verdict.DUPLICATE);
        }

        @Test
        @DisplayName("같은 순번을 다시 받으면 중복으로 판정한다")
        void duplicateIsIdempotent() {
            var w = new SeqWindow(64);
            w.accept(BOOT, 0);
            w.accept(BOOT, 1);
            assertThat(w.accept(BOOT, 1)).isEqualTo(Verdict.DUPLICATE);
            assertThat(w.accept(BOOT, 1)).isEqualTo(Verdict.DUPLICATE);
            assertThat(w.accept(BOOT, 0)).isEqualTo(Verdict.DUPLICATE);
        }

        @Test
        @DisplayName("순서 역전으로 늦게 온 새 레코드는 통과시킨다")
        void lateButNew() {
            var w = new SeqWindow(64);
            w.accept(BOOT, 0);
            w.accept(BOOT, 5);                       // 1~4를 건너뛰었다

            assertThat(w.accept(BOOT, 3)).isEqualTo(Verdict.LATE);
            assertThat(w.accept(BOOT, 3)).isEqualTo(Verdict.DUPLICATE);  // 두 번째는 중복
            assertThat(w.accept(BOOT, 1)).isEqualTo(Verdict.LATE);
            assertThat(w.accept(BOOT, 2)).isEqualTo(Verdict.LATE);
            assertThat(w.accept(BOOT, 5)).isEqualTo(Verdict.DUPLICATE);
        }

        @Test
        @DisplayName("창 밖의 순번은 TOO_OLD로 분류한다")
        void tooOld() {
            var w = new SeqWindow(64);
            for (long i = 0; i < 200; i++) {
                w.accept(BOOT, i);
            }
            assertThat(w.accept(BOOT, 10)).isEqualTo(Verdict.TOO_OLD);
        }
    }

    @Test
    void jumpBeyondWindowClearsAllPreviouslyUsedSlots() {
        var window = new SeqWindow(64);
        for (int i = 0; i < 64; i++) window.accept(BOOT, i);
        assertThat(window.accept(BOOT, 1000)).isEqualTo(Verdict.ACCEPT);
        assertThat(window.accept(BOOT, 936)).isEqualTo(Verdict.TOO_OLD);
        assertThat(window.accept(BOOT, 937)).isEqualTo(Verdict.LATE);
        assertThat(window.accept(BOOT, 937)).isEqualTo(Verdict.DUPLICATE);
    }

    @Test
    void resizingRemapsOverlappingSlotsAndDoesNotInventOlderReceipts() {
        var window = new SeqWindow(16);
        window.accept(BOOT, 5);
        window.accept(BOOT, 13);
        window.accept(BOOT, 18);
        var smaller = window.resizedTo(8);
        assertThat(smaller.accept(BOOT, 5)).isEqualTo(Verdict.TOO_OLD);
        assertThat(smaller.accept(BOOT, 13)).isEqualTo(Verdict.DUPLICATE);
        var larger = smaller.resizedTo(16);
        assertThat(larger.accept(BOOT, 13)).isEqualTo(Verdict.DUPLICATE);
        assertThat(larger.accept(BOOT, 18)).isEqualTo(Verdict.DUPLICATE);
        assertThat(larger.accept(BOOT, 5)).isEqualTo(Verdict.LATE);
    }

    @Nested
    @DisplayName("boot_id 리셋")
    class BootReset {

        @Test
        @DisplayName("boot_id가 바뀌면 이전 순번을 다시 받을 수 있다")
        void resetOnNewBoot() {
            var w = new SeqWindow(64);
            for (long i = 0; i < 100; i++) {
                w.accept(BOOT, i);
            }
            assertThat(w.accept("boot-b", 0)).isEqualTo(Verdict.BOOT_RESET);
            assertThat(w.accept("boot-b", 1)).isEqualTo(Verdict.ACCEPT);
        }
    }

    @Nested
    @DisplayName("상태 크기")
    class StateSize {

        @Test
        @DisplayName("데이터가 늘어도 상태가 커지지 않는다")
        void constantState() {
            var small = new SeqWindow(4096);
            var large = new SeqWindow(4096);
            for (long i = 0; i < 1_000; i++) {
                small.accept(BOOT, i);
            }
            for (long i = 0; i < 50_000; i++) {
                large.accept(BOOT, i);
            }
            assertThat(serializedSize(small)).isEqualTo(serializedSize(large));
        }

        private int serializedSize(SeqWindow w) {
            try (var bos = new java.io.ByteArrayOutputStream();
                 var oos = new java.io.ObjectOutputStream(bos)) {
                oos.writeObject(w);
                oos.flush();
                return bos.size();
            } catch (java.io.IOException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    @Test
    @DisplayName("window는 양의 2의 거듭제곱이어야 한다")
    void windowMustBePowerOfTwo() {
        assertThatThrownBy(() -> new DedupFunction(3))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("dedup-window");
        assertThatThrownBy(() -> new SeqWindow(100))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SeqWindow(0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
