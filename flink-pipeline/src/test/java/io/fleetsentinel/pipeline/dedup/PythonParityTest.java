package io.fleetsentinel.pipeline.dedup;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class PythonParityTest {
    @Test
    @DisplayName("Python 기준 데이터 3,000건의 판정과 마지막 수신 순번을 대조한다")
    void matchesPython() throws IOException {
        try (var input = getClass().getResourceAsStream("/dedup_cross.json")) {
            var fixture = new ObjectMapper().readTree(input);
            var window = new SeqWindow(fixture.required("window").intValue());
            var sequences = fixture.required("seqs");
            var verdicts = fixture.required("verdicts");
            assertThat(sequences.size()).isEqualTo(3000);
            assertThat(verdicts.size()).isEqualTo(sequences.size());

            for (int i = 0; i < sequences.size(); i++) {
                var pair = sequences.get(i);
                String boot = pair.required(0).textValue();
                long seq = pair.required(1).longValue();
                assertThat(window.accept(boot, seq).name())
                        .as("입력 %d  boot=%s seq=%d", i, boot, seq)
                        .isEqualTo(verdicts.get(i).textValue());
            }

            String boot = sequences.get(sequences.size() - 1).required(0).textValue();
            long last = fixture.required("last_seen").longValue();
            assertThat(window.accept(boot, last)).isEqualTo(SeqWindow.Verdict.DUPLICATE);
            assertThat(window.accept(boot, last + 1)).isEqualTo(SeqWindow.Verdict.ACCEPT);
        }
    }
}
