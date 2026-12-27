package io.fleetsentinel.pipeline.dedup;

import io.fleetsentinel.pipeline.dedup.SeqWindow.Verdict;
import io.fleetsentinel.pipeline.model.Decoded;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/** MQTT는 차량·기록 세대·스트림별로, 이전 형식은 차량별로 재전송을 걸러낸다. */
public class DedupFunction extends KeyedProcessFunction<String, Decoded, Decoded> {
    private static final long serialVersionUID = 1L;

    private final int window;

    private transient ValueState<SeqWindow> state;
    private transient Counter accepted;
    private transient Counter duplicate;
    private transient Counter late;
    private transient Counter tooOld;
    private transient Counter bootReset;

    public DedupFunction(int window) {
        // 첫 레코드가 들어오기 전에 잘못된 작업 설정을 거절한다.
        SeqWindow.validateSize(window);
        this.window = window;
    }

    @Override
    public void open(OpenContext openContext) {
        // 기존 체크포인트의 키별 비트맵을 복구할 수 있도록 상태 이름을 유지한다.
        state = getRuntimeContext().getState(new ValueStateDescriptor<>("seq-window", SeqWindow.class));

        var group = getRuntimeContext().getMetricGroup().addGroup("dedup");
        accepted = group.counter("accepted");
        duplicate = group.counter("duplicate");
        late = group.counter("late");
        tooOld = group.counter("too_old");
        bootReset = group.counter("boot_reset");
    }

    @Override
    public void processElement(Decoded record, Context ctx, Collector<Decoded> out) throws Exception {
        // 서버 클립 참조는 순번이 항상 0이다. 센서 순번과 섞지 않고 저장소에서 클립별 boot_id로 구분한다.
        if (record.serverClipReference()) {
            accepted.inc();
            out.collect(record);
            return;
        }

        SeqWindow previous = state.value();
        SeqWindow current = previous == null ? new SeqWindow(window) : previous.resizedTo(window);
        Verdict verdict = current.accept(record.bootId(), record.seq());

        // 복구 후 크기를 바꾼 창은 첫 입력이 중복이더라도 저장한다.
        boolean received = verdict != Verdict.DUPLICATE && verdict != Verdict.TOO_OLD;
        if (received || current != previous) state.update(current);

        switch (verdict) {
            case LATE -> late.inc();
            case BOOT_RESET -> bootReset.inc();
            case DUPLICATE -> duplicate.inc();
            case TOO_OLD -> tooOld.inc();
        }
        if (received) {
            accepted.inc();
            out.collect(record);
        } else if (verdict == Verdict.TOO_OLD && record.mqtt()) {
            // MQTT 재전송은 수신 여부를 확인할 수 없을 만큼 늦을 수 있다.
            // 저장소가 중복을 처리하고 실시간 경보는 관측 시각을 따로 확인한다.
            out.collect(record);
        }
    }
}
