package io.fleetsentinel.pipeline;

import org.apache.flink.util.ParameterTool;

/** JAR 실행 시 --job으로 선택한 작업 하나만 제출한다. */
public final class TelemetryPipeline {
    private TelemetryPipeline() {}

    public static void main(String[] args) throws Exception {
        String job = ParameterTool.fromArgs(args).getRequired("job");
        switch (SqlPipeline.Job.parse(job)) {
            case ALERTS -> AlertPipeline.main(args);
            case STORAGE -> StoragePipeline.main(args);
        }
    }
}
