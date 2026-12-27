package io.fleetsentinel.api;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * 조회·경보, 라이브 관제(WebRTC 시그널링 포함), 클립 제어를 함께 배포한다.
 * 라이브와 클립은 필요한 저장소와 MQTT 인증서가 준비된 환경에서 각각 활성화한다.
 * 차량 배치 수집과 저장 ACK는 service-telemetry-ingestion이 담당한다.
 */
@SpringBootApplication
@EnableScheduling   // SSE 폴링 주기 작업에 필요하다
public class ApiApplication {

    public static void main(String[] args) {
        SpringApplication.run(ApiApplication.class, args);
    }
}
