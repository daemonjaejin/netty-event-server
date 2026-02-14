package com.example.asyncnet.config;

import java.time.Duration;

/**
 * Retry policy for request re-attempts.
 * 요청 재시도를 위한 재시도 정책이다.
 *
 * @param maxAttempts total attempts including first call
 * @param maxAttempts 첫 호출을 포함한 총 시도 횟수
 * @param initialBackoff delay before second attempt
 * @param initialBackoff 두 번째 시도 전 대기 시간
 * @param multiplier exponential growth factor
 * @param multiplier 지수 증가 계수
 */
public record RetryPolicy(int maxAttempts, Duration initialBackoff, double multiplier) {
    /**
     * Calculates delay for the next retry attempt.
     * 다음 재시도까지의 지연 시간을 계산한다.
     *
     * @param attempt 1-based attempt number that just failed
     * @param attempt 방금 실패한 1부터 시작하는 시도 번호
     * @return backoff duration to wait before next attempt
     * @return 다음 시도 전에 대기할 백오프 시간
     */
    public Duration backoffForAttempt(int attempt) {
        double factor = Math.pow(multiplier, Math.max(0, attempt - 1));
        return Duration.ofMillis((long) (initialBackoff.toMillis() * factor));
    }
}
