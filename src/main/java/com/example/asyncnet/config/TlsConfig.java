package com.example.asyncnet.config;

/**
 * TLS/mTLS configuration shared by transport implementations.
 * 전송 구현체가 공통으로 사용하는 TLS/mTLS 설정이다.
 *
 * @param mode tls mode (none/server-auth/mutual-auth)
 * @param mode TLS 모드(없음/서버인증/상호인증)
 * @param keyStorePath path to PKCS12 keystore
 * @param keyStorePath PKCS12 키스토어 경로
 * @param keyStorePassword keystore password
 * @param keyStorePassword 키스토어 비밀번호
 * @param trustStorePath path to PKCS12 truststore
 * @param trustStorePath PKCS12 트러스트스토어 경로
 * @param trustStorePassword truststore password
 * @param trustStorePassword 트러스트스토어 비밀번호
 */
public record TlsConfig(
        TlsMode mode,
        String keyStorePath,
        String keyStorePassword,
        String trustStorePath,
        String trustStorePassword
) {
    /**
     * TLS operation mode.
     * TLS 동작 모드이다.
     */
    public enum TlsMode {
        /** Plain TCP without TLS. */
        /** TLS 없이 평문 TCP를 사용한다. */
        NONE,
        /** Server presents certificate; client verifies server identity. */
        /** 서버가 인증서를 제시하고 클라이언트가 서버 신원을 검증한다. */
        SERVER_AUTH,
        /** Mutual TLS where both peers present certificates. */
        /** 양쪽 피어가 모두 인증서를 제시하는 상호 TLS이다. */
        MUTUAL
    }

    /**
     * Indicates whether TLS should be enabled for this config.
     * 이 설정에서 TLS를 활성화해야 하는지 나타낸다.
     *
     * @return true when mode is not {@link TlsMode#NONE}
     * @return 모드가 {@link TlsMode#NONE}이 아니면 true
     */
    public boolean enabled() {
        return mode != TlsMode.NONE;
    }
}
