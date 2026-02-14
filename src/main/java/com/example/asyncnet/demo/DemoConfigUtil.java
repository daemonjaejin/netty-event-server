package com.example.asyncnet.demo;

import com.example.asyncnet.config.TlsConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Shared command-line/system-property parsing helper for demo entry points.
 * 데모 엔트리 포인트에서 공통으로 사용하는 커맨드라인/시스템 속성 파싱 헬퍼이다.
 */
final class DemoConfigUtil {
    private static final Logger log = LoggerFactory.getLogger(DemoConfigUtil.class);

    private DemoConfigUtil() {
    }

    /**
     * Builds TLS config from JVM system properties.
     * JVM 시스템 속성으로부터 TLS 설정을 생성한다.
     *
     * <p>Properties:</p>
     * <p>속성:</p>
     * <p>{@code tls.mode}, {@code tls.keystore}, {@code tls.keystore.password},
     * {@code tls.truststore}, {@code tls.truststore.password}</p>
     *
     * @return parsed TLS configuration
     * @return 파싱된 TLS 설정
     */
    static TlsConfig tlsFromSystemProperties() {
        String mode = System.getProperty("tls.mode", "NONE").trim().toUpperCase();
        TlsConfig.TlsMode tlsMode = TlsConfig.TlsMode.valueOf(mode);
        String keyStore = System.getProperty("tls.keystore", "");
        String keyStorePassword = System.getProperty("tls.keystore.password", "");
        String trustStore = System.getProperty("tls.truststore", "");
        String trustStorePassword = System.getProperty("tls.truststore.password", "");
        TlsConfig tlsConfig = new TlsConfig(tlsMode, keyStore, keyStorePassword, trustStore, trustStorePassword);
        log.info("TLS mode={}", tlsConfig.mode());
        return tlsConfig;
    }

    /**
     * Reads integer argument at index or returns default when missing.
     * 지정 인덱스의 정수 인자를 읽거나 없으면 기본값을 반환한다.
     *
     * @param args command arguments
     * @param args 커맨드 인자
     * @param index index to inspect
     * @param index 확인할 인덱스
     * @param defaultValue fallback value
     * @param defaultValue 기본값
     * @return parsed integer or default
     * @return 파싱된 정수 또는 기본값
     */
    static int intArg(String[] args, int index, int defaultValue) {
        if (args.length <= index) {
            return defaultValue;
        }
        return Integer.parseInt(args[index]);
    }

    /**
     * Reads string argument at index or returns default when missing.
     * 지정 인덱스의 문자열 인자를 읽거나 없으면 기본값을 반환한다.
     *
     * @param args command arguments
     * @param args 커맨드 인자
     * @param index index to inspect
     * @param index 확인할 인덱스
     * @param defaultValue fallback value
     * @param defaultValue 기본값
     * @return parsed string or default
     * @return 파싱된 문자열 또는 기본값
     */
    static String strArg(String[] args, int index, String defaultValue) {
        if (args.length <= index) {
            return defaultValue;
        }
        return args[index];
    }
}
