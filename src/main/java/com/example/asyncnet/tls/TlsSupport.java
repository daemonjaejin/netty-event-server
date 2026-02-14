package com.example.asyncnet.tls;

import com.example.asyncnet.config.TlsConfig;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.FileInputStream;
import java.io.InputStream;
import java.security.KeyStore;

/**
 * TLS context factory for both JDK SSL (MINA) and Netty SSL context.
 * JDK SSL(MINA)와 Netty SSL 컨텍스트를 모두 생성하는 TLS 컨텍스트 팩토리이다.
 *
 * <p>Why: keeps certificate loading and mode handling in one place.</p>
 * <p>이유: 인증서 로딩과 모드 처리를 한 곳에 모아 관리하기 위함이다.</p>
 * <p>CAUTION: demo uses PKCS12 paths from config directly; production code should externalize secrets.</p>
 * <p>주의: 데모는 설정의 PKCS12 경로를 직접 사용하며 운영 코드에서는 비밀정보를 외부화해야 한다.</p>
 */
public final class TlsSupport {
    private TlsSupport() {
    }

    /**
     * Builds JDK {@link SSLContext} used by MINA SSL filter.
     * MINA SSL 필터에서 사용하는 JDK {@link SSLContext}를 생성한다.
     *
     * @param config tls configuration
     * @param config TLS 설정
     * @param server true when server context is requested
     * @param server 서버 컨텍스트를 요청하면 true
     * @return initialized SSL context or {@code null} when TLS is disabled
     * @return 초기화된 SSL 컨텍스트, TLS 비활성 시 {@code null}
     * @throws Exception when keystore/truststore loading or initialization fails
     * @throws Exception 키스토어/트러스트스토어 로딩 또는 초기화에 실패한 경우
     */
    public static SSLContext jdkSslContext(TlsConfig config, boolean server) throws Exception {
        if (config == null || !config.enabled()) {
            return null;
        }

        // KeyManager supplies local certificate/private key for server auth or mTLS client auth.
        // KeyManager는 서버 인증 또는 mTLS 클라이언트 인증에 필요한 로컬 인증서/개인키를 제공한다.
        KeyManagerFactory kmf = null;
        if (config.keyStorePath() != null && !config.keyStorePath().isBlank()) {
            KeyStore keyStore = KeyStore.getInstance("PKCS12");
            try (InputStream in = new FileInputStream(config.keyStorePath())) {
                keyStore.load(in, config.keyStorePassword().toCharArray());
            }
            kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(keyStore, config.keyStorePassword().toCharArray());
        }

        // TrustManager verifies peer certificate chains.
        // TrustManager는 상대 피어의 인증서 체인을 검증한다.
        TrustManagerFactory tmf = null;
        if (config.trustStorePath() != null && !config.trustStorePath().isBlank()) {
            KeyStore trustStore = KeyStore.getInstance("PKCS12");
            try (InputStream in = new FileInputStream(config.trustStorePath())) {
                trustStore.load(in, config.trustStorePassword().toCharArray());
            }
            tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(trustStore);
        }

        // Server mode always needs certificate material to present to clients.
        // 서버 모드는 클라이언트에게 제시할 인증서 재료가 항상 필요하다.
        if (server && kmf == null) {
            throw new IllegalArgumentException("Server TLS requires keyStorePath/keyStorePassword");
        }

        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(kmf != null ? kmf.getKeyManagers() : null,
                tmf != null ? tmf.getTrustManagers() : null,
                null);
        return sslContext;
    }

    /**
     * Builds Netty {@link SslContext} for server pipelines.
     * 서버 파이프라인용 Netty {@link SslContext}를 생성한다.
     *
     * @param config tls configuration
     * @param config TLS 설정
     * @return server ssl context or {@code null} when TLS is disabled
     * @return 서버 SSL 컨텍스트, TLS 비활성 시 {@code null}
     * @throws Exception when keystore/truststore loading fails
     * @throws Exception 키스토어/트러스트스토어 로딩 실패 시
     */
    public static SslContext nettyServerContext(TlsConfig config) throws Exception {
        if (config == null || !config.enabled()) {
            return null;
        }
        if (config.keyStorePath() == null || config.keyStorePath().isBlank()) {
            throw new IllegalArgumentException("Netty server TLS requires keyStorePath/keyStorePassword");
        }
        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        try (InputStream in = new FileInputStream(config.keyStorePath())) {
            keyStore.load(in, config.keyStorePassword().toCharArray());
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keyStore, config.keyStorePassword().toCharArray());

        SslContextBuilder builder = SslContextBuilder.forServer(kmf);
        if (config.trustStorePath() != null && !config.trustStorePath().isBlank()) {
            KeyStore trustStore = KeyStore.getInstance("PKCS12");
            try (InputStream in = new FileInputStream(config.trustStorePath())) {
                trustStore.load(in, config.trustStorePassword().toCharArray());
            }
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(trustStore);
            builder.trustManager(tmf);
        }
        if (config.mode() == TlsConfig.TlsMode.MUTUAL) {
            // mTLS server requires client certificate at handshake time.
            // mTLS 서버는 핸드셰이크 시점에 클라이언트 인증서를 요구한다.
            builder.clientAuth(io.netty.handler.ssl.ClientAuth.REQUIRE);
        }
        return builder.build();
    }

    /**
     * Builds Netty {@link SslContext} for client pipelines.
     * 클라이언트 파이프라인용 Netty {@link SslContext}를 생성한다.
     *
     * @param config tls configuration
     * @param config TLS 설정
     * @return client ssl context or {@code null} when TLS is disabled
     * @return 클라이언트 SSL 컨텍스트, TLS 비활성 시 {@code null}
     * @throws Exception when store loading fails or mTLS keystore is missing
     * @throws Exception 스토어 로딩 실패 또는 mTLS 키스토어 누락 시
     */
    public static SslContext nettyClientContext(TlsConfig config) throws Exception {
        if (config == null || !config.enabled()) {
            return null;
        }
        SslContextBuilder builder = SslContextBuilder.forClient();
        if (config.trustStorePath() != null && !config.trustStorePath().isBlank()) {
            KeyStore trustStore = KeyStore.getInstance("PKCS12");
            try (InputStream in = new FileInputStream(config.trustStorePath())) {
                trustStore.load(in, config.trustStorePassword().toCharArray());
            }
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(trustStore);
            builder.trustManager(tmf);
        }
        if (config.mode() == TlsConfig.TlsMode.MUTUAL) {
            // mTLS client must send its own certificate chain/private key.
            // mTLS 클라이언트는 자신의 인증서 체인/개인키를 반드시 전송해야 한다.
            if (config.keyStorePath() == null || config.keyStorePath().isBlank()) {
                throw new IllegalArgumentException("mTLS client requires keyStorePath/keyStorePassword");
            }
            KeyStore keyStore = KeyStore.getInstance("PKCS12");
            try (InputStream in = new FileInputStream(config.keyStorePath())) {
                keyStore.load(in, config.keyStorePassword().toCharArray());
            }
            KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(keyStore, config.keyStorePassword().toCharArray());
            builder.keyManager(kmf);
        }
        return builder.build();
    }
}
