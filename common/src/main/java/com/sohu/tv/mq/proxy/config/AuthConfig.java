package com.sohu.tv.mq.proxy.config;

import com.sohu.tv.mq.proxy.util.CipherHelper;
import com.sohu.tv.mq.proxy.web.interceptor.AuthInterceptor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.UnsupportedEncodingException;

@Configuration
public class AuthConfig {
    @Value("${cipher.key}")
    private String cipherKey;

    @Bean
    public CipherHelper cipherHelper() throws UnsupportedEncodingException {
        return new CipherHelper(cipherKey);
    }

    @Bean
    public AuthInterceptor authInterceptor() {
        return new AuthInterceptor();
    }
}
