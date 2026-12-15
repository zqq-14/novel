
package io.github.xxyopen.novel.core.config;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.boot.web.reactive.function.client.WebClientCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.http.codec.json.Jackson2JsonDecoder;
import org.springframework.http.codec.json.Jackson2JsonEncoder;
import org.springframework.web.client.RestClient;

/**
 * AI相关配置
 */
@Configuration
@Slf4j
public class AiConfig {

    /**
     * 配置同步AI请求使用的RestClient
     */
    @Bean
    public RestClient.Builder restClientBuilder() {

        SimpleClientHttpRequestFactory factory =
                new SimpleClientHttpRequestFactory();

        factory.setConnectTimeout(5000);
        factory.setReadTimeout(60000);

        return RestClient.builder()
                .requestFactory(factory);
    }

    /**
     * 修复AI流式请求的数字序列化问题
     *
     * 全局Jackson配置开启了
     * WRITE_NUMBERS_AS_STRINGS
     *
     * 这里复制ObjectMapper，单独关闭该配置，
     * 避免AI请求中的数字参数被序列化为字符串。
     */
    @Bean
    public WebClientCustomizer aiWebClientCustomizer(
            ObjectMapper objectMapper) {

        // 复制项目原有ObjectMapper
        ObjectMapper aiObjectMapper = objectMapper.copy();

        // 只对AI请求关闭数字转字符串
        aiObjectMapper.getFactory().configure(
                JsonGenerator.Feature.WRITE_NUMBERS_AS_STRINGS,
                false
        );

        return builder -> builder.codecs(configurer -> {

            // 配置JSON请求编码器
            configurer.defaultCodecs()
                    .jackson2JsonEncoder(
                            new Jackson2JsonEncoder(
                                    aiObjectMapper,
                                    MediaType.APPLICATION_JSON
                            )
                    );

            // 配置JSON响应解码器
            configurer.defaultCodecs()
                    .jackson2JsonDecoder(
                            new Jackson2JsonDecoder(
                                    aiObjectMapper,
                                    MediaType.APPLICATION_JSON
                            )
                    );

        });
    }

    /**
     * 创建ChatClient
     */
    @Bean
    public ChatClient chatClient(
            ChatClient.Builder chatClientBuilder) {

        return chatClientBuilder.build();
    }
}
