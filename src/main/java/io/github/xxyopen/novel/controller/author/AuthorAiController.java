package io.github.xxyopen.novel.controller.author;

import io.github.xxyopen.novel.core.auth.UserHolder;
import io.github.xxyopen.novel.core.limit.AiRateLimitService;
import io.github.xxyopen.novel.core.common.constant.ErrorCodeEnum;
import io.github.xxyopen.novel.core.common.exception.BusinessException;
import io.github.xxyopen.novel.core.constant.ApiRouterConsts;
import io.github.xxyopen.novel.core.constant.SystemConfigConsts;
import io.github.xxyopen.novel.dto.req.AiGenerateReqDto;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

@Tag(name = "AiController", description = "作家后台-AI模块")
@SecurityRequirement(name = SystemConfigConsts.HTTP_AUTH_HEADER_NAME)
@RestController
@RequestMapping(ApiRouterConsts.API_AUTHOR_AI_URL_PREFIX)
@RequiredArgsConstructor
@Slf4j
public class AuthorAiController {

    // AI 限流服务（Lua 脚本原子执行）
    private final AiRateLimitService aiRateLimitService;
    private final ChatClient chatClient;


    /**
     * 统一 AI 流式生成：限流后调用模型，逐段包装为 SSE 事件
     */

    private Flux<ServerSentEvent<String>> generate(String prompt) {
        Long userId = UserHolder.getUserId();

        // 先执行 Redis 限流
        aiRateLimitService.checkAndAcquire(userId);

        return Flux.defer(() -> {
                    // 每次订阅独立计时
                    long startNanos = System.nanoTime();
                    AtomicBoolean firstChunk = new AtomicBoolean(false);

                    log.info("AI生成开始，userId：{}", userId);

                    return chatClient.prompt()
                            .user(prompt)
                            .stream()
                            .content()
                            // 记录模型首个文本片段到达时间
                            .doOnNext(chunk -> {
                                if (firstChunk.compareAndSet(false, true)) {
                                    long ttft = (System.nanoTime() - startNanos)
                                            / 1_000_000;

                                    log.info("AI后端TTFT：{} ms，userId：{}",
                                            ttft, userId);
                                }
                            })
                            // 记录本次模型流的总耗时
                            .doFinally(signalType -> {
                                long totalTime = (System.nanoTime() - startNanos)
                                        / 1_000_000;

                                log.info("AI后端生成结束，总耗时：{} ms，userId：{}，结束类型：{}",
                                        totalTime, userId, signalType);
                            });
                })
                // 首字节超时30秒；后续片段空闲超时60秒
                .timeout(
                        Mono.delay(Duration.ofSeconds(30)),
                        chunk -> Mono.delay(Duration.ofSeconds(60))
                )
                .doOnError(ex -> {
                    if (ex instanceof WebClientResponseException webEx) {
                        log.error("AI接口调用失败，HTTP状态码：{}，错误信息：{}",
                                webEx.getStatusCode(),
                                webEx.getResponseBodyAsString(),
                                webEx);
                    } else {
                        log.error("AI流式生成发生异常，userId：{}", userId, ex);
                    }
                })
                .doOnCancel(() ->
                        log.info("AI生成被客户端取消，userId：{}", userId))
                .map(chunk ->
                        ServerSentEvent.<String>builder()
                                .data(chunk)
                                .build())
                .onErrorResume(ex -> Flux.just(
                        ServerSentEvent.<String>builder("AI生成失败，请稍后重试")
                                .event("error")
                                .build()
                ));
    }

    @Operation(summary = "AI扩写接口")
    @PostMapping(value = "/expand", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> expandText(@RequestBody AiGenerateReqDto dto) {
        if (dto.getText() == null || dto.getText().isBlank()
                || dto.getRatio() == null || dto.getRatio() < 110 || dto.getRatio() > 200) {
            throw new BusinessException(ErrorCodeEnum.USER_REQUEST_PARAM_ERROR);
        }
        String prompt = "请将以下文本扩写为原长度的" + dto.getRatio() / 100.0 + "倍：" + dto.getText();
        return generate(prompt);
    }

    @Operation(summary = "AI缩写接口")
    @PostMapping(value = "/condense", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> condenseText(@RequestBody AiGenerateReqDto dto) {
        if (dto.getText() == null || dto.getText().isBlank()
                || dto.getRatio() == null || dto.getRatio() < 1 || dto.getRatio() > 99) {
            throw new BusinessException(ErrorCodeEnum.USER_REQUEST_PARAM_ERROR);
        }
        String prompt = "请将以下文本缩写为原长度的" + dto.getRatio() / 100.0 + "倍：" + dto.getText();
        return generate(prompt);
    }

    @Operation(summary = "AI续写接口")
    @PostMapping(value = "/continue", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> continueText(@RequestBody AiGenerateReqDto dto) {
        if (dto.getText() == null || dto.getText().isBlank()
                || dto.getLength() == null || dto.getLength() < 50 || dto.getLength() > 1000) {
            throw new BusinessException(ErrorCodeEnum.USER_REQUEST_PARAM_ERROR);
        }
        String prompt = "请续写以下文本，续写长度约为" + dto.getLength() + "字：" + dto.getText();
        return generate(prompt);
    }

    @Operation(summary = "AI润色接口")
    @PostMapping(value = "/polish", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> polishText(@RequestBody AiGenerateReqDto dto) {
        if (dto.getText() == null || dto.getText().isBlank()) {
            throw new BusinessException(ErrorCodeEnum.USER_REQUEST_PARAM_ERROR);
        }
        String prompt = "请润色优化以下文本，保持原意：" + dto.getText();
        return generate(prompt);
    }

}
