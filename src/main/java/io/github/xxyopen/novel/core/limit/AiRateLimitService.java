
package io.github.xxyopen.novel.core.limit;

import io.github.xxyopen.novel.core.common.constant.ErrorCodeEnum;
import io.github.xxyopen.novel.core.common.exception.BusinessException;
import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

/**
 * AI接口每日调用限流服务
 */
@Service
@RequiredArgsConstructor
public class AiRateLimitService {

    private final StringRedisTemplate redisTemplate;


    private static final long DAILY_LIMIT = 20L;

    private static final ZoneId ZONE_ID =
            ZoneId.of("Asia/Shanghai");

    /**
     * Redis Lua脚本
     *
     * 检查次数、增加次数、设置过期时间
     */
    private static final DefaultRedisScript<Long> RATE_LIMIT_SCRIPT;

    static {
        RATE_LIMIT_SCRIPT = new DefaultRedisScript<>();

        RATE_LIMIT_SCRIPT.setScriptText("""
            local current = tonumber(redis.call('GET', KEYS[1]) or '0')
            local limit = tonumber(ARGV[1])

            if current >= limit then
                return 0
            end

            local count = redis.call('INCR', KEYS[1])

            if count == 1 or redis.call('TTL', KEYS[1]) < 0 then
                redis.call('EXPIRE', KEYS[1], ARGV[2])
            end

            return count
            """);

        RATE_LIMIT_SCRIPT.setResultType(Long.class);
    }

    /**
     * 检查并占用一次AI调用额度
     */
    public void checkAndAcquire(Long userId) {

        // 1. 检查登录用户
        if (userId == null) {
            throw new BusinessException(
                    ErrorCodeEnum.USER_LOGIN_EXPIRED
            );
        }

        // 2. 计算当前日期和下一次零点
        ZonedDateTime now =
                ZonedDateTime.now(ZONE_ID);

        LocalDate today = now.toLocalDate();

        ZonedDateTime nextDay =
                today.plusDays(1).atStartOfDay(ZONE_ID);

        // 3. 计算Key过期秒数
        long expireSeconds =
                Math.max(
                        1,
                        Duration.between(now, nextDay).getSeconds()
                );

        // 4. 构造Redis Key
        String key = "novel:ai:daily:"
                + userId + ":"
                + today.format(
                DateTimeFormatter.BASIC_ISO_DATE
        );

        // 5. 执行Lua脚本
        Long result = redisTemplate.execute(
                RATE_LIMIT_SCRIPT,
                List.of(key),
                String.valueOf(DAILY_LIMIT),
                String.valueOf(expireSeconds)
        );

        // 6. 判断执行结果
        if (result == null) {
            throw new IllegalStateException(
                    "Redis限流执行失败"
            );
        }

        if (result == 0) {
            throw new BusinessException(
                    ErrorCodeEnum.USER_REQ_MANY
            );
        }
    }
}

