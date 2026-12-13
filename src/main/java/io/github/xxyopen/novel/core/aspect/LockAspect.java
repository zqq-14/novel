package io.github.xxyopen.novel.core.aspect;

import io.github.xxyopen.novel.core.annotation.Key;
import io.github.xxyopen.novel.core.annotation.Lock;
import io.github.xxyopen.novel.core.common.exception.BusinessException;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.expression.Expression;
import org.springframework.expression.ExpressionParser;
import org.springframework.expression.common.TemplateParserContext;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.util.concurrent.TimeUnit;

/**
 * 分布式锁 切面
 *
 * @author xiongxiaoyang
 * @date 2022/6/20
 */
@Aspect
@Component
@RequiredArgsConstructor

public class LockAspect {
   private static final String KEY_PREFIX = "Lock";
    private static final String KEY_SEPARATOR = "::";
    private final RedissonClient redissonClient;

    // 拦截使用了@Lock注解的方法
    @Around(value = "@annotation(io.github.xxyopen.novel.core.annotation.Lock)")
    @SneakyThrows
    public Object doAround(ProceedingJoinPoint joinPoint) {
        //获取标签，映射方法，得到Lock配置
        MethodSignature signature = (MethodSignature)joinPoint.getSignature();
        Method method = signature.getMethod();
        Lock lock = method.getAnnotation(Lock.class);
        //拼key
        String lockKey = KEY_PREFIX + buildLockKey(lock.prefix(), method, joinPoint.getArgs());
        //获取锁
        RLock rLock = redissonClient.getLock(lockKey);
        //判断是否等待，等待几秒
        if (lock.isWait() ? rLock.tryLock(lock.waitTime(), TimeUnit.SECONDS) : rLock.tryLock()) {
            try {
                //执行原方法
                return joinPoint.proceed();
            } finally {
                rLock.unlock();
            }
        }
        throw new BusinessException(lock.failCode());
    }

    //拼接key
    private String buildLockKey(String prefix, Method method, Object[] args) {
        StringBuilder builder = new StringBuilder();
        //判断前缀是否为空
        if (StringUtils.hasText(prefix)) {
            builder.append(KEY_SEPARATOR).append(prefix);
        }
        //遍历所有参数，得到expr
        Parameter[] parameters = method.getParameters();//可判断参数是否带@Key
        for(int i = 0; i < args.length; i++){
            builder.append(KEY_SEPARATOR);
            if (parameters[i].isAnnotationPresent(Key.class)) {
                Key key = parameters[i].getAnnotation(Key.class);
                builder.append(parseKeyExpr(key.expr(), args[i]));//getValue是需要arg
            }
        }
        return builder.toString();
    }

    private String parseKeyExpr(String expr, Object arg) {
        if(!StringUtils.hasText(expr)){
            return arg.toString();
        }
        //解析expr
        ExpressionParser parser = new SpelExpressionParser();
        Expression expression = parser.parseExpression(expr, new TemplateParserContext());//告诉 SpEL 解析器：表达式用 `#{...}` 模板包裹，按模板语法解析
        return expression.getValue(arg, String.class);
    }

}

