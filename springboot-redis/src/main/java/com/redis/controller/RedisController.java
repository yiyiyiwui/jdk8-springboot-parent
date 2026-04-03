package com.redis.controller;

import com.redis.service.RedisService;
import com.springbootcommon.util.Result;
import io.swagger.annotations.Api;
import io.swagger.annotations.ApiOperation;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * Redis 演示 Controller
 */
@Api(tags = "Redis 演示")
@RestController
@RequestMapping("/redis")
@RequiredArgsConstructor
public class RedisController {

    private final RedisService redisService;

    @ApiOperation("String - 设置值")
    @PostMapping("/string/set")
    public Result<String> stringSet(@RequestParam String key, @RequestParam String value,
                                    @RequestParam(defaultValue = "300") long seconds) {
        redisService.set(key, value, seconds, TimeUnit.SECONDS);
        return Result.success("设置成功");
    }

    @ApiOperation("String - 获取值")
    @GetMapping("/string/get")
    public Result<Object> stringGet(@RequestParam String key) {
        return Result.success(redisService.get(key));
    }

    @ApiOperation("String - 计数器")
    @PostMapping("/string/incr")
    public Result<Long> stringIncr(@RequestParam String key, @RequestParam(defaultValue = "1") long delta) {
        return Result.success(redisService.increment(key, delta));
    }

    @ApiOperation("Hash - 演示")
    @PostMapping("/hash/demo")
    public Result<Map<Object, Object>> hashDemo() {
        String key = "user:hash:1001";
        Map<String, Object> userMap = new HashMap<>();
        userMap.put("name", "张三");
        userMap.put("age", 25);
        userMap.put("email", "zhangsan@example.com");
        redisService.hSetAll(key, userMap);
        redisService.expire(key, 300, TimeUnit.SECONDS);
        return Result.success(redisService.hGetAll(key));
    }

    @ApiOperation("List - 消息队列演示")
    @PostMapping("/list/demo")
    public Result<List<Object>> listDemo() {
        String key = "msg:queue";
        redisService.rPush(key, "消息1");
        redisService.rPush(key, "消息2");
        redisService.rPush(key, "消息3");
        return Result.success(redisService.lRange(key, 0, -1));
    }

    @ApiOperation("Set - 演示")
    @PostMapping("/set/demo")
    public Result<Set<Object>> setDemo() {
        String key = "tags:set:1001";
        redisService.sAdd(key, "Java", "Spring", "Redis", "MySQL");
        return Result.success(redisService.sMembers(key));
    }

    @ApiOperation("ZSet - 排行榜演示")
    @PostMapping("/zset/leaderboard")
    public Result<Set<Object>> zsetLeaderboard() {
        String key = "game:leaderboard";
        redisService.zAdd(key, "Alice", 9800);
        redisService.zAdd(key, "Bob", 8500);
        redisService.zAdd(key, "Charlie", 9200);
        redisService.zAdd(key, "David", 7800);
        // 按分数降序返回 top 3
        return Result.success(redisService.zRangeByScore(key, 0, Double.MAX_VALUE));
    }

    @ApiOperation("分布式锁演示")
    @PostMapping("/lock/demo")
    public Result<String> lockDemo() {
        String lockKey = "distributed:lock:order";
        String requestId = UUID.randomUUID().toString();

        Boolean locked = redisService.tryLock(lockKey, requestId, 30);
        if (!Boolean.TRUE.equals(locked)) {
            return Result.error(429, "获取锁失败，请稍后重试");
        }
        try {
            // 模拟业务处理
            Thread.sleep(100);
            return Result.success("业务处理完成，requestId=" + requestId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Result.error("处理被中断");
        } finally {
            redisService.releaseLock(lockKey, requestId);
        }
    }

    @ApiOperation("删除Key")
    @DeleteMapping("/delete")
    public Result<String> delete(@RequestParam String key) {
        redisService.delete(key);
        return Result.success("删除成功");
    }
}