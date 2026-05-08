package navik.domain.recruitment.scheduler;

import java.util.List;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

@SpringBootTest
public class RedisPerformanceTest {

	@Autowired
	private RedisTemplate<String, Object> redisTemplate;

	private DefaultRedisScript<Long> redisScript;

	final String streamKey = "test-stream-key";
	final String groupName = "test-group-name";
	final String retryKey = "retry:test:12345678";
	final String recordId = "1715152800000-0";

	@BeforeEach
	void init() {
		// lua setting
		redisScript = new DefaultRedisScript<>();
		redisScript.setLocation(new ClassPathResource("scripts/clear_recruitment.lua"));
		redisScript.setResultType(Long.class);

		// stream init
		redisTemplate.delete(streamKey);
		redisTemplate.opsForStream().createGroup(streamKey, groupName);
	}

	@AfterEach
	void cleanup() {
		redisTemplate.delete(streamKey);
		redisTemplate.delete(retryKey);
	}

	@Test
	@DisplayName("기존 3RTT vs Lua 수행 시간 비교")
	void compareRedisPerformance() {

		final int iterations = 100;

		// 1. 기존 방식 측정
		long startTime = System.currentTimeMillis();
		for (int i = 0; i < iterations; i++) {
			redisTemplate.opsForStream().acknowledge(streamKey, groupName, recordId);
			redisTemplate.opsForStream().delete(streamKey, recordId);
			redisTemplate.delete(retryKey);
		}
		long endTime = System.currentTimeMillis();
		long beforeTime = endTime - startTime;

		// 2. Lua 측정
		startTime = System.currentTimeMillis();
		for (int i = 0; i < iterations; i++) {
			redisTemplate.execute(
				redisScript,
				List.of(streamKey, retryKey), // KEYS[1], KEYS[2]
				groupName,                    // ARGV[1]
				recordId                      // ARGV[2]
			);
		}
		endTime = System.currentTimeMillis();
		long afterTime = endTime - startTime;

		// 3. 결과 출력
		System.out.println("반복 횟수 : " + iterations);
		System.out.println("기존 평균 수행 시간 : " + beforeTime + " ms");
		System.out.println("Lua 평균 수행 시간 : " + afterTime + " ms");

		Assertions.assertThat(afterTime).isLessThan(beforeTime);
	}
}
