package navik.domain.recruitment.scheduler;

import java.util.List;
import java.util.Map;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.util.ReflectionTestUtils;

import navik.domain.recruitment.entity.DeadRecruitment;
import navik.domain.recruitment.repository.deadRecruitment.DeadRecruitmentRepository;

@SpringBootTest
@ActiveProfiles("prod")
class RecruitmentPendingSchedulerTest {

	@Autowired
	private RecruitmentPendingScheduler recruitmentPendingScheduler;
	@Autowired
	private RedisTemplate<String, Object> redisTemplate;
	@Autowired
	private DeadRecruitmentRepository deadRecruitmentRepository;

	private String streamKey;
	private String consumerGroupName;
	private String consumerName;

	@BeforeEach
	void setUp() {
		streamKey = (String) ReflectionTestUtils.getField(recruitmentPendingScheduler, "streamKey");
		consumerGroupName = (String) ReflectionTestUtils.getField(recruitmentPendingScheduler, "consumerGroupName");
		consumerName = (String) ReflectionTestUtils.getField(recruitmentPendingScheduler, "consumerName");
		ReflectionTestUtils.setField(recruitmentPendingScheduler, "pendingThreshold", 0);

		// 초기화
		redisTemplate.delete(streamKey);
		deadRecruitmentRepository.deleteAll();

		// 테스트용 컨슈머 그룹 생성
		try {
			redisTemplate.opsForStream().createGroup(streamKey, consumerGroupName);
		} catch (Exception e) {}
	}

	@Test
	@DisplayName("에러 정책에 다다른 Dead Letter는 Pending 스케쥴러에 의해 Storage에 저장된다.")
	void deadLetter_retryLimit_exceeded() throws InterruptedException {

		// 채용 공고 발행
		Map<String, Object> content = Map.of(
			"postId", "12345678",
			"title", "테스트 공고 제목"
		);
		MapRecord<String, String, Object> record = StreamRecords.newRecord()
			.ofMap(content)
			.withStreamKey(streamKey);
		redisTemplate.opsForStream().add(record);
		
		// Pending으로 상태 전환
		List<MapRecord<String, Object, Object>> records = redisTemplate.opsForStream().read(
			Consumer.from(consumerGroupName, consumerName),
			StreamReadOptions.empty().count(1), // 최대 1개
			StreamOffset.create(streamKey, ReadOffset.lastConsumed()) // 안 읽은거부터
		);

		// 에러 카운트가 정책에 다다른 상황 설정 (3회)
		RecordId recordId = records.getFirst().getId();
		String retryKey = RecruitmentPendingScheduler.RETRY_COUNT_KEY + recordId.getValue();
		redisTemplate.opsForValue().set(retryKey, "3");

		// 스케쥴링 처리 대기
		System.out.println("스케줄링 처리 13초 대기...");
		Thread.sleep(13000);

		// DB 저장 검증
		List<DeadRecruitment> deadList = deadRecruitmentRepository.findAll();
		Assertions.assertThat(deadList).hasSize(1);
		Assertions.assertThat(deadList.getFirst().getPostId()).isEqualTo("12345678");
		Assertions.assertThat(deadList.getFirst().getOriginalPayload()).contains("테스트 공고 제목");

		// Redis 메모리 정리 검증
		Assertions.assertThat(redisTemplate.hasKey(retryKey)).isFalse(); // 에러 카운트 키 삭제
		Assertions.assertThat(redisTemplate.opsForStream().pending(streamKey, consumerGroupName).getTotalPendingMessages()).isEqualTo(0); // Pending 메시지 0
		Assertions.assertThat(redisTemplate.opsForStream().range(streamKey, Range.unbounded())).isEmpty(); // 메모리 상에서 완전히 xdel
	}
}