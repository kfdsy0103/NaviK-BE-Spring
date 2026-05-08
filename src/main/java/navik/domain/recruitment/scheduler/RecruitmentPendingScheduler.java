package navik.domain.recruitment.scheduler;

import java.net.InetAddress;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ObjectRecord;
import org.springframework.data.redis.connection.stream.PendingMessage;
import org.springframework.data.redis.connection.stream.PendingMessages;
import org.springframework.data.redis.connection.stream.PendingMessagesSummary;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import navik.domain.recruitment.entity.DeadRecruitment;
import navik.domain.recruitment.enums.DeadLetter;
import navik.domain.recruitment.listener.RecruitmentConsumer;
import navik.domain.recruitment.repository.deadRecruitment.DeadRecruitmentRepository;

@Slf4j
@Component
@RequiredArgsConstructor
@Profile("prod")
public class RecruitmentPendingScheduler implements InitializingBean {

	public static final int MAX_DELIVERY_COUNT = 3;
	public static final int MAX_RETRY_COUNT = 3;
	public static final String RETRY_COUNT_KEY = "recruitment:try:";

	private final RedisTemplate<String, Object> redisTemplate;
	private final ObjectMapper objectMapper;
	private final RecruitmentConsumer recruitmentConsumer;
	private final DeadRecruitmentRepository deadRecruitmentRepository;
	private DefaultRedisScript<Long> redisScript;

	@Value("${spring.data.redis.stream.recruitment.key}")
	private String streamKey;
	@Value("${spring.data.redis.stream.recruitment.consumer-group-name}")
	private String consumerGroupName;
	private String consumerName;
	@Value("${spring.data.redis.stream.recruitment.pending-threshold}")
	private int pendingThreshold;

	@Override
	public void afterPropertiesSet() throws Exception {
		// docker container id
		this.consumerName = InetAddress.getLocalHost().getHostName();

		// Cleanup lua
		this.redisScript = new DefaultRedisScript<>();
		this.redisScript.setLocation(new ClassPathResource("scripts/clear_recruitment.lua"));
		this.redisScript.setResultType(Long.class);
	}

	/**
	 * 지정된 주기로 Pending 메시지를 재처리 시도합니다.
	 */
	@Scheduled(fixedRate = 10000)
	public void retryPendingMessage() {

		// 1. 그룹 내 pending 메시지 요약본 조회
		PendingMessagesSummary pendingSummary = redisTemplate.opsForStream().pending(
			streamKey,
			consumerGroupName
		);

		// 2. 로그 출력
		if (pendingSummary == null || pendingSummary.getTotalPendingMessages() == 0) {
			return;
		}
		log.info("[RecruitmentPendingScheduler] 미처리된 채용 공고가 총 {}건 존재합니다.", pendingSummary.getTotalPendingMessages());

		// 3. 재시도
		PendingMessages pendingMessages = redisTemplate.opsForStream().pending(
			streamKey,
			consumerGroupName,    // 현재 그룹 내 Pending
			Range.unbounded(),    // - + 전체 구간
			10L                   // 최대 10건
		);

		for (PendingMessage pendingMessage : pendingMessages) {
			String recordId = pendingMessage.getId().getValue();

			// 처리 시간 상한을 대략 30초로 잡고, 동시에 적재하려는 경우 처리
			if (pendingMessage.getElapsedTimeSinceLastDelivery().toSeconds() < pendingThreshold) {
				continue;
			}

			// 처리 시도
			try {
				// consumer delivery 카운트 및 자체 에러 카운트 검사 (만약 에러 정책까지 도달했다면 Dead Letter Storage)
				if (!canProcess(pendingMessage, recordId)) {

					try {
						List<MapRecord<String, Object, Object>> records = redisTemplate.opsForStream()
							.range(streamKey, Range.closed(recordId, recordId));

						if (records != null && !records.isEmpty()) {
							MapRecord<String, Object, Object> targetRecord = records.getFirst();

							ObjectRecord<String, String> objectRecord = convertRecord(targetRecord);
							String payloadJson = objectRecord.getValue();
							Map<Object, Object> rawMap = targetRecord.getValue();

							// DeadRecruitment Entity 생성
							DeadRecruitment deadRecruitment = DeadRecruitment.builder()
								.postId(String.valueOf(rawMap.get("postId")))
								.title(String.valueOf(rawMap.get("title")))
								.companyName(String.valueOf(rawMap.get("companyName")))
								.exception(DeadLetter.RETRY_LIMIT.getException())
								.errorMessage(DeadLetter.RETRY_LIMIT.getErrorMessage())
								.originalPayload(payloadJson)
								.isResolved(false)
								.build();
							// DB 저장
							deadRecruitmentRepository.save(deadRecruitment);
						}
					} catch (Exception e) {
						log.error("[DeadLetter] 변환 및 저장 중 오류 발생: {}", e.getMessage());
					} finally {
						// Dead 관련 데이터 삭제
						// redisTemplate.opsForStream().acknowledge(streamKey, consumerGroupName, recordId);
						// redisTemplate.opsForStream().delete(streamKey, recordId);
						// redisTemplate.delete(RETRY_COUNT_KEY + recordId);
						cleanupRedisData(recordId);
					}
					continue;
				}

				// 현재 컨슈머가 소유 및 처리
				List<MapRecord<String, Object, Object>> records = redisTemplate.opsForStream().claim(
					streamKey,
					consumerGroupName,
					consumerName,
					Duration.ofSeconds(30),
					pendingMessage.getId()
				);

				if (records.isEmpty()) {
					continue;
				}

				log.info("[RecruitmentPendingScheduler] 미처리된 채용 공고 적재를 재시도합니다.");

				// onMessage + ACK 시도
				recruitmentConsumer.onMessage(convertRecord(records.getFirst()));
				log.info("[RecruitmentPendingScheduler] 재시도 처리에 성공하였습니다.");
			} catch (Exception e) {
				log.error("[RecruitmentPendingScheduler] 재시도 처리 중 에러 발생: {}", e.getMessage(), e);
				redisTemplate.opsForValue().increment(RETRY_COUNT_KEY + recordId);
				log.info("[RecruitmentPendingScheduler] 재시도 처리 중 에러 발생 ErrorCount++");
			}
		}
	}

	public void cleanupRedisData(String recordId) {
		try {
			redisTemplate.execute(
				redisScript,
				List.of(streamKey, RETRY_COUNT_KEY + recordId), // KEYS[1], KEYS[2]
				consumerGroupName,                              // ARGV[1]
				recordId                                        // ARGV[2]
			);
			log.info("[DeadLetter] Redis 정리 완료 : recordId={}", recordId);
		} catch (Exception e) {
			log.error("[DeadLetter] Redis 정리 중 오류 발생 : {}", e.getMessage());
		}
	}

	/**
	 * Pending 메시지의 재처리 가능 여부를 판단하는 메서드입니다.
	 */
	private boolean canProcess(PendingMessage pendingMessage, String recordId) {
		String value = (String)redisTemplate.opsForValue().get(RETRY_COUNT_KEY + recordId);
		int errorCount = value == null ? 0 : Integer.parseInt(value);
		if (errorCount >= MAX_RETRY_COUNT) {
			log.info("[RecruitmentPendingScheduler] 재처리 최대 시도 횟수가 초과되었습니다.");
			return false;
		}
		if (pendingMessage.getTotalDeliveryCount() >= MAX_DELIVERY_COUNT) {
			log.info("[RecruitmentPendingScheduler] 컨슈머 최대 전달 횟수가 초과되었습니다.");
			return false;
		}
		return true;
	}

	private ObjectRecord<String, String> convertRecord(MapRecord<String, Object, Object> record) {
		try {
			String json = objectMapper.writeValueAsString(record.getValue());
			return StreamRecords.newRecord()
				.ofObject(json)
				.withStreamKey(streamKey)
				.withId(record.getId());
		} catch (Exception e) {
			throw new IllegalStateException("Redis Stream record JSON 변환 실패", e);
		}
	}
}
