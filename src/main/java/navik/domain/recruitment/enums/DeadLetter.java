package navik.domain.recruitment.enums;

import lombok.Getter;
import lombok.RequiredArgsConstructor;

@Getter
@RequiredArgsConstructor
public enum DeadLetter {

	RETRY_LIMIT("RETRY_LIMIT", "최대 재시도 횟수를 초과하여 Dead Letter Storage로 이동되었습니다.");

	private final String exception;
	private final String errorMessage;
}
