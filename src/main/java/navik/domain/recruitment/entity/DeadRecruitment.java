package navik.domain.recruitment.entity;

import java.time.LocalDateTime;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Lob;
import jakarta.persistence.Table;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import navik.domain.recruitment.enums.CompanySize;
import navik.domain.recruitment.enums.IndustryType;
import navik.global.entity.BaseEntity;

@Entity
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@AllArgsConstructor(access = AccessLevel.PRIVATE)
@Builder
@Table(name = "dead_recruitments")
public class DeadRecruitment extends BaseEntity {

	@Id
	@GeneratedValue(strategy = GenerationType.IDENTITY)
	private Long id;

	@Column(name = "post_id")
	private String postId;

	@Column(name = "title")
	private String title;

	@Column(name = "link")
	private String link;

	@Column(name = "company_name")
	private String companyName;

	@Column(name = "company_logo")
	private String companyLogo;

	@Column(name = "summary")
	private String summary;

	@Column(name = "company_size")
	@Enumerated(EnumType.STRING)
	private CompanySize companySize;

	@Column(name = "industry_type")
	@Enumerated(EnumType.STRING)
	private IndustryType industryType;

	@Column(name = "start_date")
	private LocalDateTime startDate;

	@Column(name = "end_date")
	private LocalDateTime endDate;

	// Dead 원인 파악을 위한 필드
	@Column(name = "exception")
	private String exception;

	@Lob
	@Column(name = "error_message", columnDefinition = "TEXT")
	private String errorMessage;

	@Lob
	@Column(name = "original_payload", columnDefinition = "TEXT")
	private String originalPayload;

	@Builder.Default
	@Column(name = "is_resolved", nullable = false)
	private boolean isResolved = false;

	public void resolve() {
		this.isResolved = true;
	}
}
