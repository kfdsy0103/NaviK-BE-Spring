package navik.domain.recruitment.repository.deadRecruitment;

import org.springframework.data.jpa.repository.JpaRepository;

import navik.domain.recruitment.entity.DeadRecruitment;

public interface DeadRecruitmentRepository extends JpaRepository<DeadRecruitment, Long> {
}
