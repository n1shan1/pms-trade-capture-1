package com.pms.pms_trade_capture.repository;

import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import com.pms.pms_trade_capture.domain.RawMessageArchive;

/**
 * Repository for persisting raw, unparseable messages to ensure NO MESSAGE DROP.
 *
 * This is a critical component of the NO MESSAGE DROP policy.
 * Every message that cannot be parsed into a valid trade MUST be stored here
 * before offset commit.
 */
@Repository
public interface RawMessageArchiveRepository extends JpaRepository<RawMessageArchive, UUID> {
}
