package com.pms.pms_trade_capture.domain;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.UUID;

import org.hibernate.annotations.UuidGenerator;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Data;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "dlq_entry")
@Data
@NoArgsConstructor
public class DlqEntry {
    @Id
    @UuidGenerator
    private UUID id;

    @Column(name = "failed_at", nullable = false)
    private Instant failedAt;

    @Column(name = "raw_message", nullable = false, columnDefinition = "bytea")
    private byte[] rawMessage;

    @Column(name = "raw_message_hash", nullable = false, unique = true)
    private String rawMessageHash;

    @Column(name = "error_detail")
    private String errorDetail;

    public DlqEntry(byte[] rawMessage, String errorDetail) {
        this.failedAt = Instant.now();
        this.rawMessage = rawMessage;
        this.rawMessageHash = computeSha256Hash(rawMessage);
        this.errorDetail = errorDetail;
    }

    private static String computeSha256Hash(byte[] message) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hashBytes = digest.digest(message);
            return HexFormat.of().formatHex(hashBytes);
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException("SHA-256 algorithm not available", e);
        }
    }

}
