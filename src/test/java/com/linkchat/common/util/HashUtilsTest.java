package com.linkchat.common.util;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class HashUtilsTest {

    @Test
    void sha256IsDeterministicAndHex() {
        String first = HashUtils.sha256Hex("1|client-msg-id");
        String second = HashUtils.sha256Hex("1|client-msg-id");
        assertThat(first).isEqualTo(second).hasSize(64).matches("[0-9a-f]{64}");
    }
}
