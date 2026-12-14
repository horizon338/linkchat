package com.linkchat.common.util;

import java.time.LocalDateTime;
import java.time.ZoneOffset;

public final class TimeUtils {

    private TimeUtils() {
    }

    public static long epochMillis(LocalDateTime time) {
        return time == null ? 0L : time.toInstant(ZoneOffset.UTC).toEpochMilli();
    }
}
