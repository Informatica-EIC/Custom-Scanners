package com.informatica.edc.custom;

import java.util.Locale;
import java.util.Random;

/**
 * decisions for the athena calls that fail for a reason that can be recovered from:
 * <ul>
 * <li>throttling ("Rate exceeded", TooManyRequestsException ..): wait and try again, waiting longer each time</li>
 * <li>expired credentials ("The security token included in the request is expired"): reconnect (the credentials are read again,
 * so credentials that were refreshed in the meantime are used) - if they are still expired the scan must stop: every other call
 * fails too, and carrying on would write tables without columns</li>
 * </ul>
 */
final class AthenaRetry {

    private AthenaRetry() {
    }

    /** the messages of an exception and all its causes (and suppressed exceptions), lower case */
    static String allMessages(Throwable t) {
        StringBuilder sb = new StringBuilder();
        int depth = 0;
        while (t != null && depth++ < 10) {
            if (t.getMessage() != null) {
                sb.append(t.getMessage().toLowerCase(Locale.ROOT)).append('\n');
            }
            for (Throwable s : t.getSuppressed()) {
                if (s.getMessage() != null) {
                    sb.append(s.getMessage().toLowerCase(Locale.ROOT)).append('\n');
                }
            }
            t = t.getCause();
        }
        return sb.toString();
    }

    static boolean isThrottled(Throwable t) {
        String m = allMessages(t);
        return m.contains("rate exceeded") || m.contains("toomanyrequests") || m.contains("too many requests")
                || m.contains("throttl") || m.contains("limit exceeded");
    }

    static boolean isExpiredCredentials(Throwable t) {
        String m = allMessages(t);
        return m.contains("security token included in the request is expired") || m.contains("expiredtoken")
                || m.contains("token has expired") || m.contains("credentials have expired");
    }

    /**
     * milliseconds to wait before retry number <code>attempt</code> (1, 2, 3 ..): 1s, 2s, 4s ... up to 30s, plus up to 25% random
     * so that parallel scans do not retry at the same moment
     */
    static long backoffMillis(int attempt, Random random) {
        long base = Math.min(30000L, 1000L << Math.min(Math.max(attempt - 1, 0), 5));
        return base + (long) (random.nextDouble() * base * 0.25);
    }
}
