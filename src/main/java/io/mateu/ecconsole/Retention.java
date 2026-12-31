package io.mateu.ecconsole;

import java.time.Duration;
import java.time.LocalDateTime;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Takes the processes that ended long ago out of the list, if {@code console.keep-ended-for} says how long. Their installation keeps them. */
@Component
class Retention {
    private static final Logger log = LoggerFactory.getLogger(Retention.class);
    private static final int BATCH = 5000;
    private final ProcessStore store;
    private final Duration keep;

    Retention(ProcessStore store, @Value("${console.keep-ended-for:#{null}}") Duration keep) {
        if (keep != null && keep.compareTo(Duration.ofDays(1)) < 0) throw new IllegalArgumentException("console.keep-ended-for must be a day at least, 90d for instance");
        this.store = store;
        this.keep = keep;
    }

    @Scheduled(initialDelayString = "${console.clean-every:1h}", fixedDelayString = "${console.clean-every:1h}")
    void clean() {
        if (keep == null) return;
        var before = LocalDateTime.now().minus(keep);
        int all = 0, some;
        do { some = store.forgetEnded(before, BATCH); all += some; } while (some == BATCH);
        if (all > 0) log.info("{} processes that ended before {} are no longer listed", all, before);
    }
}
