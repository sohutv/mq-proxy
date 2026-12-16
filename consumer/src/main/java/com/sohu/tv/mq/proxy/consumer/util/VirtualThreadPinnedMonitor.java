package com.sohu.tv.mq.proxy.consumer.util;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import jdk.jfr.consumer.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 虚拟线程Pinned事件监控
 *
 * @author yongfeigao
 * @date 2026年8月14日
 */
@Component
public class VirtualThreadPinnedMonitor implements AutoCloseable {
    private static Logger log = LoggerFactory.getLogger(VirtualThreadPinnedMonitor.class);
    private static String PINNED_EVENT = "jdk.VirtualThreadPinned";
    // Pinned 事件阈值
    private static Duration PINNED_THRESHOLD = Duration.ofMillis(20);

    private RecordingStream recordingStream;

    private Timer pinnedTimer;

    private AtomicBoolean closed = new AtomicBoolean();

    public VirtualThreadPinnedMonitor(MeterRegistry meterRegistry) {
        init(meterRegistry);
    }

    public void init(MeterRegistry meterRegistry) {
        this.pinnedTimer = Timer.builder("custom.vt.pinned")
                .description("Duration while a virtual thread was pinned")
                .register(meterRegistry);
        this.recordingStream = new RecordingStream();
        recordingStream.setMaxAge(Duration.ofMinutes(10));
        recordingStream.setMaxSize(80L * 1024 * 1024);
        recordingStream.enable(PINNED_EVENT)
                .withThreshold(PINNED_THRESHOLD)
                .withStackTrace();
        recordingStream.onEvent(PINNED_EVENT, this::handlePinned);
        recordingStream.startAsync();
        log.info("VirtualThreadPinnedMonitor started, threshold={}", PINNED_THRESHOLD);
    }

    private void handlePinned(RecordedEvent event) {
        if (pinnedTimer == null) {
            log.warn("VirtualThreadPinnedMonitor not initialized, skipping event");
            return;
        }
        try {
            Duration duration = event.getDuration();
            pinnedTimer.record(duration);
            logPinned(event);
        } catch (Throwable e) {
            log.warn("Failed to process VirtualThreadPinned event", e);
        }
    }

    private void logPinned(RecordedEvent event) {
        Duration duration = event.getDuration();
        String blockingOperation = getStringValue(event, "blockingOperation");
        String pinnedReason = getStringValue(event, "pinnedReason");
        String carrierThread = formatCarrierThread(getRecordedThread(event, "carrierThread"));
        log.warn(
                "VirtualThread pinned, duration={}\n" +
                        "blockingOperation={}\n" +
                        "pinnedReason={}\n" +
                        "carrierThread={}\n" +
                        "{}",
                formatDuration(duration),
                blockingOperation,
                pinnedReason,
                carrierThread,
                formatThreadAndStack(event)
        );
    }

    private String getStringValue(RecordedEvent event, String fieldName) {
        try {
            Object value = event.getValue(fieldName);
            return value == null ? "null" : String.valueOf(value);
        } catch (Throwable e) {
            return "<unavailable: " + e.getMessage() + ">";
        }
    }

    private RecordedThread getRecordedThread(RecordedEvent event, String fieldName) {
        try {
            Object value = event.getValue(fieldName);
            return value instanceof RecordedThread ? (RecordedThread) value : null;
        } catch (Throwable e) {
            return null;
        }
    }

    private String formatCarrierThread(RecordedThread thread) {
        if (thread == null) {
            return "null";
        }
        String name = thread.getJavaName();
        if (name == null || name.isEmpty()) {
            name = "Thread-" + thread.getJavaThreadId();
        }
        return "\"" + name + "\" tid=" + thread.getJavaThreadId();
    }

    private String formatDuration(Duration duration) {
        long millis = duration.toMillis();
        if (millis < 1000) {
            return millis + "ms";
        }
        return String.format("%.3fs", duration.toNanos() / 1_000_000_000.0);
    }

    private String formatThreadAndStack(RecordedEvent event) {
        StringBuilder sb = new StringBuilder(1024);
        try {
            var thread = event.getThread();
            if (thread == null) {
                sb.append("\"unknown\" virtual\n");
            } else {
                String name = thread.getJavaName();
                if (name == null || name.isEmpty()) {
                    name = "VirtualThread-" + thread.getJavaThreadId();
                }
                sb.append("\"")
                        .append(name)
                        .append("\"")
                        .append(" virtual")
                        .append(" tid=")
                        .append(thread.getJavaThreadId())
                        .append("\n");
            }
            RecordedStackTrace stackTrace = event.getStackTrace();
            if (stackTrace == null) {
                sb.append("\tat <no stack trace>\n");
                return sb.toString();
            }
            for (RecordedFrame frame : stackTrace.getFrames()) {
                if (frame == null || frame.getMethod() == null) {
                    continue;
                }
                var method = frame.getMethod();
                String className = method.getType().getName();
                String methodName = method.getName();
                sb.append("\tat ")
                        .append(className)
                        .append(".")
                        .append(methodName);
                int lineNumber = frame.getLineNumber();
                if (lineNumber >= 0) {
                    sb.append("(")
                            .append(getSimpleClassName(className))
                            .append(".java:")
                            .append(lineNumber)
                            .append(")");
                } else {
                    sb.append("(Unknown Source)");
                }
                sb.append("\n");
            }
        } catch (Throwable e) {
            sb.append("\t<failed to format stack trace: ")
                    .append(e.getMessage())
                    .append(">\n");
        }
        return sb.toString();
    }

    private String getSimpleClassName(String className) {
        int index = className.lastIndexOf('.');
        return index >= 0 ? className.substring(index + 1) : className;
    }

    @Override
    @PreDestroy
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            if (recordingStream != null) {
                recordingStream.close();
            }
            log.info("VirtualThreadPinnedMonitor stopped");
        } catch (Throwable e) {
            log.warn("Failed to close VirtualThreadPinnedMonitor", e);
        }
    }
}