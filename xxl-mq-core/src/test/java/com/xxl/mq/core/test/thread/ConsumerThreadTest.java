package com.xxl.mq.core.test.thread;

import com.xxl.mq.core.XxlMqHelper;
import com.xxl.mq.core.bootstrap.XxlMqBootstrap;
import com.xxl.mq.core.consumer.IConsumer;
import com.xxl.mq.core.openapi.model.MessageData;
import com.xxl.mq.core.thread.ConsumerThread;
import com.xxl.mq.core.thread.MessageThread;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * ConsumerThread unit test
 *
 * @author FourVisions
 */
public class ConsumerThreadTest {

    private ConsumerThread consumerThread;

    @AfterEach
    public void tearDown() {
        if (consumerThread != null) {
            consumerThread.stop();
            consumerThread = null;
        }
    }

    /**
     * capture consumeCallback instead of sending it to broker
     */
    private static class FakeMessageThread extends MessageThread {
        private final BlockingQueue<MessageData> callbacks = new LinkedBlockingQueue<>();

        FakeMessageThread(XxlMqBootstrap xxlMqBootstrap) {
            super(xxlMqBootstrap);
        }

        @Override
        public boolean consumeCallback(MessageData messageData) {
            callbacks.add(messageData);
            return true;
        }

        MessageData pollCallback() throws InterruptedException {
            return pollCallback(5, TimeUnit.SECONDS);
        }

        MessageData pollCallback(long timeout, TimeUnit unit) throws InterruptedException {
            return callbacks.poll(timeout, unit);
        }
    }

    /**
     * test double bootstrap, no network / no thread start
     */
    private static class TestBootstrap extends XxlMqBootstrap {
        private final FakeMessageThread fakeMessageThread;

        TestBootstrap() {
            this.fakeMessageThread = new FakeMessageThread(this);
        }

        @Override
        public MessageThread getMessageThread() {
            return fakeMessageThread;
        }

        @Override
        public String getInstanceUuid() {
            return "test-instance";
        }
    }

    private MessageData pullMessage(long id, int executionTimeout) {
        return new MessageData(id, "topic_test", "data-" + id, System.currentTimeMillis(), executionTimeout);
    }

    /**
     * run one message and wait for its callback
     */
    private MessageData runOnce(long id, int executionTimeout, IConsumer consumer) throws Exception {
        TestBootstrap bootstrap = new TestBootstrap();
        consumerThread = new ConsumerThread(bootstrap, consumer);
        consumerThread.accept(pullMessage(id, executionTimeout));
        MessageData callback = bootstrap.fakeMessageThread.pollCallback();
        Assertions.assertNotNull(callback, "consumeCallback not invoked within 5s");
        return callback;
    }

    /**
     * executionTimeout > 0 and consumer calls consumeFail: status should be 3, log should contain the reason
     */
    @Test
    public void timeoutMode_consumeFail_shouldReportFail() throws Exception {
        TestBootstrap bootstrap = new TestBootstrap();
        consumerThread = new ConsumerThread(bootstrap, new IConsumer() {
            @Override
            public void consume() {
                XxlMqHelper.consumeFail("biz fail");
            }
        });

        consumerThread.accept(pullMessage(1L, 1));

        MessageData callback = bootstrap.fakeMessageThread.pollCallback();
        Assertions.assertNotNull(callback, "consumeCallback not invoked within 5s");
        Assertions.assertEquals(3, callback.getStatus());
        Assertions.assertNotNull(callback.getConsumeLog());
        Assertions.assertTrue(callback.getConsumeLog().contains("biz fail"),
                "consumeLog should contain 'biz fail', actual: " + callback.getConsumeLog());
    }

    /**
     * executionTimeout > 0 and consumer does not set result: default is success (status 2)
     */
    @Test
    public void timeoutMode_defaultSuccess_shouldReportSuccess() throws Exception {
        TestBootstrap bootstrap = new TestBootstrap();
        consumerThread = new ConsumerThread(bootstrap, new IConsumer() {
            @Override
            public void consume() {
                // do nothing, default result is success
            }
        });

        consumerThread.accept(pullMessage(2L, 1));

        MessageData callback = bootstrap.fakeMessageThread.pollCallback();
        Assertions.assertNotNull(callback, "consumeCallback not invoked within 5s");
        Assertions.assertEquals(2, callback.getStatus());
    }

    /**
     * executionTimeout > 0 and consumer calls consumeSuccess with log: status should be 2, log should be kept
     */
    @Test
    public void timeoutMode_consumeSuccessWithLog_shouldKeepLog() throws Exception {
        MessageData callback = runOnce(3L, 1, new IConsumer() {
            @Override
            public void consume() {
                XxlMqHelper.consumeSuccess("ok log");
            }
        });

        Assertions.assertEquals(2, callback.getStatus());
        Assertions.assertNotNull(callback.getConsumeLog());
        Assertions.assertTrue(callback.getConsumeLog().contains("ok log"),
                "consumeLog should contain 'ok log', actual: " + callback.getConsumeLog());
    }

    /**
     * executionTimeout > 0 and consumer throws exception: status should be 3, log should contain error message
     */
    @Test
    public void timeoutMode_consumeThrowException_shouldReportFail() throws Exception {
        MessageData callback = runOnce(4L, 1, new IConsumer() {
            @Override
            public void consume() {
                throw new RuntimeException("boom");
            }
        });

        Assertions.assertEquals(3, callback.getStatus());
        Assertions.assertNotNull(callback.getConsumeLog());
        Assertions.assertTrue(callback.getConsumeLog().contains("consume error"),
                "consumeLog should contain 'consume error', actual: " + callback.getConsumeLog());
        Assertions.assertTrue(callback.getConsumeLog().contains("boom"),
                "consumeLog should contain 'boom', actual: " + callback.getConsumeLog());
    }

    /**
     * executionTimeout > 0 and consumer runs longer than timeout: status should be 4 (timeout)
     */
    @Test
    public void timeoutMode_consumeExceedTimeout_shouldReportTimeout() throws Exception {
        MessageData callback = runOnce(5L, 1, new IConsumer() {
            @Override
            public void consume() throws Exception {
                Thread.sleep(3000);
            }
        });

        Assertions.assertEquals(4, callback.getStatus());
        Assertions.assertNotNull(callback.getConsumeLog());
        Assertions.assertTrue(callback.getConsumeLog().contains("execute timeout"),
                "consumeLog should contain 'execute timeout', actual: " + callback.getConsumeLog());
    }

    /**
     * executionTimeout <= 0 (default topic config is -1): consumer runs in current thread, regression test
     */
    @Test
    public void noTimeoutMode_consumeFail_shouldReportFail() throws Exception {
        MessageData callback = runOnce(6L, -1, new IConsumer() {
            @Override
            public void consume() {
                XxlMqHelper.consumeFail("direct fail");
            }
        });

        Assertions.assertEquals(3, callback.getStatus());
        Assertions.assertNotNull(callback.getConsumeLog());
        Assertions.assertTrue(callback.getConsumeLog().contains("direct fail"),
                "consumeLog should contain 'direct fail', actual: " + callback.getConsumeLog());
    }

    /**
     * same ConsumerThread (single scheduled thread reused) consumes consecutive messages:
     * result and log of each message should not leak into the next one
     */
    @Test
    public void timeoutMode_consecutiveMessages_shouldNotMixContext() throws Exception {
        TestBootstrap bootstrap = new TestBootstrap();
        consumerThread = new ConsumerThread(bootstrap, new IConsumer() {
            @Override
            public void consume() {
                if ("data-61".equals(XxlMqHelper.getMessageData())) {
                    XxlMqHelper.consumeFail("first fail");
                } else {
                    XxlMqHelper.consumeSuccess("second ok");
                }
            }
        });

        consumerThread.accept(pullMessage(61L, 1));
        consumerThread.accept(pullMessage(62L, 1));

        MessageData first = bootstrap.fakeMessageThread.pollCallback();
        MessageData second = bootstrap.fakeMessageThread.pollCallback();
        Assertions.assertNotNull(first, "first consumeCallback not invoked within 5s");
        Assertions.assertNotNull(second, "second consumeCallback not invoked within 5s");

        Assertions.assertEquals(61L, first.getId());
        Assertions.assertEquals(3, first.getStatus());
        Assertions.assertTrue(first.getConsumeLog().contains("first fail"),
                "first consumeLog should contain 'first fail', actual: " + first.getConsumeLog());

        Assertions.assertEquals(62L, second.getId());
        Assertions.assertEquals(2, second.getStatus());
        Assertions.assertTrue(second.getConsumeLog().contains("second ok"),
                "second consumeLog should contain 'second ok', actual: " + second.getConsumeLog());
        Assertions.assertFalse(second.getConsumeLog().contains("first fail"),
                "second consumeLog should not contain 'first fail', actual: " + second.getConsumeLog());
    }

    /**
     * executionTimeout > 0 and consumer ignores interrupt, then calls consumeFail after timeout:
     * only one callback (status 4) should be emitted, late result from child thread should not rewrite it or emit a second callback
     */
    @Test
    public void timeoutMode_lateResultFromChild_shouldNotEmitSecondCallback() throws Exception {
        TestBootstrap bootstrap = new TestBootstrap();
        consumerThread = new ConsumerThread(bootstrap, new IConsumer() {
            @Override
            public void consume() {
                // simulate non-interruptible business logic: keep sleeping until 2.5s elapsed, then report fail
                long deadline = System.currentTimeMillis() + 2500;
                while (System.currentTimeMillis() < deadline) {
                    try {
                        Thread.sleep(Math.max(1, deadline - System.currentTimeMillis()));
                    } catch (InterruptedException e) {
                        // ignore interrupt on purpose
                    }
                }
                XxlMqHelper.consumeFail("late fail");
            }
        });

        consumerThread.accept(pullMessage(71L, 1));

        // 1) the only callback is the timeout snapshot
        MessageData callback = bootstrap.fakeMessageThread.pollCallback();
        Assertions.assertNotNull(callback, "consumeCallback not invoked within 5s");
        Assertions.assertEquals(71L, callback.getId());
        Assertions.assertEquals(4, callback.getStatus());
        Assertions.assertTrue(callback.getConsumeLog().contains("execute timeout"),
                "consumeLog should contain 'execute timeout', actual: " + callback.getConsumeLog());
        Assertions.assertFalse(callback.getConsumeLog().contains("late fail"),
                "consumeLog should not contain 'late fail', actual: " + callback.getConsumeLog());

        // 2) wait for the late child thread to finish (it reports fail at ~2.5s), no second callback should be emitted
        MessageData secondCallback = bootstrap.fakeMessageThread.pollCallback(2300, TimeUnit.MILLISECONDS);
        Assertions.assertNull(secondCallback, "no second consumeCallback expected, actual: " + secondCallback);
    }

}
