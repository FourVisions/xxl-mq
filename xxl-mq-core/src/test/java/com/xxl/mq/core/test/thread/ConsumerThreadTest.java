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
            return callbacks.poll(5, TimeUnit.SECONDS);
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

}
