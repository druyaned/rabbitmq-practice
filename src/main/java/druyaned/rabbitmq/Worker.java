package druyaned.rabbitmq;

import com.rabbitmq.client.CancelCallback;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;
import java.io.IOException;
import static java.nio.charset.StandardCharsets.UTF_8;
import java.util.concurrent.atomic.AtomicInteger;

public class Worker {

    private static final String QUEUE_NAME = "task_hello";
    private static final int CONSUME_COUNT = 2;

    private final Channel channel;
    private final AtomicInteger counter = new AtomicInteger(0);
    private String consumerTag;

    public Worker(Channel channel) {
        this.channel = channel;
    }

    public void startConsuming() throws IOException {
        DeliverCallback delieverCallback = (tag, delivery) -> {
            String message = new String(delivery.getBody(), UTF_8);

            System.out.println(" [*] Received '" + message + "'");
            try {
                Thread.sleep(1000L);

            } catch (InterruptedException exc) {
                throw new RuntimeException(exc);

            } finally {
                System.out.println(" [*] Done");
                counter.incrementAndGet();

                // to acknowledge the message
                if (channel.isOpen()) {
                    channel.basicAck(delivery.getEnvelope().getDeliveryTag(),
                            false);
                }
            }
        };

        CancelCallback cancelCallback = tag ->
                System.out.println("  [*] Cancel callback; tag=" + tag);

        boolean autoAcknowledgement = false;

        consumerTag = channel.basicConsume(QUEUE_NAME,
                autoAcknowledgement, delieverCallback, cancelCallback);
    }

    public boolean canNotCancel() {
        return counter.get() < CONSUME_COUNT;
    }

    public void stopConsuming() throws IOException {
        if (consumerTag != null && !consumerTag.isEmpty()) {
            channel.basicCancel(consumerTag);
            System.out.println(" [*] Basic cancel was invoked");

        } else {
            System.out.println(" [*] No active consumer to call basic cancel");
        }
    }

    public static void main(String[] args) throws Exception {
        ConnectionFactory connectionFactory = new ConnectionFactory();
        connectionFactory.setHost("localhost");

        try (
                Connection connection = connectionFactory.newConnection();
                Channel channel = connection.createChannel()) {

            // to make tasks persistent even if the service stops
            boolean durable = true;
            channel.queueDeclare(QUEUE_NAME, durable, false, false, null);

            // accept only one unack-ed message at a time per worker
            channel.basicQos(1);

            System.out.printf(" [*] Waiting for %d message(s) (CTRL+C to"
                    + " exit)\n", CONSUME_COUNT);

            Worker worker = new Worker(channel);
            worker.startConsuming();

            while (worker.canNotCancel()) {
                Thread.sleep(50L);
            }

            worker.stopConsuming();
        }
    }
}
