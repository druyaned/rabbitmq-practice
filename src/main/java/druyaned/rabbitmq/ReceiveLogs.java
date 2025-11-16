package druyaned.rabbitmq;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.CancelCallback;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;
import static druyaned.rabbitmq.EmitLog.EXCHANGE_NAME;
import static java.nio.charset.StandardCharsets.UTF_8;

public class ReceiveLogs {

    public static void main(String[] args) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        channel.exchangeDeclare(EXCHANGE_NAME, BuiltinExchangeType.FANOUT);
        String queueName = channel.queueDeclare().getQueue();
        channel.queueBind(queueName, EXCHANGE_NAME, "");

        System.out.println(" [*] Waiting for messages. To exit press CTRL+C");

        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            String message = new String(delivery.getBody(), UTF_8);
            System.out.println(" [x] Received '" + message + "'");
        };
        boolean autoAck = true;
        CancelCallback cancelCallback = (consumerTag) -> {};

        channel.basicConsume(queueName, autoAck, deliverCallback,
                cancelCallback);
    }
}
