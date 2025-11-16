package druyaned.rabbitmq;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.CancelCallback;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;
import static druyaned.rabbitmq.EmitLogDirect.EXCHANGE_NAME;
import static druyaned.rabbitmq.EmitLogDirect.getLogLevelSet;
import static java.nio.charset.StandardCharsets.UTF_8;
import java.util.Set;

public class ReceiveLogsDirect {

    public static void main(String[] args) throws Exception {
        Set<String> givenLogLevelSet = getLogLevelSet(args);
        if (givenLogLevelSet == null || givenLogLevelSet.isEmpty()) {
            System.out.println("Bad command line arguments");

            return;
        }

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        channel.exchangeDeclare(EXCHANGE_NAME, BuiltinExchangeType.DIRECT);
        String queueName = channel.queueDeclare().getQueue();
        for (String logLevel : givenLogLevelSet) {
            channel.queueBind(queueName, EXCHANGE_NAME, logLevel);
        }

        System.out.printf(" [*] Waiting for messages by log levels "
                + givenLogLevelSet + "." + " To exit press CTRL+C\n");

        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            String message = new String(delivery.getBody(), UTF_8);
            System.out.println(" [x] Received '" + message + "' by "
                    + delivery.getEnvelope().getRoutingKey());
        };
        boolean autoAck = true;
        CancelCallback cancelCallback = (consumerTag) -> {};

        channel.basicConsume(queueName, autoAck, deliverCallback,
                cancelCallback);
    }
}
/*
./run.sh ReceiveLogsDirect info warn;
./run.sh ReceiveLogsDirect error;
*/
