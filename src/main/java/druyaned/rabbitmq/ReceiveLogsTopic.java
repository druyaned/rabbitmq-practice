package druyaned.rabbitmq;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.CancelCallback;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;
import static druyaned.rabbitmq.EmitLogTopic.EXCHANGE_NAME;
import static java.nio.charset.StandardCharsets.UTF_8;

public class ReceiveLogsTopic {

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            System.out.println("Bad command line arguments");

            return;
        }

        String bindingKey = args[0];

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        channel.exchangeDeclare(EXCHANGE_NAME, BuiltinExchangeType.TOPIC);
        String queueName = channel.queueDeclare().getQueue();
        channel.queueBind(queueName, EXCHANGE_NAME, bindingKey);

        System.out.printf(" [*] Waiting for messages by '"
                + bindingKey + "'." + " To exit press CTRL+C\n");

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
./run.sh ReceiveLogsTopic '*.orange.*';
./run.sh ReceiveLogsTopic '*.*.rabbit';
./run.sh ReceiveLogsTopic 'lazy.#';
*/
