package druyaned.rabbitmq;

import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.MessageProperties;
import static java.nio.charset.StandardCharsets.UTF_8;

public class NewTask {

    private static final String QUEUE_NAME = "task_hello";

    public static void main(String[] args) throws Exception {
        ConnectionFactory connectionFactory = new ConnectionFactory();
        connectionFactory.setHost("localhost");

        try (
                Connection connection = connectionFactory.newConnection();
                Channel channel = connection.createChannel();) {

            boolean durable = true;
            channel.queueDeclare(QUEUE_NAME, durable, false, false, null);

            String message = String.join(" ", args);

            channel.basicPublish("", QUEUE_NAME,
                    MessageProperties.PERSISTENT_TEXT_PLAIN,
                    message.getBytes(UTF_8));
            System.out.println(" [x] Sent '" + message + "'");
        }
    }
}
/*
mvn -q clean compile;
./run.sh NewTask Hello#01;
./run.sh NewTask Hello#02;
./run.sh NewTask Hello#03;
./run.sh NewTask Hello#04;
./run.sh NewTask Hello#05;
sudo rabbitmqctl list_queues name messages_ready messages_unacknowledged;
*/
