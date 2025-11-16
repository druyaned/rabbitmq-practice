package druyaned.rabbitmq;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import static java.nio.charset.StandardCharsets.UTF_8;

public class EmitLogTopic {

    public static final String EXCHANGE_NAME = "topic_logs";

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.out.println("Bad command line arguments");

            return;
        }

        // <speed>.<colour>.<species>
        String routingKey = args[0];
        String message = args[1];

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        try (
                Connection connection = factory.newConnection();
                Channel channel = connection.createChannel();) {

            channel.exchangeDeclare(EXCHANGE_NAME, BuiltinExchangeType.TOPIC);

            channel.basicPublish(EXCHANGE_NAME, routingKey, null,
                    message.getBytes(UTF_8));

            System.out.println(" [x] Sent '" + message + "' by " + routingKey);
        }
    }
}
/*
mvn -q clean compile;
./run.sh EmitLogTopic quick.orange.rabbit Message#01
./run.sh EmitLogTopic lazy.orange.elephant Message#02
./run.sh EmitLogTopic quick.orange.fox Message#03
./run.sh EmitLogTopic quick.brown.fox Message#04
./run.sh EmitLogTopic lazy.orange.new.rabbit Message#05
sudo rabbitmqctl list_exchanges;
*/
