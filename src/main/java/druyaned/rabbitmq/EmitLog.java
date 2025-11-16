package druyaned.rabbitmq;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import static java.nio.charset.StandardCharsets.UTF_8;

public class EmitLog {

    public static final String EXCHANGE_NAME = "logs";

    public static void main(String[] args) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        try (
                Connection connection = factory.newConnection();
                Channel channel = connection.createChannel();) {

            channel.exchangeDeclare(EXCHANGE_NAME, BuiltinExchangeType.FANOUT);

            String message = args.length == 0
                    ? "info: Hello World!"
                    : String.join(" ", args);

            channel.basicPublish(EXCHANGE_NAME, "", null,
                    message.getBytes(UTF_8));

            System.out.println(" [x] Sent '" + message + "'");
        }
    }
}
/*
mvn -q clean compile;
./run.sh EmitLog Hello World#01!;
./run.sh EmitLog Hello World#02!;
./run.sh EmitLog Hello World#03!;
./run.sh EmitLog Hello World#04!;
./run.sh EmitLog Hello World#05!;
sudo rabbitmqctl list_exchanges;
*/
