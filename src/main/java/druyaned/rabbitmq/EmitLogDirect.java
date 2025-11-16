package druyaned.rabbitmq;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import static java.nio.charset.StandardCharsets.UTF_8;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

public class EmitLogDirect {

    public static final String EXCHANGE_NAME = "direct_logs";

    private static final Set<String> logLevelSet = new HashSet<>();
    private static final List<String> logLevelList = new ArrayList<>();

    static {
        logLevelList.add("info");
        logLevelList.add("warn");
        logLevelList.add("error");

        logLevelSet.addAll(logLevelList);
    }

    public static Set<String> getLogLevelSet(String[] logLevels) {
        // here log level is a routing key for RabbitMQ
        Set<String> argSet = new LinkedHashSet<>();
        for (String logLevel : logLevels) {
            if (!logLevelSet.contains(logLevel)) {
                return null;
            }

            argSet.add(logLevel);
        }
        return argSet;
    }

    public static void main(String[] args) throws Exception {
        Set<String> givenLogLevelSet = getLogLevelSet(args);
        if (givenLogLevelSet == null || givenLogLevelSet.isEmpty()) {
            System.out.println("Bad command line arguments");

            return;
        }

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        try (
                Connection connection = factory.newConnection();
                Channel channel = connection.createChannel();) {

            channel.exchangeDeclare(EXCHANGE_NAME, BuiltinExchangeType.DIRECT);

            String message = "Hellow World!";

            for (String logLevel : givenLogLevelSet) {
                channel.basicPublish(EXCHANGE_NAME, logLevel, null,
                        message.getBytes(UTF_8));
            }

            System.out.println(" [x] Sent '" + message + "' by log levels "
                    + givenLogLevelSet);
        }
    }
}
/*
mvn -q clean compile;
./run.sh EmitLogDirect info warn;
./run.sh EmitLogDirect error;
./run.sh EmitLogDirect error;
./run.sh EmitLogDirect info;
./run.sh EmitLogDirect info warn error;
sudo rabbitmqctl list_exchanges;
*/
