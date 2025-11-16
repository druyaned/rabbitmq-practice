package druyaned.rabbitmq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.CancelCallback;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;
import static java.nio.charset.StandardCharsets.UTF_8;

public class RpcServer {

    public static final String QUEUE_NAME = "rpc_queue";

    /**
     * Returns element of the Fibonacci sequence at the specified index.
     *
     * @param i index in the Fibonacci sequence
     * @return element of the Fibonacci sequence at the specified index
     */
    private static int fib(int i) {
        if (i <= 0) {
            return 0;
        }
        if (i == 1) {
            return 1;
        }

        return fib(i - 1) + fib(i - 2);
    }

    public static void main(String[] args) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        channel.queueDeclare(QUEUE_NAME, false, false, false, null);
        channel.queuePurge(QUEUE_NAME);
        channel.basicQos(1);

        System.out.println(" [x] Waiting for RPC requests");

        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            AMQP.BasicProperties publishProps = new AMQP.BasicProperties
                    .Builder()
                    .correlationId(delivery
                            .getProperties()
                            .getCorrelationId())
                    .build();

            String response = "[none]";

            try {
                String numStr = new String(delivery.getBody(), UTF_8);

                System.out.println(" [.] Received num='" + numStr + "'; corrId="
                        + delivery.getProperties().getCorrelationId()
                        + "; replyTo=" + delivery.getProperties().getReplyTo());

                int num = Integer.parseInt(numStr);
                response = Integer.toString(fib(num));

            } catch (NumberFormatException exc) {
                System.out.println(" [.] Bad num");

            } finally {

                channel.basicPublish(
                        "", // default Exchange
                        delivery.getProperties().getReplyTo(), // routingKey
                        publishProps,
                        response.getBytes());

                channel.basicAck(
                        delivery.getEnvelope().getDeliveryTag(),
                        false); // acknowledge just one, not multiple

                System.out.println(" [.] Sent the response=" + response);
            }
        };
        CancelCallback cancelCallback = (consumerTag) -> {
        };

        channel.basicConsume(QUEUE_NAME, false, deliverCallback,
                cancelCallback);
    }
}
/*
brew services start rabbitmq
mvn -q clean compile;
./run.sh RpcServer;

brew services stop rabbitmq
*/
