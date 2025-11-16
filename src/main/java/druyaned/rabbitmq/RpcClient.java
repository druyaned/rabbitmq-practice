package druyaned.rabbitmq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.CancelCallback;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;
import java.io.IOException;
import static java.nio.charset.StandardCharsets.UTF_8;
import java.util.Scanner;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class RpcClient  {

    private static final Scanner SIN = new Scanner(System.in);

    public static void main(String[] args)
            throws IOException, TimeoutException, InterruptedException,
            ExecutionException {

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        try (
                Connection connection = factory.newConnection();
                Channel channel = connection.createChannel();) {

            String queueName = channel.queueDeclare("", false, false, false,
                    null).getQueue();

            String inputPrompt = "Enter an index in the Fibonacci sequence"
                    + " ('q' to exit): ";

            while (true) {
                System.out.print(inputPrompt);
                String input = SIN.nextLine();

                if (input.equals("q")) {
                    return;
                }

                try {
                    Integer.valueOf(input);

                    doWork(channel, queueName, input);

                } catch (NumberFormatException exc) {
                    System.out.println("Bad input");
                }
            }
        }
    }

    private static void doWork(Channel channel, String queueName, String input)
            throws IOException, InterruptedException, ExecutionException,
            TimeoutException {

        String correlationId = UUID.randomUUID().toString();
        AMQP.BasicProperties publishProps = new AMQP.BasicProperties
                .Builder()
                .correlationId(correlationId)
                .replyTo(queueName)
                .build();

        channel.basicPublish(
                "", // default Exchange
                RpcServer.QUEUE_NAME,
                publishProps,
                input.getBytes(UTF_8));

        System.out.println(" [*] Sent input='" + input + "'; corrId="
                + correlationId + "; replyTo=" + queueName);

        CompletableFuture<String> responseFuture = new CompletableFuture<>();

        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            String deliveredId = delivery.getProperties().getCorrelationId();
            String resopnse = new String(delivery.getBody(), UTF_8);

            System.out.println(" [*] Received response='" + resopnse
                    + "'; deliveredId=" + deliveredId + "; corrId="
                    + correlationId);

            if (deliveredId.equals(correlationId)) {
                responseFuture.complete(resopnse);
            }
        };
        CancelCallback cancelCallback = consumerTag -> {
        };

        String consumerTag = channel.basicConsume(
                queueName,
                true,
                deliverCallback,
                cancelCallback);

        String response;
        try {
            response = responseFuture.get(5, TimeUnit.SECONDS);
        } catch (TimeoutException exc) {
            response = "[none]";
        } finally {
            channel.basicCancel(consumerTag);
        }

        System.out.println(" [*] Response fib(" + input + ") = " + response);
    }
}
/*
./run.sh RpcClient;
*/
