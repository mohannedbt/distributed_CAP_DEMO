package gl2.example;

import java.util.concurrent.CountDownLatch;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DeliverCallback;

public class ClientReader {

    public static void main(String[] args) throws Exception {

        Connection connection = RabbitMQConfig.createConnection();
        Channel channel = connection.createChannel();

        RabbitMQConfig.declareInfrastructure(channel);

        // ================= TEMP RESPONSE QUEUE =================
        String replyQueue = channel.queueDeclare().getQueue();

        CountDownLatch latch = new CountDownLatch(1);

        // ================= RESPONSE HANDLER =================
        DeliverCallback callback = (tag, delivery) -> {

            String response = new String(delivery.getBody());

            System.out.println("Result -> " + response);

            // stop after first response (TP requirement)
            latch.countDown();
        };

        channel.basicConsume(replyQueue, true, callback, tag -> {});

        // ================= REQUEST =================
        AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                .replyTo(replyQueue)
                .build();

        channel.basicPublish(
                RabbitMQConfig.READ_EXCHANGE,
                "",
                props,
                "READ_LAST".getBytes()
        );

        System.out.println("Read_last request sent");

        // wait safely for response
        latch.await();

        channel.close();
        connection.close();
    }
}