package gl2.example;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DeliverCallback;

public class ClientReaderV2 {

    public static void main(String[] args) throws Exception {

        Connection connection = RabbitMQConfig.createConnection();
        Channel channel = connection.createChannel();

        RabbitMQConfig.declareInfrastructure(channel);

        // replicaId → full file content
        Map<Integer, Set<String>> replicaData = new HashMap<>();

        int replicaCount = 3;

        String replyQueue = channel.queueDeclare().getQueue();

        // ================= RESPONSE =================
        DeliverCallback callback = (tag, delivery) -> {

            String msg = new String(delivery.getBody());

            String[] parts = msg.split("\\|");

            int replicaId = Integer.parseInt(parts[1]);

            // file content (comma-separated)
            Set<String> lines = new HashSet<>(
                    Arrays.asList(parts[2].split(","))
            );

            replicaData.put(replicaId, lines);

            System.out.println("Replica " + replicaId + " -> " + lines);

            // ================= WHEN ALL RESPONSES ARRIVE =================
            if (replicaData.size() == replicaCount) {

                Map<String, Integer> voteCount = new HashMap<>();

                // count in how many replicas each value appears
                for (Set<String> file : replicaData.values()) {
                    for (String line : file) {
                        voteCount.put(line,
                                voteCount.getOrDefault(line, 0) + 1);
                    }
                }

                // majority check
                for (Map.Entry<String, Integer> e : voteCount.entrySet()) {

                    if (e.getValue() > replicaCount / 2) {
                        System.out.println("MAJORITY LINE -> " + e.getKey());
                        break;
                    }
                }

                try {
                    channel.close();
                    connection.close();
                } catch (Exception e) {
                    e.printStackTrace();
                }

                System.exit(0);
            }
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
                "READ_ALL".getBytes()
        );

        System.out.println("READ_ALL request sent");

        Thread.sleep(5000);
    }
}