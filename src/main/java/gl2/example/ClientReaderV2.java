package gl2.example;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.CancelCallback;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;

public class ClientReaderV2 {

    private static final int REPLICA_COUNT = 3;
    private static final int QUORUM = (REPLICA_COUNT / 2) + 1;

    public static void main(String[] args) throws Exception {

        // ================= CONNECTION =================
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost"); // pure RabbitMQ setup

        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        RabbitMQConfig.declareInfrastructure(channel);

        Map<Integer, Set<String>> replicaData = new ConcurrentHashMap<>();
        Set<Integer> receivedReplicas = ConcurrentHashMap.newKeySet();

        CountDownLatch latch = new CountDownLatch(REPLICA_COUNT);

        String replyQueue = channel.queueDeclare().getQueue();

        System.out.println("READ_ALL request sent");

        // ================= CONSUMER =================
        DeliverCallback callback = (tag, delivery) -> {

            String msg = new String(delivery.getBody());

            System.out.println("[RAW] " + msg);

            String[] parts = msg.split("\\|");
            if (parts.length < 3) return;

            int replicaId = Integer.parseInt(parts[1]);

            Set<String> values = new HashSet<>();
            if (!parts[2].isEmpty()) {
                values.addAll(Arrays.asList(parts[2].split(",")));
            }

            replicaData
                    .computeIfAbsent(replicaId, k -> new HashSet<>())
                    .addAll(values);

            System.out.println("[Replica " + replicaId + "] -> " + replicaData.get(replicaId));

            // only count replica once
            if (receivedReplicas.add(replicaId)) {
                latch.countDown();
            }
        };

        CancelCallback cancelCallback = tag -> {
            System.out.println("Consumer cancelled: " + tag);
        };

        String consumerTag = channel.basicConsume(
                replyQueue,
                true,
                callback,
                cancelCallback
        );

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

        // ================= WAIT =================
        latch.await();

        // stop consuming safely
        channel.basicCancel(consumerTag);

        System.out.println("\n=== ALL REPLICAS RECEIVED ===");

        // ================= AGGREGATION =================
        Map<String, Integer> frequency = new HashMap<>();

        for (Set<String> replicaSet : replicaData.values()) {
            for (String value : replicaSet) {
                frequency.put(value,
                        frequency.getOrDefault(value, 0) + 1);
            }
        }

        // ================= MAJORITY =================
        System.out.println("\n=== MAJORITY (QUORUM = " + QUORUM + ") ===");

        boolean found = false;

        for (Map.Entry<String, Integer> entry : frequency.entrySet()) {

            if (entry.getValue() >= QUORUM) {
                System.out.println("MAJORITY -> " + entry.getKey()
                        + " (" + entry.getValue() + "/" + REPLICA_COUNT + ")");
                found = true;
            }
        }

        if (!found) {
            System.out.println("NO MAJORITY FOUND");
        }

        // ================= CLEAN EXIT =================
        channel.close();
        connection.close();
    }
}