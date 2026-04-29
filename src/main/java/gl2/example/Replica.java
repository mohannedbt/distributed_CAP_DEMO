package gl2.example;

import java.util.List;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DeliverCallback;

public class Replica {

    public static void main(String[] args) throws Exception {

        int replicaId = Integer.parseInt(args[0]);

        System.out.println("Replica " + replicaId + " starting...");

        FileStorage storage = new FileStorage(replicaId);

        Connection connection = RabbitMQConfig.createConnection();
        Channel channel = connection.createChannel();

        RabbitMQConfig.declareInfrastructure(channel);

        String writeQueue = "replica_write_" + replicaId;
        String readQueue  = "replica_read_" + replicaId;

        channel.queueDeclare(writeQueue, false, false, true, null);
        channel.queueDeclare(readQueue, false, false, true, null);

        channel.queueBind(writeQueue, RabbitMQConfig.WRITE_EXCHANGE, "");
        channel.queueBind(readQueue, RabbitMQConfig.READ_EXCHANGE, "");

        // ================= WRITE =================
        DeliverCallback writeCallback = (tag, delivery) -> {

            try {
                String msg = new String(delivery.getBody());

                if (msg.startsWith("WRITE")) {

                    String[] parts = msg.split("\\|");
                    String line = parts[1] + " " + parts[2];

                    storage.appendLine(line);

                    System.out.println("[Replica " + replicaId + "] WRITE -> " + line);
                }

            } catch (Exception e) {
                System.err.println("Write error replica " + replicaId);
                e.printStackTrace();
            }
        };

        channel.basicConsume(writeQueue, true, writeCallback, tag -> {});

        // ================= READ =================
        DeliverCallback readCallback = (tag, delivery) -> {

            try {
                String request = new String(delivery.getBody());

                String replyTo = delivery.getProperties().getReplyTo();
                if (replyTo == null) return;

                if (request.equals("READ_LAST")) {

                    String last = storage.getLastLine();

                    String response = "RESPONSE|" + replicaId + "|" + last;

                    channel.basicPublish("", replyTo, null, response.getBytes());
                }

                if (request.equals("READ_ALL")) {

                    List<String> lines = storage.getAllLines();

                    for (String l : lines) {

                        String response = "RESPONSE|" + replicaId + "|" + l;

                        channel.basicPublish("", replyTo, null, response.getBytes());
                    }
                }

            } catch (Exception e) {
                System.err.println("Read error replica " + replicaId);
                e.printStackTrace();
            }
        };

        channel.basicConsume(readQueue, true, readCallback, tag -> {});

        System.out.println("Replica " + replicaId + " READY");
    }
}