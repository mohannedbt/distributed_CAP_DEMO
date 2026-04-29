package gl2.example;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;

public class ClientWriter {

    public static void main(String[] args) throws Exception {

        Connection connection = RabbitMQConfig.createConnection();
        Channel channel = connection.createChannel();

        RabbitMQConfig.declareInfrastructure(channel);

        String[] writes = {
                "WRITE|7|Texte message7",
                "WRITE|8|Texte message8",
        };

        for (String w : writes) {

            channel.basicPublish(
                    RabbitMQConfig.WRITE_EXCHANGE,
                    "",
                    null,
                    w.getBytes()
            );

            System.out.println("Sent -> " + w);
        }

        channel.close();
        connection.close();
    }
}