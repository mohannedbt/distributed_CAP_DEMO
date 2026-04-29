package gl2.example;

import java.util.Scanner;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;

public class ClientWriter {

    public static void main(String[] args) throws Exception {

        Connection connection = RabbitMQConfig.createConnection();
        Channel channel = connection.createChannel();

        RabbitMQConfig.declareInfrastructure(channel);

        Scanner scanner = new Scanner(System.in);

        System.out.println("=== CLIENT WRITER ===");
        System.out.println("Type 'exit' to stop");

        while (true) {

            System.out.print("\nEnter key: ");
            String key = scanner.nextLine();

            if (key.equalsIgnoreCase("exit"))
                break;

            System.out.print("Enter value: ");
            String value = scanner.nextLine();

            String message = "WRITE|" + key + "|" + value;

            channel.basicPublish(
                    RabbitMQConfig.WRITE_EXCHANGE,
                    "",
                    null,
                    message.getBytes()
            );

            System.out.println("Sent -> " + message);
        }

        scanner.close();
        channel.close();
        connection.close();

        System.out.println("Writer stopped.");
    }
}