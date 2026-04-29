package gl2.example;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

public class RabbitMQConfig {

    public static final String WRITE_EXCHANGE = "replication_write_exchange";
    public static final String READ_EXCHANGE  = "replication_read_exchange";

    public static Connection createConnection() throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");
        factory.setAutomaticRecoveryEnabled(true);
        return factory.newConnection();
    }

    public static void declareInfrastructure(Channel channel) throws Exception {

        channel.exchangeDeclare(WRITE_EXCHANGE, BuiltinExchangeType.FANOUT);
        channel.exchangeDeclare(READ_EXCHANGE, BuiltinExchangeType.FANOUT);
    }
}