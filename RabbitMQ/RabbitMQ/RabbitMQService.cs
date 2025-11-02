
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

using System.Text;


using Newtonsoft.Json;

namespace RabbitMqManager
{
    public class RabbitMQService<TClass> where TClass : ClassMessageRMq //clase principal de cola de mensajes RabbitMQ
    {
        private readonly ConnectionFactory _connectionFactory;
        private readonly IConnection _connection;
        private readonly IModel _channel;
        private List<TClass> listClass = new List<TClass>();
        private string QueueName { get; set; }

        public RabbitMQService(string? QueueName = null) //constructor de la clase RabbitMQService,
                                                         //normalmente se usa otra clase para leer las propiedades de conexion,
                                                         //el archivo de configuración suele ser externo a la aplicación
        {
            RabbitMQsettings? rabbitsettings = 
                 new RabbitMQsettings() {
                    RabbitMqUrl = "ampq://guest:guets@localhost:15672",
                    Username = "guest",
                    Password = "guest",
                    ServerName = "localhost",
                    Port = "15672"
                 };

            string rabbitUrl = rabbitsettings.ServerName;

            _connectionFactory = new ConnectionFactory() { HostName = rabbitUrl };
            _connection = _connectionFactory.CreateConnection();
            _channel = _connection.CreateModel();

            this.QueueName = QueueName!=null?QueueName:"QDefault";
            
            _channel.QueueDeclare(queue: this.QueueName, //cola por defecto
                             durable: false,
                             exclusive: false,
                             autoDelete: false,
                             arguments: null);
        }

        /*
         * Enviar un mensaje a la cola Rabbit sin confirmacion de recepcion en RabbitMQ
         * MessageRMq : clase con el nombre de la queue y el mensaje como string
         *  
         */
        public void SendMessage(TClass mensaje) //envía mensajes a la cola RabbitMQ
        {
            string jsonMessage = JsonConvert.SerializeObject(mensaje); //lo convierte a json
            byte[] body = Encoding.UTF8.GetBytes(jsonMessage); //lo convierte a byte[], porque viaja por la red

            string _queuename = mensaje.QueueName != ""? mensaje.QueueName: this.QueueName; //recibe el mensaje y el nombre de la cola

            _channel.BasicPublish(exchange: "",
                                 routingKey: _queuename,
                                 basicProperties: null,
                                 body: body);
        }
        /*
         * recibir un mensaje de Rabbit sin confirmacion de recepcion
         * Retorna una clase MessageMQ que contienen el nombre de la queue y el mensaje como string
         * 
         */
        public async Task<List<TClass>> ReceiveMessage(string? queuename = null) //recibe mensajes de la cola RabbitMQ
        {
            this.listClass.Clear();
            List<TClass> aux = new List<TClass>(); //TClass es un clase generica que hereda de ClassMessageRMq, lleva en nombre de la queue y el mensaje

            EventingBasicConsumer consumer = new EventingBasicConsumer(_channel); //objeto que recibe los mensajes de RabbitMQ, _channel es la variable del canal, a una cola
                                                                                  //es asincrógno , por eso el método async Task          
            consumer.Received += (model, ea) => //cada que se recibe un mensaje, se ejecuta este código
             {
                byte[] body = ea.Body.ToArray();
                string jsonMessage = Encoding.UTF8.GetString(body); //lo codifica a string
                 TClass? message = JsonConvert.DeserializeObject<TClass>(jsonMessage);
                 if (message != null)
                 {
                     aux.Add(message);
                     this.listClass.Add(message);
                 }
             };
            
            string ? _queuename = queuename != "" ? queuename : this.QueueName;
            _channel.BasicConsume(queue: _queuename,
                                 autoAck: true,
                                 consumer: consumer);

            Func<int, Task> myAnonymousTaskFunction = async (x) =>
            {
                await Task.Delay(1000); // Simulate an asynchronous operation
            };

            await myAnonymousTaskFunction(10);

            return aux ;
        }
        /*
         * Envia un mensaje y retorna true si llega la confirmacion de recepcion desde RabbitMQ
         */
        public bool SendMessageWithConfirmation(TClass mensaje) //envía mensajes a la cola RabbitMQ con confirmación de recepción
        {
            bool ret = false;
            string? _queuename = mensaje.QueueName != "" ? mensaje.QueueName : this.QueueName;
            string jsonMessage = JsonConvert.SerializeObject(mensaje);
            byte[] body = Encoding.UTF8.GetBytes(jsonMessage);

            _channel.BasicPublish(exchange: "",
                                 routingKey: _queuename,
                                 basicProperties: null,
                                 body: body);

            // Esperar confirmación del servidor RabbitMQ
            if (_channel.WaitForConfirms(TimeSpan.FromSeconds(1)))
            {
                ret = true;
            }
            else
            {
                ret = false;
            }
            return ret;
        }
        public async Task<List<TClass>> ReceiveMessageWithAcknowledgement(string queuename) //recibe mensajes de la cola RabbitMQ con acuse de recibo (acknowledgement)
        {
            var consumer = new EventingBasicConsumer(_channel);
            consumer.Received += (model, ea) =>
            {
                byte[] body = ea.Body.ToArray();
                string jsonMessage = Encoding.UTF8.GetString(body);
                TClass? message = JsonConvert.DeserializeObject<TClass>(jsonMessage);
                if (message != null) this.listClass.Add(message);
                _channel.BasicAck(ea.DeliveryTag, false); // Envía el acuse de recibo (acknowledgement) al servidor RabbitMQ
            };

            _channel.BasicConsume(queue: queuename,
                                 autoAck: false, // Desactiva el modo de confirmación automática
                                 consumer: consumer);
            Func<int, Task> myAnonymousTaskFunction = async (x) =>
            {
                await Task.Delay(1000); // Simulate an asynchronous operation
                
            };

            await myAnonymousTaskFunction(10);

            return this.listClass;
        }
        public void CloseConnection() //cierra la conexion con RabbitMQ
        {
            _channel.Close();
            _connection.Close();
        }
        public int GetMessageCount(string queuename) {
            QueueDeclareOk cola = _channel.QueueDeclarePassive(queuename);
            return (int)cola.MessageCount;
        }
    }
}
