using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace RabbitMqManager //configuración del mensaje que se envía por RabbitMQ
{
    [Serializable] //indica que puede ser transformada a json y a UTF-8 para que viaje por la red
    public class ClassMessageRMq
    {
        public required string QueueName { get; set; } //acá se agregan las propiedades que se quieren enviar en el mensaje
    }
}
