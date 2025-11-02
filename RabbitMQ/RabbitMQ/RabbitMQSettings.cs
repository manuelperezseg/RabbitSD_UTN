using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace RabbitMqManager
{
 public class RabbitMQsettings { //propiedades para conectarse a RabbitMQ
        public required string RabbitMqUrl { get; set; }  
        public required string Username { get; set; }
        public required string Password { get; set; }
        public required string ServerName { get; set; }
        public required string Port { get; set; }
    }
}
