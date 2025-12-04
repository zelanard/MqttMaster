using System.Text.Json.Serialization;

namespace MqttMaster
{
    // Model for incoming data (from esp32/DTJ/node)
    public class InputPayload
    {
        [JsonPropertyName("x")]
        public double X { get; set; }

        [JsonPropertyName("y")]
        public double Y { get; set; }
    }
}
