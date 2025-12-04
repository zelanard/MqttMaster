namespace MqttMaster
{
    // Model for outgoing data (to esp32/DTJ/data)
    public class OutputPayload
    {
        public string ID { get; set; } = "80: 00: 00: 00:FF:FF";
        public string Time { get; set; } = "0";
        public double[] position { get; set; } = new double[2];
    }
}
