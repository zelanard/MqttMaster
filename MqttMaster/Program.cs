using System.Numerics;
using System.Text.Json;
using System.Text.Json.Nodes;
using MQTTnet;
using MQTTnet.Protocol;

internal static class Program
{
    private const string _brokerHost = "192.168.0.161";
    private const int _brokerPort = 1883; //Use 8883 if you have a proper certificate

    private const string _username = "elev1";
    private const string _password = "password";

    private const string _inTopic = "esp32/DTJ/node";
    private const string _outTopic = "esp32/DTJ/data";

    // We’ll store raw payloads here and consume them in batches of 3
    private static readonly Queue<string> _payloads = [];
    private static readonly Queue<string> _rawPayloads = [];
    private static readonly object _queueLock = new();

    // --- YOU MUST ADAPT THESE TO YOUR REAL ANCHOR POSITIONS ---
    // AnchorId -> (X, Y) in your coordinate system
    private static readonly Dictionary<string, (double X, double Y)> _anchors = new()
    {
        ["A"] = (0.0, 0.0),
        ["B"] = (5.0, 0.0),
        ["C"] = (0.0, 5.0)
    };

    private readonly record struct Measurement(
        string Id,
        long TimeMs,
        string NodeId,
        double Distance,
        int QueueIndex // index in the snapshot of the queue
    );

    public static async Task Main()
    {
        MqttClientFactory factory = new();
        using IMqttClient client = factory.CreateMqttClient();

        MqttClientOptions options = new MqttClientOptionsBuilder()
            .WithTcpServer(_brokerHost, _brokerPort)
            .WithCredentials(_username, _password)
            .WithCleanSession()
            .Build();

        client.ApplicationMessageReceivedAsync += async e =>
        {
            try
            {
                string payloadText = e.ApplicationMessage.ConvertPayloadToString() ?? string.Empty;
                
                // Sanitize immediately
                string sanitizedPayload = SanitizeJsonPayload(payloadText);

                // Ignore anything that isn't valid JSON
                if (string.IsNullOrWhiteSpace(sanitizedPayload))
                {
                    return;
                }

                Console.WriteLine($"[IN] {sanitizedPayload}");

                lock (_queueLock)
                {
                    _payloads.Enqueue(sanitizedPayload);
                }

                // Try to consume 3 payloads from the queue and trilaterate
                if (!TryConsumeAndTrilaterate(out Measurement baseMeas, out double x, out double y))
                {
                    // Not enough data yet or trilateration failed.
                    return;
                }

                // Build outgoing JSON using the ID/Time from the first measurement
                List<double> arr = [x, y];
                JsonObject outgoing = [];
                outgoing["ID"] = baseMeas.Id;
                outgoing["Time"] = baseMeas.TimeMs;
                outgoing["Position"] = JsonValue.Create(arr);

                string json = JsonSerializer.Serialize(outgoing);

                MqttApplicationMessage msg = new MqttApplicationMessageBuilder()
                    .WithTopic(_outTopic)
                    .WithPayload(json)
                    .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
                    .Build();

                await client.PublishAsync(msg);
                Console.WriteLine($"[OUT] {_outTopic}: {json}");
            }
            catch (Exception ex)
            {
                Console.WriteLine("[ERROR] " + ex.Message);
            }
        };

        MqttClientConnectResult result = await client.ConnectAsync(options, CancellationToken.None);
        Console.WriteLine($"Connected: {result.ResultCode}");

        await client.SubscribeAsync(_inTopic, MqttQualityOfServiceLevel.AtLeastOnce);
        Console.WriteLine($"Subscribed to {_inTopic}");

        Console.WriteLine("Bridge running. Press ENTER to exit.");
        Console.ReadLine();

        await client.DisconnectAsync();
    }

    /// <summary>
    /// Tries to take 3 payloads from the queue, turn them into measurements,
    /// and trilaterate an (x,y) position.
    /// Returns false if not enough data or anything fails.
    /// </summary>
    private static bool TryConsumeAndTrilaterate(
        out Measurement baseMeasurement,
        out double x,
        out double y)
    {
        baseMeasurement = default;
        x = 0;
        y = 0;

        List<string> snapshot;

        // 1) Take a snapshot of the current queue so we can search it
        lock (_queueLock)
        {
            if (_payloads.Count < 3)
                return false;

            snapshot = _payloads.ToList();
        }

        // 2) Parse snapshot into measurements
        var measurements = new List<Measurement>();
        for (int i = 0; i < snapshot.Count; i++)
        {
            if (TryBuildMeasurement(snapshot[i], i, out Measurement m))
                measurements.Add(m);
        }

        if (measurements.Count < 3)
            return false;

        const long windowMs = 10;

        // 3) Find a triple: same ID, 3 distinct NodeIDs, within 10 ms
        Measurement? m1 = null, m2 = null, m3 = null;
        HashSet<int> usedIndices = new();

        foreach (var a in measurements)
        {
            // Candidates with same ID, different node, within window
            var candidates = measurements
                .Where(m =>
                    m.Id == a.Id &&
                    m.NodeId != a.NodeId &&
                    Math.Abs(m.TimeMs - a.TimeMs) <= windowMs)
                .ToList();

            if (candidates.Count < 2)
                continue;

            // Try to pick 2 with distinct NodeIDs
            for (int i = 0; i < candidates.Count; i++)
            {
                for (int j = i + 1; j < candidates.Count; j++)
                {
                    if (candidates[i].NodeId == candidates[j].NodeId)
                        continue;

                    m1 = a;
                    m2 = candidates[i];
                    m3 = candidates[j];

                    usedIndices = new HashSet<int>
                {
                    a.QueueIndex,
                    candidates[i].QueueIndex,
                    candidates[j].QueueIndex
                };

                    goto FoundTriple;
                }
            }
        }

    FoundTriple:
        if (m1 is null || m2 is null || m3 is null)
            return false;

        var mm1 = m1.Value;
        var mm2 = m2.Value;
        var mm3 = m3.Value;

        // 4) Do the trilateration
        if (!TryTrilaterate(mm1, mm2, mm3, out x, out y))
        {
            Console.WriteLine("[WARN] Trilateration math failed (singular or inconsistent).");
            return false;
        }

        // 5) Rebuild the queue WITHOUT the 3 used items
        lock (_queueLock)
        {
            var newQueue = new Queue<string>();
            for (int i = 0; i < snapshot.Count; i++)
            {
                if (!usedIndices.Contains(i))
                    newQueue.Enqueue(snapshot[i]);
            }

            _payloads.Clear();
            foreach (var p in newQueue)
                _payloads.Enqueue(p);
        }

        // choose first measurement as base for ID/Time
        baseMeasurement = mm1;
        return true;
    }

    /// <summary>
    /// Parse a single payload JSON into a Measurement.
    /// Expects something like:
    /// {
    ///   "payload": {
    ///      "ID": "tag-1",
    ///      "Time": "9310543",
    ///      "AnchorId": "A",
    ///      "Distance": 3.21
    ///   }
    /// }
    /// Adjust key names here if your JSON differs.
    /// </summary>
    private static bool TryBuildMeasurement(string payload, int queueIndex, out Measurement meas)
    {
        meas = default;

        if (!TryExtract(payload, "ID", out string? id) || string.IsNullOrWhiteSpace(id))
            return false;

        // Time as long (ms). Change parsing if your format differs.
        if (!TryExtractLong(payload, "Time", out long timeMs))
            return false;

        // NodeID (anchor / node identity)
        if (!TryExtract(payload, "NodeID", out string? nodeId) || string.IsNullOrWhiteSpace(nodeId))
            return false;

        // Distance
        if (!TryExtractDouble(payload, "RSSI", out double distance))
            return false;

        meas = new Measurement(id, timeMs, nodeId, distance, queueIndex);
        return true;
    }

    /// <summary>
    /// Trilateration based on three anchors and their distances.
    /// Uses linearized equations (subtract circle 1 from 2 and 3).
    /// </summary>
    private static bool TryTrilaterate(
        Measurement m1,
        Measurement m2,
        Measurement m3,
        out double x,
        out double y)
    {
        x = 0;
        y = 0;

        if (!_anchors.TryGetValue(m1.NodeId, out var a1) ||
            !_anchors.TryGetValue(m2.NodeId, out var a2) ||
            !_anchors.TryGetValue(m3.NodeId, out var a3))
        {
            Console.WriteLine("[WARN] One or more anchors not found in _anchors dictionary.");
            return false;
        }

        double x1 = a1.X, y1 = a1.Y, r1 = m1.Distance;
        double x2 = a2.X, y2 = a2.Y, r2 = m2.Distance;
        double x3 = a3.X, y3 = a3.Y, r3 = m3.Distance;

        // Derived from:
        // (x - x1)^2 + (y - y1)^2 = r1^2
        // (x - x2)^2 + (y - y2)^2 = r2^2
        // (x - x3)^2 + (y - y3)^2 = r3^2
        // subtract 1 from 2 and 1 from 3 -> two linear equations in x, y.

        double A = 2 * (x2 - x1);
        double B = 2 * (y2 - y1);
        double C = r1 * r1 - r2 * r2 + x2 * x2 - x1 * x1 + y2 * y2 - y1 * y1;

        double D = 2 * (x3 - x1);
        double E = 2 * (y3 - y1);
        double F = r1 * r1 - r3 * r3 + x3 * x3 - x1 * x1 + y3 * y3 - y1 * y1;

        double denom = A * E - B * D;
        if (Math.Abs(denom) < 1e-9)
        {
            // Lines are parallel or nearly parallel – cannot solve reliably
            return false;
        }

        x = (C * E - B * F) / denom;
        y = (A * F - C * D) / denom;
        return true;
    }

    /// <summary>
    /// Extract string property from payload.payload.KEY
    /// </summary>
    private static bool TryExtract(string payload, string key, out string? result)
    {
        result = null;

        try
        {
            using JsonDocument doc = JsonDocument.Parse(payload);
            JsonElement root = doc.RootElement;

            // If the root is already an object with the key
            if (root.ValueKind == JsonValueKind.Object)
            {
                if (root.TryGetProperty(key, out JsonElement prop))
                {
                    result = prop.GetString();
                    return true;
                }

                // Fallback: if you ever have { "payload": { ... } }
                if (root.TryGetProperty("payload", out JsonElement payloadObj) &&
                    payloadObj.ValueKind == JsonValueKind.Object &&
                    payloadObj.TryGetProperty(key, out JsonElement nestedProp))
                {
                    result = nestedProp.GetString();
                    return true;
                }
            }
            // If root is a JSON string containing JSON (double-encoded case)
            else if (root.ValueKind == JsonValueKind.String)
            {
                string? inner = root.GetString();
                if (!string.IsNullOrWhiteSpace(inner))
                {
                    using JsonDocument doc2 = JsonDocument.Parse(inner);
                    JsonElement innerRoot = doc2.RootElement;

                    if (innerRoot.ValueKind == JsonValueKind.Object)
                    {
                        if (innerRoot.TryGetProperty(key, out JsonElement prop))
                        {
                            result = prop.GetString();
                            return true;
                        }

                        if (innerRoot.TryGetProperty("payload", out JsonElement payloadObj) &&
                            payloadObj.ValueKind == JsonValueKind.Object &&
                            payloadObj.TryGetProperty(key, out JsonElement nestedProp))
                        {
                            result = nestedProp.GetString();
                            return true;
                        }
                    }
                }
            }
        }
        catch (Exception e)
        {
            Console.WriteLine(e.Message);
        }

        return false;
    }

    private static bool TryExtractLong(string payload, string key, out long result)
    {
        result = 0;
        try
        {
            using JsonDocument doc = JsonDocument.Parse(payload);
            JsonElement root = doc.RootElement;

            JsonElement? prop = null;

            if (root.ValueKind == JsonValueKind.Object)
            {
                if (root.TryGetProperty(key, out var p))
                    prop = p;
                else if (root.TryGetProperty("payload", out var payloadObj) &&
                         payloadObj.ValueKind == JsonValueKind.Object &&
                         payloadObj.TryGetProperty(key, out var p2))
                    prop = p2;
            }
            else if (root.ValueKind == JsonValueKind.String)
            {
                string? inner = root.GetString();
                if (!string.IsNullOrWhiteSpace(inner))
                {
                    using JsonDocument doc2 = JsonDocument.Parse(inner);
                    JsonElement innerRoot = doc2.RootElement;

                    if (innerRoot.ValueKind == JsonValueKind.Object)
                    {
                        if (innerRoot.TryGetProperty(key, out var p))
                            prop = p;
                        else if (innerRoot.TryGetProperty("payload", out var payloadObj) &&
                                 payloadObj.ValueKind == JsonValueKind.Object &&
                                 payloadObj.TryGetProperty(key, out var p2))
                            prop = p2;
                    }
                }
            }

            if (prop is JsonElement el)
            {
                if (el.ValueKind == JsonValueKind.Number && el.TryGetInt64(out result))
                    return true;

                if (el.ValueKind == JsonValueKind.String &&
                    long.TryParse(el.GetString(), out result))
                    return true;
            }
        }
        catch (Exception e)
        {
            Console.WriteLine(e.Message);
        }

        return false;
    }

    private static bool TryExtractDouble(string payload, string key, out double result)
    {
        result = 0;
        try
        {
            using JsonDocument doc = JsonDocument.Parse(payload);
            JsonElement root = doc.RootElement;

            JsonElement? prop = null;

            if (root.ValueKind == JsonValueKind.Object)
            {
                if (root.TryGetProperty(key, out var p))
                    prop = p;
                else if (root.TryGetProperty("payload", out var payloadObj) &&
                         payloadObj.ValueKind == JsonValueKind.Object &&
                         payloadObj.TryGetProperty(key, out var p2))
                    prop = p2;
            }
            else if (root.ValueKind == JsonValueKind.String)
            {
                string? inner = root.GetString();
                if (!string.IsNullOrWhiteSpace(inner))
                {
                    using JsonDocument doc2 = JsonDocument.Parse(inner);
                    JsonElement innerRoot = doc2.RootElement;

                    if (innerRoot.ValueKind == JsonValueKind.Object)
                    {
                        if (innerRoot.TryGetProperty(key, out var p))
                            prop = p;
                        else if (innerRoot.TryGetProperty("payload", out var payloadObj) &&
                                 payloadObj.ValueKind == JsonValueKind.Object &&
                                 payloadObj.TryGetProperty(key, out var p2))
                            prop = p2;
                    }
                }
            }

            if (prop is JsonElement el)
            {
                if (el.ValueKind == JsonValueKind.Number && el.TryGetDouble(out result))
                    return true;

                if (el.ValueKind == JsonValueKind.String &&
                    double.TryParse(
                        el.GetString(),
                        System.Globalization.NumberStyles.Any,
                        System.Globalization.CultureInfo.InvariantCulture,
                        out result))
                    return true;
            }
        }
        catch (Exception e)
        {
            Console.WriteLine(e.Message);
        }

        return false;
    }

    private static string SanitizeJsonPayload(string raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
            return string.Empty;

        // Strip trailing control characters and whitespace first
        raw = raw.TrimEnd(
            '\0', '\u0001', '\u0002', '\u0003', '\u0004', '\u0005', '\u0006', '\u0007',
            '\u0008', '\u0009', '\u000B', '\u000C', '\u000E', '\u000F',
            '\u0010', '\u0011', '\u0012', '\u0013', '\u0014', '\u0015', '\u0016',
            '\u0017', '\u0018', '\u0019', '\u001A', '\u001B', '\u001C', '\u001D',
            '\u001E', '\u001F', ' ', '\r', '\n', '\t'
        );

        int start = raw.IndexOf('{');
        if (start < 0)
            return string.Empty; // not JSON at all

        int depth = 0;
        int end = -1;

        for (int i = start; i < raw.Length; i++)
        {
            char c = raw[i];

            // NOTE: this is naive (doesn't handle '{' '}' inside strings),
            // but your payloads are simple key/value so it's OK.
            if (c == '{')
            {
                depth++;
            }
            else if (c == '}')
            {
                depth--;
                if (depth == 0)
                {
                    end = i;
                    break;
                }
            }
        }

        if (end == -1)
        {
            // never closed – incomplete JSON, just drop it
            return string.Empty;
        }

        return raw.Substring(start, end - start + 1);
    }
}
