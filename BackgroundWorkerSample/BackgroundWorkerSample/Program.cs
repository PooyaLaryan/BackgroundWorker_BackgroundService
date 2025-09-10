using System;
using System.ComponentModel;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

class Program
{
    private static BackgroundWorker worker = new BackgroundWorker();

    static void Main(string[] args)
    {
        worker.DoWork += Worker_DoWork;
        worker.WorkerSupportsCancellation = true;

        worker.RunWorkerAsync();

        Console.WriteLine("Press ENTER to exit...");
        Console.ReadLine();

        worker.CancelAsync();
    }

    private static async void Worker_DoWork(object sender, DoWorkEventArgs e)
    {
        var uri = new Uri("wss://api.gateio.ws/ws/v4/");
        using var ws = new ClientWebSocket();

        try
        {
            Console.WriteLine("Connecting...");
            await ws.ConnectAsync(uri, CancellationToken.None);
            Console.WriteLine("Connected!");

            var subscribeObj = new
            {
                time = DateTimeOffset.UtcNow.ToUnixTimeSeconds(),
                channel = "spot.tickers",
                @event = "subscribe",
                payload = new[] { "BTC_USDT" }
            };
            string subscribeJson = JsonSerializer.Serialize(subscribeObj);
            await ws.SendAsync(Encoding.UTF8.GetBytes(subscribeJson), WebSocketMessageType.Text, true, CancellationToken.None);

            var buffer = new byte[8192];
            var sb = new StringBuilder();

            while (ws.State == WebSocketState.Open)
            {
                sb.Clear();
                WebSocketReceiveResult result;
                do
                {
                    result = await ws.ReceiveAsync(new ArraySegment<byte>(buffer), CancellationToken.None);

                    if (result.MessageType == WebSocketMessageType.Close)
                    {
                        Console.WriteLine("Server requested close.");
                        await ws.CloseAsync(WebSocketCloseStatus.NormalClosure, "Closing", CancellationToken.None);
                        return;
                    }

                    sb.Append(Encoding.UTF8.GetString(buffer, 0, result.Count));
                }
                while (!result.EndOfMessage);

                string message = sb.ToString();
                try
                {
                    using var doc = JsonDocument.Parse(message);
                    var root = doc.RootElement;

                    if (root.GetProperty("channel").GetString() == "spot.tickers" &&
                        root.GetProperty("event").GetString() == "update")
                    {
                        var res = root.GetProperty("result");
                        string last = res.GetProperty("last").GetString();
                        Console.WriteLine($"{DateTime.Now:HH:mm:ss} BTC_USDT = {last}");
                    }
                }
                catch
                {
                    Console.WriteLine("Message: " + message);
                }
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine("Error: " + ex);
        }
    }
}
