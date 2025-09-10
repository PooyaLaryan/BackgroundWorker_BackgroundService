using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace BackgroundServiceSample
{
    public class GateBtcWorker : BackgroundService
    {
        private readonly ILogger<GateBtcWorker> _logger;

        public GateBtcWorker(ILogger<GateBtcWorker> logger)
        {
            _logger = logger;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var uri = new Uri("wss://api.gateio.ws/ws/v4/");
            using var ws = new ClientWebSocket();

            try
            {
                _logger.LogInformation("Connecting to Gate WebSocket...");
                await ws.ConnectAsync(uri, stoppingToken);
                _logger.LogInformation("Connected!");

                // subscribe به کانال spot.tickers برای BTC_USDT
                var subscribeObj = new
                {
                    time = DateTimeOffset.UtcNow.ToUnixTimeSeconds(),
                    channel = "spot.tickers",
                    @event = "subscribe",
                    payload = new[] { "BTC_USDT" }
                };
                string subscribeJson = JsonSerializer.Serialize(subscribeObj);
                await ws.SendAsync(Encoding.UTF8.GetBytes(subscribeJson),
                                   WebSocketMessageType.Text, true, stoppingToken);
                _logger.LogInformation("Subscribed to BTC_USDT ticker.");

                var buffer = new byte[8192];
                var sb = new StringBuilder();

                while (!stoppingToken.IsCancellationRequested &&
                       ws.State == WebSocketState.Open)
                {
                    sb.Clear();
                    WebSocketReceiveResult result;

                    do
                    {
                        result = await ws.ReceiveAsync(new ArraySegment<byte>(buffer), stoppingToken);

                        if (result.MessageType == WebSocketMessageType.Close)
                        {
                            _logger.LogWarning("Server requested close. Closing...");
                            await ws.CloseAsync(WebSocketCloseStatus.NormalClosure, "Closing", stoppingToken);
                            return;
                        }

                        sb.Append(Encoding.UTF8.GetString(buffer, 0, result.Count));

                    } while (!result.EndOfMessage);

                    string message = sb.ToString();
                    try
                    {
                        using JsonDocument doc = JsonDocument.Parse(message);
                        var root = doc.RootElement;

                        if (root.TryGetProperty("channel", out JsonElement channelEl) &&
                            channelEl.GetString() == "spot.tickers" &&
                            root.TryGetProperty("event", out JsonElement eventEl) &&
                            eventEl.GetString() == "update")
                        {
                            var resultEl = root.GetProperty("result");
                            string last = resultEl.GetProperty("last").GetString();
                            string pair = resultEl.GetProperty("currency_pair").GetString();

                            _logger.LogInformation($"{DateTime.Now:HH:mm:ss} {pair} last = {last}");
                        }
                    }
                    catch (JsonException)
                    {
                        _logger.LogWarning("Invalid JSON: {msg}", message);
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "WebSocket error");
            }
        }
    }
}
