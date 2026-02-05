using System.Net.WebSockets;
using System.Text;
using System.Text.Json;

namespace ws_demo;

public class MarketService
{
    public async Task HandleTickerStream(WebSocket webSocket, CancellationToken ct)
    {
        var random = new Random();
        while (webSocket.State == WebSocketState.Open && !ct.IsCancellationRequested)
        {
            var ticker = new
            {
                Symbol = "BTCUSDT",
                Price = 50000 + random.NextDouble() * 1000,
                Timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
            };

            var json = JsonSerializer.Serialize(ticker);
            var buffer = Encoding.UTF8.GetBytes(json);
            await webSocket.SendAsync(new ArraySegment<byte>(buffer), WebSocketMessageType.Text, true, ct);

            await Task.Delay(1000, ct);
        }
    }

    public async Task HandleTradeStream(WebSocket webSocket, CancellationToken ct)
    {
        var random = new Random();
        while (webSocket.State == WebSocketState.Open && !ct.IsCancellationRequested)
        {
            var trade = new
            {
                TradeId = Guid.NewGuid(),
                Symbol = "BTCUSDT",
                Price = 50000 + random.NextDouble() * 1000,
                Quantity = random.NextDouble() * 0.5,
                Side = random.Next(2) == 0 ? "BUY" : "SELL",
                Timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
            };

            var json = JsonSerializer.Serialize(trade);
            var buffer = Encoding.UTF8.GetBytes(json);
            await webSocket.SendAsync(new ArraySegment<byte>(buffer), WebSocketMessageType.Text, true, ct);

            await Task.Delay(random.Next(500, 2000), ct);
        }
    }

    public async Task HandleOrderBookStream(WebSocket webSocket, CancellationToken ct)
    {
        var random = new Random();
        while (webSocket.State == WebSocketState.Open && !ct.IsCancellationRequested)
        {
            var orderBook = new
            {
                Symbol = "BTCUSDT",
                Bids = Enumerable.Range(1, 5)
                    .Select(i => new { Price = 50000 - i * 10, Quantity = random.NextDouble() }),
                Asks = Enumerable.Range(1, 5)
                    .Select(i => new { Price = 50100 + i * 10, Quantity = random.NextDouble() }),
                Timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
            };

            var json = JsonSerializer.Serialize(orderBook);
            var buffer = Encoding.UTF8.GetBytes(json);
            await webSocket.SendAsync(new ArraySegment<byte>(buffer), WebSocketMessageType.Text, true, ct);

            await Task.Delay(2000, ct);
        }
    }

    public async Task HandleControlledStream(WebSocket webSocket, string allowedAction, CancellationToken ct)
    {
        allowedAction = (allowedAction ?? string.Empty).Trim().ToUpperInvariant();

        var subscriptions = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var random = new Random();

        var receiveTask = Task.Run(async () =>
        {
            var buffer = new byte[1024 * 4];
            while (webSocket.State == WebSocketState.Open && !ct.IsCancellationRequested)
            {
                var result = await webSocket.ReceiveAsync(new ArraySegment<byte>(buffer), ct);
                if (result.MessageType == WebSocketMessageType.Close) break;

                var message = Encoding.UTF8.GetString(buffer, 0, result.Count);
                try
                {
                    var command = JsonSerializer.Deserialize<StreamCommand>(message);
                    if (command == null) continue;

                    var action = (command.Action ?? string.Empty).Trim().ToUpperInvariant();
                    if (action != allowedAction)
                        continue; // garante que /ws/start só aceita START e /ws/stop só aceita STOP

                    var stream = (command.Stream ?? string.Empty).Trim().ToUpperInvariant();
                    if (string.IsNullOrWhiteSpace(stream)) continue;

                    if (action == "START") subscriptions.Add(stream);
                    else if (action == "STOP") subscriptions.Remove(stream);
                }
                catch
                {
                    /* Ignorar mensagens inválidas */
                }
            }
        }, ct);

        var sendTask = Task.Run(async () =>
        {
            while (webSocket.State == WebSocketState.Open && !ct.IsCancellationRequested)
            {
                if (subscriptions.Contains("TICKER"))
                {
                    var ticker = new
                    {
                        Type = "TICKER", Symbol = "BTCUSDT", Price = 50000 + random.NextDouble() * 1000,
                        Timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
                    };
                    await SendJson(webSocket, ticker, ct);
                }

                if (subscriptions.Contains("TRADES"))
                {
                    var trade = new
                    {
                        Type = "TRADES", TradeId = Guid.NewGuid(), Symbol = "BTCUSDT",
                        Price = 50000 + random.NextDouble() * 1000, Quantity = random.NextDouble() * 0.5,
                        Side = random.Next(2) == 0 ? "BUY" : "SELL",
                        Timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
                    };
                    await SendJson(webSocket, trade, ct);
                }

                if (subscriptions.Contains("ORDERBOOK"))
                {
                    var orderBook = new
                    {
                        Type = "ORDERBOOK", Symbol = "BTCUSDT",
                        Bids = Enumerable.Range(1, 5).Select(i => new
                            { Price = 50000 - i * 10, Quantity = random.NextDouble() }),
                        Asks = Enumerable.Range(1, 5).Select(i => new
                            { Price = 50100 + i * 10, Quantity = random.NextDouble() }),
                        Timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
                    };
                    await SendJson(webSocket, orderBook, ct);
                }

                await Task.Delay(1000, ct);
            }
        }, ct);

        await Task.WhenAny(receiveTask, sendTask);
    }

    private async Task SendJson(WebSocket webSocket, object data, CancellationToken ct)
    {
        var json = JsonSerializer.Serialize(data);
        var buffer = Encoding.UTF8.GetBytes(json);
        await webSocket.SendAsync(new ArraySegment<byte>(buffer), WebSocketMessageType.Text, true, ct);
    }

    private class StreamCommand
    {
        public string Action { get; set; } = string.Empty; // START ou STOP
        public string Stream { get; set; } = string.Empty; // TICKER, TRADES, ORDERBOOK
    }
}