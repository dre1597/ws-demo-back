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
                Bids = Enumerable.Range(1, 5).Select(i => new { Price = 50000 - i * 10, Quantity = random.NextDouble() }),
                Asks = Enumerable.Range(1, 5).Select(i => new { Price = 50100 + i * 10, Quantity = random.NextDouble() }),
                Timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
            };

            var json = JsonSerializer.Serialize(orderBook);
            var buffer = Encoding.UTF8.GetBytes(json);
            await webSocket.SendAsync(new ArraySegment<byte>(buffer), WebSocketMessageType.Text, true, ct);
            
            await Task.Delay(2000, ct);
        }
    }
}
