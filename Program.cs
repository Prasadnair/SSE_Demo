using System.Runtime.CompilerServices;
using System.Net.ServerSentEvents;

var builder = WebApplication.CreateBuilder(args);
var app = builder.Build();

app.UseDefaultFiles();
app.UseStaticFiles();


// The SSE Endpoint
app.MapGet("/stock-stream", () => 
{
    return TypedResults.ServerSentEvents(GetStockUpdates());
});

// The Batched SSE Endpoint (Secured)
app.MapGet("/stock-stream-batch", (HttpContext context) => 
{
    // Simple API Key Authentication
    if (!context.Request.Headers.TryGetValue("X-API-Key", out var apiKey) || apiKey != "secret-key-123")
    {
        return Results.Unauthorized();
    }

    return TypedResults.ServerSentEvents(GetStockUpdatesBatch());
});

app.Run();

// Simulating a data stream
async IAsyncEnumerable<SseItem<StockUpdate>> GetStockUpdates(
    [EnumeratorCancellation] CancellationToken ct = default)
{
    var random = new Random();
    var symbol = "MSFT";
    var price = 420.00m;

    while (!ct.IsCancellationRequested)
    {
        // Simulate price change
        price += (decimal)(random.NextDouble() * 2 - 1); 
        
        var update = new StockUpdate(symbol, Math.Round(price, 2), DateTime.UtcNow);

        // Yield an SSE Item
        yield return new SseItem<StockUpdate>(update, "price-update")
        {
            EventId = Guid.NewGuid().ToString()
        };
        try
        {
            await Task.Delay(1000, ct); // Update every second
        }
        catch (OperationCanceledException)
        {
            yield break;
        }
      
    }
}

// Simulating a batched data stream (bursts of events from DB/Service)
async IAsyncEnumerable<SseItem<StockUpdate>> GetStockUpdatesBatch(
    [EnumeratorCancellation] CancellationToken ct = default)
{
    var random = new Random();
    var symbols = new[] { "MSFT", "GOOG", "AAPL", "NVDA" };
    var prices = new Dictionary<string, decimal>
    {
        ["MSFT"] = 420.00m, ["GOOG"] = 175.00m, ["AAPL"] = 180.00m, ["NVDA"] = 950.00m
    };

    while (!ct.IsCancellationRequested)
    {
        // Simulate fetching a list of updates from a database or external service
        // Randomly simulate "no records found" (e.g., 20% chance)
        // Randomly simulate "no records found" (e.g., 20% chance)
        if (random.NextDouble() > 0.2) 
        {
            // Step 1: Query Database (e.g. var results = await db.GetUpdatesAsync();)
            // We fetch ALL updates in a single query here.
            
            // Step 2: Stream the results one by one
            foreach (var symbol in symbols)
            {
                prices[symbol] += (decimal)(random.NextDouble() * 2 - 1); 
                var update = new StockUpdate(symbol, Math.Round(prices[symbol], 2), DateTime.UtcNow);

                yield return new SseItem<StockUpdate>(update, "price-update")
                {
                    EventId = Guid.NewGuid().ToString()
                };
            }
        }
        // If no records found, we simply yield nothing this iteration. 
        // The connection remains open, and the client waits for the next check.

        try
        {
            await Task.Delay(3000, ct); // Update every second
        }
        catch (OperationCanceledException)
        {
            yield break;
        }
    }
}

record StockUpdate(string Symbol, decimal Price, DateTime Timestamp);
