# NetDriver

**TCP framing tool** — lightweight message-oriented wrapper over raw TCP sockets.

---

## Overview

NetDriver is a C# library that provides structured framing for TCP communication. It operates above the byte-stream layer, introducing a typed frame protocol with built-in request-response correlation, flow segmentation, and configurable delivery modes.

The library is designed for scenarios requiring reliable message exchange over TCP with minimal overhead — real-time services, microservice communication, and custom protocol implementations.

**Current active version: AE**

---

## Architecture

NetDriver AE follows a layered pipeline architecture:

```
┌─────────────────────────────────────────────────────────────┐
│                      Networker (API)                        │
│  Send() / Answer() / SendFile() — public interface          │
└───────────────────────────┬─────────────────────────────────┘
                            │
┌───────────────────────────▼─────────────────────────────────┐
│                   LogicProcessor                            │
│  ┌─────────────┐  ┌─────────────┐  ┌───────────────────┐    │
│  │ Executor A  │  │ Executor B  │  │ Executor C/D/E    │    │
│  │ (incoming)  │  │ (callbacks) │  │ (sending / I/O)   │    │
│  └─────────────┘  └─────────────┘  └───────────────────┘    │
└───────────────────────────┬─────────────────────────────────┘
                            │
┌───────────────────────────▼─────────────────────────────────┐
│              FrameController (Input / Output)               │
│  ┌─────────────────────┐    ┌───────────────────────────┐   │
│  │ FrameControllerInput│    │ FrameControllerOutput     │   │
│  │  • simpleleOutput   │    │  • outcomingStack         │   │
│  │  • answersOnReq     │    │  • SendWithCallback()     │   │
│  │  • SystemSend       │    │  • SendSingle()           │   │
│  │  • Distribute()     │    │  • SendFile()             │   │
│  └─────────────────────┘    └───────────────────────────┘   │
└───────────────────────────┬─────────────────────────────────┘
                            │
┌───────────────────────────▼─────────────────────────────────┐
│                   Framer (Serialization)                    │
│  ┌───────────────┐  ┌─────────────────┐  ┌───────────────┐  │
│  │ FrameBuilder  │  │  FrameParser    │  │   netframe    │  │
│  │  PackHeader() │  │  UnpackHeader() │  │  Header       │  │
│  │  PackContent()│  │  UnpackContent()│  │  Content      │  │
│  │  PackFrame()  │  │  UnpackFrame()  │  │  Type enum    │  │
│  └───────────────┘  └─────────────────┘  └───────────────┘  │
└───────────────────────────┬─────────────────────────────────┘
                            │
┌───────────────────────────▼─────────────────────────────────┐
│                   Transport Layer                           │
│  ┌─────────────────────┐    ┌───────────────────────────┐   │
│  │ IncomingController  │    │ OutcomingController       │   │
│  │  • Pipe-based read  │    │  • Channel-based write    │   │
│  │  • GetChunk()       │    │  • Send()                 │   │
│  └─────────────────────┘    └───────────────────────────┘   │
└─────────────────────────────────────────────────────────────┘
```

---

## Frame Protocol

Each transmitted unit is a structured frame with the following layout:

| Field | Size | Description |
|-------|------|-------------|
| `contentSize` | 4 bytes | Payload length (little-endian) |
| `type` | 1 byte | Frame type discriminator |
| `numInFlow` | 4 bytes | Sequence number for flow segmentation |
| `frameuid` | 16 bytes | GUID — correlation identifier |
| `content` | variable | Application payload |

### Frame Types

| Type | Value | Semantics |
|------|-------|-----------|
| `single` | 0 | Unidirectional message, no response expected |
| `callbackFrom` | 1 | Request expecting a correlated response |
| `callbackInto` | 2 | Response to a prior `callbackFrom` |
| `configurateFlow` | 3 | Flow configuration directive |
| `flowPart` | 4 | Segmented fragment of a larger transmission |

---

## Key Capabilities

**Request-response correlation** — `Send(true, payload)` transmits a `callbackFrom` frame with a unique GUID. The receiving side can respond via `Answer(payload, guid)`, and the originator receives the correlated `ResultContent`.

**File transfer** — `SendFile(path, param, partSize)` segments files into frames of type `flowPart`, with configurable chunk size (default 32 MB). Supports `Straight`, `Random`, and `Reverse` transmission modes.

**Async pipeline** — built on `System.IO.Pipelines` for efficient zero-copy receive buffering and `System.Threading.Channels` for non-blocking outgoing queues.

**Dispose pattern** — full `IAsyncDisposable` implementation with cooperative cancellation across all executor tasks.

---

## Performance Characteristics

| Metric | Value |
|--------|-------|
| Header overhead | 9 bytes fixed |
| Frame type discrimination | O(1) |
| Receive buffering | `ArrayPool.Shared` (8 KB default) |
| Outgoing queuing | Unbounded channel, async non-blocking |
| Concurrent executors | 5 parallel tasks (A–E) |

---

## Usage Example

```csharp
using System;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using NetDriver.AD;

namespace QA
{
    public class Program
    {
        public static async Task Main()
        {
            Console.WriteLine("========== PLAIN (no encryption) ==========");
            await RunPair("plain", 22333, null, null);

            Console.WriteLine();
            Console.WriteLine("========== CAESAR (shift +3 / -3) ==========");
            await RunPair("caesar", 22334, CaesarEnc, CaesarDec);

            Console.WriteLine("\nAll tests finished.");
        }

        private static async Task RunPair(string tag, int port, Encrypt? enc, Decrypt? dec)
        {
            await using var server = new Side($"{tag}/server", enc, dec);
            await using var client = new Side($"{tag}/client", enc, dec);

            await Task.WhenAll(
                server.Listen(port),
                client.Connect("127.0.0.1", port)
            );
            await Task.Delay(200);

            Console.WriteLine($"[{tag}] --- single ---");
            await client.SendSingle(Encoding.UTF8.GetBytes("single-msg"));
            await Task.Delay(300);

            Console.WriteLine($"[{tag}] --- request/answer ---");
            var answer = await client.SendRequest(Encoding.UTF8.GetBytes("request-msg"));
            if (answer != null)
                Console.WriteLine($"[{tag}] CLIENT GOT ANSWER: '{Encoding.UTF8.GetString(answer.body.content)}'");
            else
                Console.WriteLine($"[{tag}] CLIENT GOT NO ANSWER (timeout)");

            await Task.Delay(300);
        }

        private static Task<byte[]> CaesarEnc(byte[] data)
        {
            var r = new byte[data.Length];
            for (int i = 0; i < data.Length; i++) r[i] = (byte)((data[i] + 3) & 0xFF);
            return Task.FromResult(r);
        }

        private static Task<byte[]> CaesarDec(byte[] data)
        {
            var r = new byte[data.Length];
            for (int i = 0; i < data.Length; i++) r[i] = (byte)((data[i] - 3) & 0xFF);
            return Task.FromResult(r);
        }
    }

    internal sealed class Side : IAsyncDisposable
    {
        private readonly string _name;
        private readonly Encrypt? _enc;
        private readonly Decrypt? _dec;
        private readonly CancellationTokenSource _cts = new();
        private Socket? _socket;
        private Networker? _net;

        public Side(string name, Encrypt? enc, Decrypt? dec)
        {
            _name = name;
            _enc = enc;
            _dec = dec;
        }

        public async Task Listen(int port)
        {
            _socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            _socket.Bind(new IPEndPoint(IPAddress.Any, port));
            _socket.Listen();
            Console.WriteLine($"[{_name}] listening on :{port}");

            var accepted = await _socket.AcceptAsync(_cts.Token);
            _net = new Networker(accepted, OnDisconnect, OnCatch, _enc, _dec);
            Console.WriteLine($"[{_name}] accepted");
        }

        public async Task Connect(string host, int port)
        {
            _socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await _socket.ConnectAsync(new IPEndPoint(IPAddress.Parse(host), port), _cts.Token);
            _net = new Networker(_socket, OnDisconnect, OnCatch, _enc, _dec);
            Console.WriteLine($"[{_name}] connected");
        }

        public async Task SendSingle(byte[] data)
        {
            Console.WriteLine($"[{_name}] >> Single: '{Encoding.UTF8.GetString(data)}'");
            var cat = Cat.Create(data, Cat.Type.Single);
            await _net!.Send(cat);
        }

        public async Task<Cat?> SendRequest(byte[] data)
        {
            Console.WriteLine($"[{_name}] >> Request: '{Encoding.UTF8.GetString(data)}'");
            var cat = Cat.Create(data, Cat.Type.Request);
            return await _net!.Send(cat, timeout: 2000);
        }

        private void OnCatch(Cat cat)
        {
            var text = Encoding.UTF8.GetString(cat.body.content);
            Console.WriteLine($"[{_name}] << {cat.head.type}: '{text}'");

            if (cat.head.type == Cat.Type.Request)
            {
                var response = Encoding.UTF8.GetBytes("echo:" + text);
                var answer = new Cat(
                    uid:          cat.head.uid,
                    contentSize:  (uint)response.Length,
                    type:         Cat.Type.Answer,
                    packNumInFlow: null,
                    content:      response);

                Console.WriteLine($"[{_name}] >> Answer: 'echo:{text}'");
                _ = _net!.Send(answer);
            }
        }

        private void OnDisconnect(Socket sock)
        {
            Console.WriteLine($"[{_name}] disconnected");
        }

        public async ValueTask DisposeAsync()
        {
            _cts.Cancel();
            if (_net != null) await _net.DisposeAsync();
            try { _socket?.Shutdown(SocketShutdown.Both); } catch { /* ignored */ }
            _socket?.Close();
            _socket?.Dispose();
            _cts.Dispose();
        }
    }
}
```

---

## Versioning

| Version | Status |
|---------|--------|
| AC | Legacy |
| AE | Legacy |
| **AD** | **Active** |

---

## Requirements

- .NET 10.0
- C# 13.0
